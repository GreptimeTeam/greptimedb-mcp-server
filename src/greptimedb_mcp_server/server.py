"""GreptimeDB MCP Server built on the MCP Python SDK v2 MCPServer API."""

import asyncio
import sys

# Windows: use SelectorEventLoop for HTTP transports (signal handling),
# but keep ProactorEventLoop for stdio (pipe I/O support)
if sys.platform == "win32" and any(t in sys.argv for t in ("sse", "streamable-http")):
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from greptimedb_mcp_server import graph, semantics
from greptimedb_mcp_server.config import Config, DEFAULT_MAX_RESULT_BYTES
from greptimedb_mcp_server.formatter import (
    format_results,
    truncate_to_budget,
    VALID_FORMATS,
)
from greptimedb_mcp_server.utils import (
    READ_STATEMENT_KEYWORDS,
    security_gate,
    statement_keywords,
    templates_loader,
    validate_table_name,
    validate_tql_param,
    validate_query_component,
    validate_duration,
    validate_fill,
    validate_time_expression,
    format_tql_time_param,
    audit_log,
    render_prompt_template,
)

import functools
import json
import logging
import re
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Annotated, Literal
from urllib.parse import quote

import aiohttp
from pydantic import Field
from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ResourceError, ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mysql.connector import connect, Error
from mysql.connector.pooling import MySQLConnectionPool

# Constants
RESULTS_LIMIT = 100
MAX_QUERY_LIMIT = 10000
MAX_SAMPLE_LIMIT = 20
ERRNO_TABLE_NOT_FOUND = 1146
# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("greptimedb_mcp_server")


@dataclass
class AppState:
    """Application state shared across tools."""

    db_config: dict
    pool_config: dict
    templates: dict
    http_base_url: str
    mask_enabled: bool = True
    mask_patterns: list[str] = field(default_factory=list)
    allow_write: bool = False
    max_result_bytes: int = DEFAULT_MAX_RESULT_BYTES
    pool: MySQLConnectionPool | None = field(default=None)
    http_session: aiohttp.ClientSession | None = field(default=None)
    table_semantics: semantics.SemanticsView = field(
        default_factory=semantics.SemanticsView
    )
    semantic_graph: graph.GraphView = field(default_factory=graph.GraphView)

    def get_connection(self):
        """Get a connection from the pool, creating pool if needed."""
        if self.pool is None:
            try:
                self.pool = MySQLConnectionPool(**self.pool_config)
                logger.info("Connection pool created")
            except Error as e:
                logger.warning(f"Failed to create pool, using direct connection: {e}")
                return connect(**self.db_config)
        try:
            return self.pool.get_connection()
        except Error as e:
            logger.warning(f"Failed to get pool connection, using direct: {e}")
            return connect(**self.db_config)

    def get_http_auth(self) -> aiohttp.BasicAuth | None:
        """Get HTTP Basic Auth if credentials are configured."""
        user = self.db_config.get("user", "")
        password = self.db_config.get("password", "")
        if user:
            return aiohttp.BasicAuth(user, password)
        return None


# Global config (set by main() before run())
_config: Config | None = None

# Global state (initialized in lifespan)
_state: AppState | None = None


def get_config() -> Config:
    """Get the parsed configuration.

    Falls back to parsing from env/args if not pre-initialized by main().
    This preserves compatibility with alternative entry points like
    `mcp dev greptimedb_mcp_server.server:mcp` or programmatic imports.
    """
    global _config
    if _config is None:
        _config = Config.from_env_arguments()
    return _config


def get_state() -> AppState:
    """Get the application state."""
    if _state is None:
        raise RuntimeError("Application state not initialized")
    return _state


def _split_table_reference(table: str, default_schema: str) -> tuple[str, str]:
    """Split a possibly-qualified table reference into (schema, table).

    A catalog prefix is accepted but ignored: metadata and sample queries
    use the connected catalog. validate_table_name limits input to three
    unquoted segments.
    """
    parts = table.split(".")
    if len(parts) == 1:
        return default_schema, parts[0]
    return parts[-2], parts[-1]


def _quote_identifier(name: str) -> str:
    return f"`{name.replace('`', '``')}`"


def _quote_schema_table(table_schema: str, table_name: str) -> str:
    return f"{_quote_identifier(table_schema)}.{_quote_identifier(table_name)}"


def _normalize_nullable(value) -> bool | None:
    if value is None:
        return None
    text = str(value).upper()
    if text in {"YES", "Y", "TRUE", "1"}:
        return True
    if text in {"NO", "N", "FALSE", "0"}:
        return False
    return None


def _clean_comment(value) -> str | None:
    """Normalize a comment to a non-empty trimmed string, or None."""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _fetch_table_schema(cursor, table_schema: str, table_name: str) -> dict:
    """Read column-level schema, deriving the time index and primary keys."""
    cursor.execute(
        """
        SELECT column_name, data_type, semantic_type, is_nullable, column_comment
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
        """,
        (table_schema, table_name),
    )
    rows = cursor.fetchall()
    columns = []
    time_index = None
    primary_keys = []
    for row in rows:
        column_name, data_type, semantic_type, is_nullable = row[:4]
        column_comment = row[4] if len(row) > 4 else None
        semantic_type_text = str(semantic_type).upper() if semantic_type else ""
        if semantic_type_text == "TIMESTAMP":
            time_index = column_name
        elif semantic_type_text in {"TAG", "PRIMARY KEY", "PRIMARY_KEY"}:
            primary_keys.append(column_name)
        column = {
            "name": column_name,
            "data_type": data_type,
            "semantic_type": semantic_type,
            "nullable": _normalize_nullable(is_nullable),
        }
        comment = _clean_comment(column_comment)
        if comment:
            column["comment"] = comment
        columns.append(column)
    return {
        "columns": columns,
        "time_index": time_index,
        "primary_keys": primary_keys,
    }


def _fetch_table_comment(cursor, table_schema: str, table_name: str) -> str | None:
    """Read the table-level comment, returning None when absent or empty."""
    cursor.execute(
        """
        SELECT table_comment
        FROM information_schema.tables
        WHERE table_schema = %s AND table_name = %s
        """,
        (table_schema, table_name),
    )
    rows = cursor.fetchall()
    if rows:
        return _clean_comment(rows[0][0])
    return None


def _fetch_table_samples(
    cursor, state, table_schema: str, table_name: str, schema: dict, sample_limit: int
) -> dict:
    """Read a small sample, preferring the newest rows when a time index exists.

    The sample query targets the resolved schema.table, ignoring any catalog
    segment, to stay consistent with how schema/semantics are resolved.
    """
    if sample_limit == 0:
        return {"included": True, "limit": 0, "columns": [], "rows": []}

    try:
        quoted_table = _quote_schema_table(table_schema, table_name)
        time_index = schema.get("time_index")
        if time_index:
            strategy = "latest_by_time_index"
            query = (
                f"SELECT * FROM {quoted_table} "
                f"ORDER BY {_quote_identifier(time_index)} DESC LIMIT %s"
            )
        else:
            strategy = "plain_limit"
            query = f"SELECT * FROM {quoted_table} LIMIT %s"

        cursor.execute(query, (sample_limit,))
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        formatted = format_results(
            columns,
            rows,
            "json",
            mask_enabled=state.mask_enabled,
            mask_patterns=state.mask_patterns,
        )
        return {
            "included": True,
            "strategy": strategy,
            "limit": sample_limit,
            "columns": columns,
            "rows": json.loads(formatted),
        }
    except Exception as e:
        # Best-effort sample: a failed read (missing table, unsupported value
        # type) must not sink the rest of the profile.
        return {
            "included": True,
            "limit": sample_limit,
            "columns": [],
            "rows": [],
            "error": str(e),
        }


def _build_table_guidance(schema: dict, profile: dict, samples: dict) -> list[str]:
    """Combine semantic query hints with hints about the profile itself."""
    columns = [column["name"] for column in schema.get("columns", [])]
    guidance = semantics.guidance(profile, columns)
    if samples.get("included") and samples.get("strategy") == "latest_by_time_index":
        guidance.append(
            f"Sample rows are ordered by time index {schema.get('time_index')} descending."
        )
    return guidance


@asynccontextmanager
async def lifespan(mcp: MCPServer):
    """Initialize application state on startup."""
    global _state

    config = get_config()
    db_config = {
        "host": config.host,
        "port": config.port,
        "user": config.user,
        "password": config.password,
        "database": config.database,
        "time_zone": config.time_zone,
        "read_timeout": config.query_read_timeout,
    }
    pool_config = {
        "pool_name": "greptimedb_pool",
        "pool_size": config.pool_size,
        "pool_reset_session": True,
        **db_config,
    }

    # Parse mask_patterns from comma-separated string
    mask_patterns = []
    if config.mask_patterns:
        mask_patterns = [
            p.strip() for p in config.mask_patterns.split(",") if p.strip()
        ]

    http_base_url = f"{config.http_protocol}://{config.host}:{config.http_port}"

    _state = AppState(
        db_config=db_config,
        pool_config=pool_config,
        templates=templates_loader(),
        http_base_url=http_base_url,
        mask_enabled=config.mask_enabled,
        mask_patterns=mask_patterns,
        allow_write=config.allow_write,
        max_result_bytes=config.max_result_bytes,
        http_session=aiohttp.ClientSession(),
        semantic_graph=graph.GraphView(
            mask=graph.mask_patterns(config.mask_enabled, mask_patterns)
        ),
    )

    safe_db_config = {**db_config, "password": "***" if config.password else ""}
    logger.info(f"GreptimeDB Config: {safe_db_config}")
    logger.info(f"Data masking: {'enabled' if config.mask_enabled else 'disabled'}")
    if config.allow_write:
        logger.warning(
            "Write mode ENABLED: execute_sql allows destructive SQL (DDL/DML). "
            "Do NOT use against production data."
        )
    logger.info("Starting GreptimeDB MCP server...")
    await asyncio.to_thread(_withdraw_graph_tool_if_unusable, _state)

    try:
        yield _state
    finally:
        logger.info("Shutting down GreptimeDB MCP server...")
        if _state.http_session:
            await _state.http_session.close()


async def _bound_sql_error(
    ctx: ServerRequestContext[AppState], call_next: CallNext
) -> HandlerResult:
    """Limit SQL error text after the SDK has added its tool-name prefix."""
    result = await call_next(ctx)
    if (
        ctx.method != "tools/call"
        or ctx.params is None
        or ctx.params.get("name") != "execute_sql"
        or not isinstance(result, dict)
        or not result.get("isError")
    ):
        return result

    budget = max(0, ctx.lifespan_context.max_result_bytes)
    notice = b" [truncated]"
    if budget <= len(notice):
        notice = b""
    for block in result["content"]:
        if block["type"] == "text":
            text = block["text"].encode("utf-8")
            if len(text) > budget:
                block["text"] = (text[: budget - len(notice)] + notice).decode(
                    "utf-8", errors="ignore"
                )
    return result


mcp = MCPServer(
    "greptimedb_mcp_server",
    instructions="GreptimeDB MCP Server - provides secure read-only access to GreptimeDB",
    lifespan=lifespan,
    middleware=[_bound_sql_error],
)


def _audit(
    name: str, arguments: dict, start_time: float, error: Exception | None = None
) -> None:
    if _config is None or not _config.audit_enabled:
        return
    audit_log(
        name,
        arguments,
        success=error is None,
        duration_ms=(time.time() - start_time) * 1000,
        error=str(error) if error is not None else None,
    )


def tool(**tool_kwargs):
    """Register an async tool, adding audit logging and error translation.

    The SDK reports any exception that is not a `ToolError` with a generic
    message, so validation failures are re-raised as `ToolError` to keep the
    reason visible to the client.

    Structured output is off: every tool returns a string, so the SDK would
    derive a `{"result": <string>}` schema and send the same bytes twice, as
    text content and again as structuredContent.
    """
    tool_kwargs.setdefault("structured_output", False)

    def decorator(fn):
        # The audited subject is the name the client called, which is the
        # registered name rather than the function's.
        name = tool_kwargs.get("name") or fn.__name__

        @functools.wraps(fn)
        async def wrapper(**arguments):
            start_time = time.time()
            try:
                result = await fn(**arguments)
            except ValueError as e:
                _audit(name, arguments, start_time, e)
                raise ToolError(str(e)) from e
            except Exception as e:
                _audit(name, arguments, start_time, e)
                raise
            _audit(name, arguments, start_time)
            # Backstop: paths that can shed rows have already fitted
            # themselves, so what reaches here has no structure left to shed.
            return truncate_to_budget(
                result,
                get_state().max_result_bytes,
                arguments.get("format") or "output",
            )

        mcp.tool(**tool_kwargs)(wrapper)
        return wrapper

    return decorator


def _require_write(operation: str) -> None:
    """Refuse a state-changing operation unless write mode is on.

    The same flag gates DDL/DML in `execute_sql`; these tools reach the same
    kind of change over HTTP rather than SQL.
    """
    if not get_state().allow_write:
        raise ValueError(
            f"{operation} changes stored server state and is refused in "
            "read-only mode. Restart the server with --allow-write true (or "
            "GREPTIMEDB_ALLOW_WRITE=true) to allow it."
        )


def _fit(budget: int, render, count: int) -> str:
    """Return the longest prefix of rows whose rendering fits the byte budget.

    `render` takes a row count and returns the whole result, envelope
    included, so the budget covers what is actually sent.

    Bisects rather than scaling from the rendered size: one outsized row makes
    a proportional estimate wrong in a way that never settles, and a rendering
    left over budget is cut blind, losing the structure shedding exists to
    keep. Below `count` every rendering carries the truncation notice, so size
    is monotonic there and the search is well defined.
    """
    whole = render(count)
    if len(whole.encode("utf-8")) <= budget or count == 0:
        return whole

    lo, hi, best = 0, count - 1, None
    while lo <= hi:
        mid = (lo + hi) // 2
        text = render(mid)
        if len(text.encode("utf-8")) <= budget:
            best, lo = text, mid + 1
        else:
            hi = mid - 1
    # Even an empty result can exceed a very small budget; the backstop cuts it.
    return best if best is not None else render(0)


def _process_bounded_rows(
    columns: list,
    rows: list,
    format: str,
    elapsed_ms: float,
    remedy: str,
    meta: dict[str, object] | None = None,
    has_more: bool = False,
) -> str:
    """Render row results inside the byte budget without breaking JSON.

    `meta` is the envelope fields that precede the data, such as the statement
    a tool built. `remedy` is supplied per caller and must name only arguments
    that caller has: a shared one sent `execute_tql` readers after a `limit`
    it does not take. It states which arguments shrink the result, and claims
    nothing about what a smaller result is worth answering with.
    """
    state = get_state()

    def render(kept: int) -> str:
        formatted = format_results(
            columns,
            rows[:kept],
            format,
            mask_enabled=state.mask_enabled,
            mask_patterns=state.mask_patterns,
        )
        # Every format reports the shed, inside what gets measured: a quietly
        # short result reads as the whole answer. Naming the budget separates
        # it from having hit `limit`, which calls for a different fix.
        dropped = len(rows) - kept
        if format != "json":
            if has_more:
                formatted += f"\n[truncated: more rows matched than the {len(rows)}-row read limit]"
            if dropped:
                formatted += (
                    f"\n[truncated: dropped {dropped} of {len(rows)} rows to "
                    f"fit the {state.max_result_bytes}-byte result budget. "
                    f"{remedy}]"
                )
            return formatted

        result = {
            **(meta or {}),
            "data": json.loads(formatted),
            "row_count": kept,
            "truncated": has_more or bool(dropped),
            "execution_time_ms": round(elapsed_ms, 2),
        }
        if dropped:
            result["truncation_reason"] = (
                f"Dropped {dropped} of {len(rows)} rows read, to fit the "
                f"{state.max_result_bytes}-byte result budget. {remedy}"
            )
        return json.dumps(result, indent=2, ensure_ascii=False)

    return _fit(state.max_result_bytes, render, len(rows))


def _process_query_result(result: dict, format: str, elapsed_ms: float) -> str:
    """Process and format query execution result."""
    if result["type"] == "simple":
        return result["text"]

    if result["type"] == "error":
        raise ToolError(f"Error: {result['message']}")

    if result["type"] == "modify":
        return f"Query executed successfully. Rows affected: {result['rowcount']}"

    return _process_bounded_rows(
        result["columns"],
        result["rows"],
        format,
        elapsed_ms,
        "Selecting fewer columns can keep every row; narrowing `query` or "
        "lowering `limit` returns a subset.",
        has_more=result["has_more"],
    )


def _validate_sql_params(query: str, format: str, limit: int) -> int:
    """Validate SQL parameters and return normalized limit."""
    if not query:
        raise ValueError("Query is required")
    if format not in VALID_FORMATS:
        raise ValueError(f"Invalid format: {format}. Must be one of: {VALID_FORMATS}")
    return min(max(1, limit), MAX_QUERY_LIMIT)


def _single_column_listing(cursor, limit: int, default_header: str) -> dict:
    """Read a one-column listing, bounded by the same limit as any other read.

    SHOW TABLES on a large instance returns every name; read whole, this was
    the one path that ignored `limit`.
    """
    header = cursor.description[0][0] if cursor.description else default_header
    rows = cursor.fetchmany(limit)
    has_more = cursor.fetchone() is not None
    if has_more:
        # MySQL connector requires all results consumed before connection reuse
        while cursor.fetchone():
            pass

    text = "\n".join([header, *(str(row[0]) for row in rows)])
    if has_more:
        advice = (
            f"raise `limit` up to {MAX_QUERY_LIMIT} to see more"
            if limit < MAX_QUERY_LIMIT
            else "row limit reached; filter names with LIKE or query information_schema"
        )
        text += f"\n[truncated at {limit} rows; {advice}]"
    return {"type": "simple", "text": text}


def _execute_query(state: AppState, query: str, limit: int) -> dict:
    """Execute query synchronously and return result dict."""
    with state.get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query)
            keywords = statement_keywords(query)

            if cursor.description is not None:
                if keywords[:2] == ("SHOW", "DATABASES"):
                    return _single_column_listing(cursor, limit, "Database")

                if keywords[:2] == ("SHOW", "TABLES"):
                    return _single_column_listing(cursor, limit, "Tables")

                columns = [desc[0] for desc in cursor.description]
                rows = cursor.fetchmany(limit)
                has_more = cursor.fetchone() is not None
                if has_more:
                    # MySQL connector requires all results consumed before connection reuse
                    while cursor.fetchone():
                        pass
                return {
                    "type": "query",
                    "columns": columns,
                    "rows": rows,
                    "has_more": has_more,
                }

            if keywords[:1] and keywords[0] in READ_STATEMENT_KEYWORDS:
                return {
                    "type": "error",
                    "message": "Read query returned no result-set metadata",
                }

            conn.commit()
            return {"type": "modify", "rowcount": cursor.rowcount}


@tool()
async def execute_sql(
    query: Annotated[
        str, Field(description="The SQL query to execute (using MySQL dialect)")
    ],
    format: Annotated[
        str, Field(description="Output format: csv, json, or markdown (default: csv)")
    ] = "csv",
    limit: Annotated[
        int,
        Field(description="Maximum rows to return, clamped to 1-10000 (default: 1000)"),
    ] = 1000,
) -> str:
    """Execute SQL query against GreptimeDB. Please use MySQL dialect.

    The general query entry point: use it for logs, traces, events, joins
    across tables, and metadata queries such as SHOW TABLES. For a plain
    metric time series prefer execute_tql, where the table name is the metric
    name and PromQL states rate, increase and quantile directly.

    Qualify a table as `schema.table` to read a database other than the one
    this server connected to; the account needs read permission on it.

    Read-only by default. When the server runs with write mode enabled
    (--allow-write / GREPTIMEDB_ALLOW_WRITE), destructive SQL (DDL/DML) is
    also permitted.

    Results are bounded by a byte budget and a row limit clamped to 1-10000.
    JSON row results report `truncated`; `truncation_reason` describes rows
    dropped for the byte budget. CSV and Markdown report truncation in a text
    notice. Lowering `limit` or narrowing filters does not make the original
    result complete. SHOW TABLES and SHOW DATABASES return plain text regardless
    of format.
    """
    state = get_state()
    limit = _validate_sql_params(query, format, limit)

    if not state.allow_write:
        is_dangerous, reason = security_gate(query=query)
        if is_dangerous:
            raise ToolError(f"Error: Dangerous operation blocked: {reason}")

    start_time = time.time()

    try:
        result = await asyncio.to_thread(_execute_query, state, query, limit)
        elapsed_ms = (time.time() - start_time) * 1000
        return _process_query_result(result, format, elapsed_ms)

    except Error as e:
        logger.error(f"Error executing SQL '{query}': {e}")
        raise ToolError(f"Error executing query: {str(e)}") from e


@tool()
async def describe_table(
    table: Annotated[
        str,
        Field(
            description=(
                "Unquoted table, schema.table, or catalog.schema.table name. "
                "A catalog prefix is ignored; reads use the connected catalog."
            )
        ),
    ],
    include_semantics: Annotated[
        bool,
        Field(
            description=(
                "Include table semantic metadata from information_schema.table_semantics"
            )
        ),
    ] = True,
    include_samples: Annotated[
        bool,
        Field(description="Include a small sample of table rows for context"),
    ] = True,
    sample_limit: Annotated[
        int,
        Field(
            description=(
                f"Maximum sample rows to return (0-{MAX_SAMPLE_LIMIT}, default: 5)"
            )
        ),
    ] = 5,
) -> str:
    """Get a table profile: schema, semantic metadata, sample rows, and guidance.

    Use it when deciding how to query an unfamiliar table. When the right table
    is not known yet, search_table_semantics first; describing candidates one
    by one is slower than querying the data.

    The semantic profile says what the table means, not what its data says.
    signal_type is metric, log, trace, or event; source and source_version name
    the ingestion protocol; pipeline names the schema that shaped the rows;
    semantic_options carries signal-specific facts such as metric type and
    unit. metadata_quality describes how the metric type was obtained --
    `declared` by the protocol or `inferred` from the name -- and says nothing
    about telemetry quality. entity_declarations lists the entities the table
    contributes to the semantic graph. A null or missing semantic field means
    unknown, not the opposite fact.
    """
    state = get_state()
    table = validate_table_name(table)
    sample_limit = max(0, min(sample_limit, MAX_SAMPLE_LIMIT))
    table_schema, table_name = _split_table_reference(
        table, state.db_config["database"]
    )

    def _sync_describe():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                schema = _fetch_table_schema(cursor, table_schema, table_name)
                if not schema["columns"]:
                    return json.dumps(
                        {
                            "table": table,
                            "table_schema": table_schema,
                            "table_name": table_name,
                            "schema": schema,
                            "error": (
                                f"Table '{table}' not found or has no visible "
                                "columns."
                            ),
                        },
                        ensure_ascii=False,
                        indent=2,
                        default=str,
                    )
                table_comment = _fetch_table_comment(cursor, table_schema, table_name)
                profile = (
                    state.table_semantics.fetch(cursor, table_schema, table_name)
                    if include_semantics
                    else {"included": False}
                )
                samples = (
                    _fetch_table_samples(
                        cursor, state, table_schema, table_name, schema, sample_limit
                    )
                    if include_samples
                    else {"included": False}
                )
                result = {
                    "table": table,
                    "table_schema": table_schema,
                    "table_name": table_name,
                    **({"table_comment": table_comment} if table_comment else {}),
                    "schema": schema,
                    "semantics": profile,
                    "samples": samples,
                    "guidance": _build_table_guidance(schema, profile, samples),
                }
                return json.dumps(result, ensure_ascii=False, indent=2, default=str)

    try:
        return await asyncio.to_thread(_sync_describe)
    except Error as e:
        logger.error(f"Error describing table '{table}': {e}")
        return json.dumps(
            {
                "table": table,
                "table_schema": table_schema,
                "table_name": table_name,
                "error": f"Error describing table: {str(e)}",
            },
            ensure_ascii=False,
            indent=2,
            default=str,
        )


@tool()
async def search_table_semantics(
    query: Annotated[
        str,
        Field(
            description=(
                "Telemetry concepts to search for, such as 'redis memory usage' or "
                "'request latency'"
            )
        ),
    ],
    signal_type: Annotated[
        str | None,
        Field(
            description=(
                "Restrict results to one signal type: "
                f"{', '.join(semantics.VALID_SIGNAL_TYPES)}. Tables whose signal type "
                "was never stamped are excluded by this filter."
            )
        ),
    ] = None,
    schema: Annotated[
        str | None,
        Field(
            description=(
                "Database to search. Defaults to the one this server is connected to."
            )
        ),
    ] = None,
    limit: Annotated[
        int,
        Field(
            description=(
                f"Maximum tables to return (1-{semantics.MAX_SEARCH_LIMIT}, default: 50)"
            )
        ),
    ] = semantics.MAX_SEARCH_LIMIT,
) -> str:
    """Find tables by observability concept when the right table name is unknown.

    Searches table names, semantic options, and entity declarations, and ranks
    tables by how many query terms they matched. Use it before describe_table
    when the schema is wide or table names do not say what they hold.

    It searches schema metadata only, never telemetry row values, so it can say
    which table holds Redis memory usage but not which row belongs to
    `Redis02`. It ranks on the values in that metadata, not on the schema's own
    key names, so search for `gauge` or `bytes` rather than `metric type`. Once
    it returns candidates, query their data or describe one of them; do not
    describe every candidate in turn.

    It searches one database at a time: the connected one by default, or the
    one named by `schema`. Use SHOW DATABASES to see what else is there.

    Only tables carrying a `greptime.semantic.*` option, or one a built-in
    convention derives a declaration for, are visible here. A table absent from
    the results may still exist and hold the data, so fall back to SHOW TABLES
    rather than concluding it is not there.
    """
    state = get_state()
    request = semantics.SearchRequest.parse(query, signal_type, limit)
    table_schema = schema or state.db_config["database"]

    def _sync_search():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                return state.table_semantics.search(cursor, table_schema, request)

    try:
        result = await asyncio.to_thread(_sync_search)
    except Error as e:
        logger.error(f"Error searching table semantics for '{query}': {e}")
        result = semantics.search_failure(request, "error", str(e))
    return json.dumps(result, ensure_ascii=False, indent=2, default=str)


GRAPH_TOOL_NAME = "query_semantic_graph"


def _withdraw_graph_tool_if_unusable(state: AppState) -> None:
    """Stop advertising the graph tool when this server cannot serve it.

    Registration happens at import, before any connection exists, so the
    decision is made here instead. An inconclusive probe leaves the tool in
    place: a database that was briefly unreachable at startup is not evidence
    about the graph.
    """
    probe_config = {
        **state.db_config,
        "connection_timeout": graph.PROBE_TIMEOUT_SECONDS,
        "read_timeout": graph.PROBE_TIMEOUT_SECONDS,
    }
    try:
        with connect(**probe_config) as conn:
            with conn.cursor() as cursor:
                capability = state.semantic_graph.negotiate(cursor)
    except Error as e:
        logger.warning(f"Semantic graph probe failed, keeping the tool: {e}")
        return

    if capability.available:
        logger.info("Semantic graph: available")
        return
    if not capability.conclusive:
        logger.warning(f"Semantic graph probe inconclusive: {capability.detail}")
        return

    mcp.remove_tool(GRAPH_TOOL_NAME)
    logger.info(
        f"Semantic graph: {capability.status}, {GRAPH_TOOL_NAME} not offered "
        f"({capability.detail})"
    )


@tool(name=GRAPH_TOOL_NAME)
async def query_semantic_graph(
    view: Annotated[
        Literal["summary", "entities", "relationships"],
        Field(
            description=(
                "summary: which entity and relationship types exist and what "
                "they connect. entities: the nodes. relationships: the edges."
            )
        ),
    ],
    start_time: Annotated[
        str,
        Field(
            description=(
                "Inclusive start of the window, RFC3339, e.g. "
                "2026-09-05T07:00:00Z. Without an offset it is read as UTC."
            )
        ),
    ],
    end_time: Annotated[
        str, Field(description="Exclusive end of the window, RFC3339.")
    ],
    entity_type: Annotated[
        str | None,
        Field(description="entities only: service, k8s.pod, host, ..."),
    ] = None,
    entity_id: Annotated[
        str | None,
        Field(description="entities only: a canonical id this graph returned."),
    ] = None,
    scope: Annotated[
        str | None,
        Field(
            description="entities only: the namespace or environment an id is scoped to."
        ),
    ] = None,
    rel_type: Annotated[
        str | None,
        Field(
            description=(
                "relationships only: calls, runs_on, contains, part_of, uses, "
                "invokes, depends_on, owns, or a custom declared value."
            )
        ),
    ] = None,
    src_type: Annotated[
        str | None, Field(description="relationships only: source endpoint type.")
    ] = None,
    src_id: Annotated[
        str | None,
        Field(
            description="relationships only: a canonical source id this graph returned."
        ),
    ] = None,
    dst_type: Annotated[
        str | None, Field(description="relationships only: destination endpoint type.")
    ] = None,
    dst_id: Annotated[
        str | None,
        Field(
            description="relationships only: a canonical destination id this graph returned."
        ),
    ] = None,
    provenance: Annotated[
        str | None,
        Field(
            description=(
                "relationships only: how the edge was obtained -- trace "
                "(span-derived), attribute (identities on one row), declared, "
                "or agent."
            )
        ),
    ] = None,
    limit: Annotated[
        int,
        Field(
            description="Maximum rows for entities or relationships; ignored for summary.",
            ge=1,
            le=graph.MAX_LIMIT,
        ),
    ] = graph.DEFAULT_LIMIT,
) -> str:
    """Query the semantic graph: which entities exist and which are related.

    Use view=summary when the entity and relationship types in this graph are
    not known yet; it reports them with the endpoint type pairs each
    relationship connects. With a type or an id already in hand, query
    entities or relationships directly.

    The window is required and half-open, [start_time, end_time), over
    observed_at. Derived observations use 60-second buckets. Declared edges
    instead reflect validity overlapping the window: observed_at is the later
    of the validity start and the window start, not a measured event time.

    relationships groups by endpoints, relationship type, provenance, and
    confidence. For trace-derived calls, the database reports confidence 1.0
    for a bucket whose client and server spans paired and 0.5 for one where
    only the client was seen, and it switches request_count, error_count and
    the durations to whichever population that bucket describes: paired
    requests timed by the server span, or unmatched clients
    timed by their own. An edge observed both ways therefore comes back as two
    rows. unmatched_count reports client spans with no paired server span.
    Durations are in seconds. Attribute-derived edges describe identities
    observed together, not measured calls. Declared edges retain their supplied
    confidence and counts; these are assertions, not span-pairing evidence.

    entities returns one row per distinct set of attributes, so an entity whose
    descriptive attributes changed inside the window appears more than once;
    item_count counts rows, not entities. first_seen and last_seen bound where
    the row was observed inside this window, not when the entity first existed.

    Ordering is by type and endpoint. Pass rel_type=calls to order by error
    and request count instead. When complete is false, more rows matched than
    the limit and later types may be absent entirely rather than merely cut short.

    A missing edge is not evidence that two entities are unrelated: it can also
    mean the call was not instrumented, was sampled out, or fell outside this
    window. Entities are not deduplicated across identity schemes, so one
    process can appear under two ids if two sources named it differently.

    entity_id_attrs names the attributes an id was assembled from and
    source_tables names the telemetry tables that witnessed it. Identifiers
    from alerts and other tools are not graph ids unless a query here returned
    that exact string.

    When masking is on, a returned field is hidden if its own name matches a
    sensitive pattern, and an attribute map is also masked by the names inside
    it. entities additionally hides entity_id when a masked attribute helped
    build it; relationships cannot do the same, because its view does not carry
    attribute names, so such a value can still appear there as src_id or
    dst_id.
    """
    state = get_state()
    request = graph.GraphRequest.parse(
        view,
        start_time,
        end_time,
        limit,
        entity_type=entity_type,
        entity_id=entity_id,
        scope=scope,
        rel_type=rel_type,
        src_type=src_type,
        src_id=src_id,
        dst_type=dst_type,
        dst_id=dst_id,
        provenance=provenance,
    )

    def _sync_query():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                capability = state.semantic_graph.negotiate(cursor)
                if capability.status == "error":
                    # A probe that could not run is a failure, the same as a
                    # failed query; only a conclusive answer is a result.
                    raise ToolError(
                        f"Could not determine whether the semantic graph is "
                        f"readable: {capability.detail}"
                    )
                if not capability.available:
                    return graph.unavailable_result(request, capability)
                if request.view == "summary":
                    return state.semantic_graph.summary(cursor, request.window)
                if request.view == "entities":
                    return state.semantic_graph.entities(cursor, request)
                return state.semantic_graph.relationships(cursor, request)

    try:
        result = await asyncio.to_thread(_sync_query)
    except Error as e:
        # A failed read is not an empty graph: raising keeps `status=no_match`
        # meaning "the query ran and matched nothing".
        logger.error(f"Error querying the semantic graph: {e}")
        raise ToolError(f"Error querying the semantic graph: {str(e)}") from e
    return json.dumps(result, ensure_ascii=False, indent=2, default=str)


@tool()
async def health_check() -> str:
    """Check GreptimeDB connection status and server version."""
    state = get_state()
    start_time = time.time()

    def _sync_health_check():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()
                cursor.execute("SELECT version()")
                version_row = cursor.fetchone()
                return version_row[0] if version_row else "unknown"

    try:
        version = await asyncio.to_thread(_sync_health_check)
        elapsed_ms = (time.time() - start_time) * 1000
        result = {
            "status": "healthy",
            "host": state.db_config["host"],
            "port": state.db_config["port"],
            "database": state.db_config["database"],
            "version": version,
            "response_time_ms": round(elapsed_ms, 2),
        }
        return json.dumps(result, indent=2)

    except Error as e:
        logger.error(f"Health check failed: {e}")
        result = {
            "status": "unhealthy",
            "error": str(e),
            "host": state.db_config["host"],
            "port": state.db_config["port"],
        }
        return json.dumps(result, indent=2)


@tool()
async def execute_tql(
    query: Annotated[
        str,
        Field(
            description=(
                "PromQL-compatible expression. Supports standard PromQL syntax: "
                "rate(), increase(), sum(), avg(), histogram_quantile(), etc. "
                "Example: rate(http_requests_total[5m])"
            )
        ),
    ],
    start: Annotated[
        str,
        Field(
            description=(
                "Start time: SQL expression (e.g., \"now() - interval '5' minute\"), "
                "RFC3339 (e.g., '2024-01-01T00:00:00Z'), or Unix timestamp"
            )
        ),
    ],
    end: Annotated[
        str,
        Field(
            description=(
                "End time: SQL expression (e.g., 'now()'), RFC3339, or Unix timestamp"
            )
        ),
    ],
    step: Annotated[
        str, Field(description="Query resolution step, e.g., '1m', '5m', '1h'")
    ],
    lookback: Annotated[
        str | None,
        Field(
            description=(
                "Lookback delta: how far back a sample may be reused when a step "
                "lands where there is no sample, e.g. '5m'. Defaults to 5m."
            )
        ),
    ] = None,
    format: Annotated[
        str,
        Field(description="Output format: csv, json, or markdown (default: json)"),
    ] = "json",
) -> str:
    """Execute TQL query for time-series analysis. TQL is PromQL-compatible.

    Use it for metric tables, where the table name is the metric name and the
    value columns are the PromQL fields. PromQL vector matching can combine
    metrics from different tables. Use execute_sql for log or event rows,
    trace analysis, and SQL JOINs.

    `metric{__schema__="other_db"}` reads a database other than the connected
    one. That matcher accepts `=` only.

    Returns at most 10000 rows, also bounded by a byte budget. JSON reports
    `truncated`; CSV and Markdown append a truncation notice. A shorter time
    range or fewer series changes coverage; a larger step lowers resolution.
    An untruncated retry with those changes does not cover the original query.
    """
    state = get_state()

    if not all([query, start, end, step]):
        raise ValueError("query, start, end, and step are required")
    if format not in VALID_FORMATS:
        raise ValueError(f"Invalid format: {format}. Must be one of: {VALID_FORMATS}")

    validate_time_expression(start, "start")
    validate_time_expression(end, "end")
    validate_tql_param(step, "step")
    if lookback:
        validate_tql_param(lookback, "lookback")

    start_param = format_tql_time_param(start)
    end_param = format_tql_time_param(end)
    if lookback:
        tql = f"TQL EVAL ({start_param}, {end_param}, '{step}', '{lookback}') {query}"
    else:
        tql = f"TQL EVAL ({start_param}, {end_param}, '{step}') {query}"

    is_dangerous, reason = security_gate(tql)
    if is_dangerous:
        return f"Error: Dangerous operation blocked: {reason}"

    start_time = time.time()

    def _sync_tql():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(tql)
                columns = [desc[0] for desc in cursor.description]
                rows = cursor.fetchmany(MAX_QUERY_LIMIT)
                has_more = cursor.fetchone() is not None
                if has_more:
                    # Consume the result before returning the pooled connection.
                    while cursor.fetchone() is not None:
                        pass
                return columns, rows, has_more

    try:
        columns, rows, has_more = await asyncio.to_thread(_sync_tql)
        elapsed_ms = (time.time() - start_time) * 1000
        return _process_bounded_rows(
            columns,
            rows,
            format,
            elapsed_ms,
            "A larger `step` lowers resolution; a shorter time range or fewer "
            "series reduces coverage. Neither recovers the complete original result.",
            meta={"tql": tql},
            has_more=has_more,
        )

    except Error as e:
        logger.error(f"Error executing TQL '{tql}': {e}")
        return f"Error executing TQL: {str(e)}"


@tool()
async def query_range(
    table: Annotated[
        str, Field(description="Table name to query (supports schema.table format)")
    ],
    select: Annotated[
        str,
        Field(
            description=(
                "Columns and aggregations, e.g., ts, host, avg(cpu) RANGE '5m'"
            )
        ),
    ],
    align: Annotated[str, Field(description="Alignment interval, e.g., '1m', '5m'")],
    by: Annotated[
        str | None, Field(description="Group by columns, e.g., 'host'")
    ] = None,
    where: Annotated[str | None, Field(description="WHERE clause conditions")] = None,
    fill: Annotated[
        str | None, Field(description="Fill strategy: NULL, PREV, LINEAR, or a value")
    ] = None,
    order_by: Annotated[
        str | None, Field(description="ORDER BY clause (e.g., 'ts DESC')")
    ] = None,
    format: Annotated[
        str,
        Field(description="Output format: csv, json, or markdown (default: json)"),
    ] = "json",
    limit: Annotated[
        int, Field(description="Maximum rows to return, clamped to 1-10000")
    ] = 1000,
) -> str:
    """Execute time-window aggregation query using GreptimeDB's RANGE query syntax.

    The narrowest of the three query entry points. Use it for a window
    aggregation over a non-metric table, or an alignment PromQL cannot state;
    a metric time series is better served by execute_tql and anything else by
    execute_sql.

    `select` must carry at least one aggregate with its own RANGE, such as
    `avg(cpu) RANGE '5m'`, and `align` supplies the step between windows. A
    plain column list does not plan. `table` accepts `schema.table` to read a
    database other than the connected one.

    A larger align lowers resolution; tighter filters or a lower limit return
    a subset. An untruncated retry with those changes does not cover the
    original query.
    """
    state = get_state()

    if not all([table, select, align]):
        raise ValueError("table, select, and align are required")
    if format not in VALID_FORMATS:
        raise ValueError(f"Invalid format: {format}. Must be one of: {VALID_FORMATS}")

    validate_table_name(table)
    validate_duration(align, "align")
    validate_fill(fill)
    validate_query_component(select, "select")
    validate_query_component(where, "where")
    validate_query_component(by, "by")
    validate_query_component(order_by, "order_by")
    limit = min(max(1, limit), MAX_QUERY_LIMIT)

    query_parts = [f"SELECT {select}", f"FROM {table}"]

    if where:
        query_parts.append(f"WHERE {where}")

    query_parts.append(f"ALIGN '{align}'")

    if by:
        query_parts.append(f"BY ({by})")

    if fill:
        query_parts.append(f"FILL {fill}")

    if order_by:
        query_parts.append(f"ORDER BY {order_by}")

    # One row past the limit: with LIMIT N the database never says whether
    # more matched, and the result would claim `truncated: false` when cut.
    query_parts.append(f"LIMIT {limit + 1}")

    query = " ".join(query_parts)

    is_dangerous, reason = security_gate(query=query)
    if is_dangerous:
        return f"Error: Dangerous operation blocked: {reason}"

    start_time = time.time()

    def _sync_range():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query)
                columns = [desc[0] for desc in cursor.description]
                rows = cursor.fetchmany(limit + 1)
                return columns, rows[:limit], len(rows) > limit

    try:
        columns, rows, has_more = await asyncio.to_thread(_sync_range)
        elapsed_ms = (time.time() - start_time) * 1000
        return _process_bounded_rows(
            columns,
            rows,
            format,
            elapsed_ms,
            "A larger `align` lowers resolution; tighter `where` or lower `limit` "
            "returns a subset, not the complete original result.",
            meta={"query": query},
            has_more=has_more,
        )

    except Error as e:
        logger.error(f"Error executing range query '{query}': {e}")
        return f"Error executing range query: {str(e)}"


@tool()
async def explain_query(
    query: Annotated[
        str,
        Field(
            description="Original SQL query or full TQL EVAL (...) <PromQL> statement. "
            "Do not include EXPLAIN or ANALYZE wrappers."
        ),
    ],
    analyze: Annotated[
        bool, Field(description="Execute and show actual metrics")
    ] = False,
    verbose: Annotated[
        bool,
        Field(
            description=(
                "Show detailed per-partition scan metrics; combine with "
                "analyze=true to reveal index-pruning counters "
                "(rg_bloom_filtered, rg_inverted_filtered, rg_minmax_filtered, "
                "rows_bloom_filtered, rows_inverted_filtered)"
            )
        ),
    ] = False,
) -> str:
    """Analyze SQL or TQL query execution plan."""
    state = get_state()

    if not query:
        raise ValueError("query is required")

    if query.strip().upper().startswith("TQL"):
        # Replace leading TQL EVAL/EVALUATE with TQL ANALYZE/EXPLAIN [VERBOSE].
        base = "TQL ANALYZE" if analyze else "TQL EXPLAIN"
        replacement = f"{base} VERBOSE" if verbose else base
        explain_query_str = re.sub(
            r"^\s*TQL\s+(EVAL(UATE)?)",
            replacement,
            query,
            count=1,
            flags=re.IGNORECASE,
        )
    else:
        # EXPLAIN [ANALYZE] [VERBOSE] <query>; modifiers are orthogonal.
        keywords = "EXPLAIN"
        if analyze:
            keywords += " ANALYZE"
        if verbose:
            keywords += " VERBOSE"
        explain_query_str = f"{keywords} {query}"

    is_dangerous, reason = security_gate(explain_query_str)
    if is_dangerous:
        return f"Error: Dangerous operation blocked: {reason}"

    def _sync_explain():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(explain_query_str)
                columns = [desc[0] for desc in cursor.description]
                rows = cursor.fetchall()
                return format_results(
                    columns,
                    rows,
                    "markdown",
                    mask_enabled=state.mask_enabled,
                    mask_patterns=state.mask_patterns,
                )

    try:
        return await asyncio.to_thread(_sync_explain)
    except Error as e:
        logger.error(f"Error explaining query '{query}': {e}")
        return f"Error explaining query: {str(e)}"


@mcp.resource("greptime://{table}/data")
async def read_table_resource(table: str) -> str:
    """Read table contents (limited to 100 rows)."""
    state = get_state()
    try:
        table = validate_table_name(table)
    except ValueError as e:
        # Same reason as in `tool()`: only a ResourceError keeps its message.
        raise ResourceError(str(e)) from e

    def _sync_read_table():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(f"SELECT * FROM {table} LIMIT %s", (RESULTS_LIMIT,))
                columns = [desc[0] for desc in cursor.description]
                rows = cursor.fetchall()
                return format_results(
                    columns,
                    rows,
                    "csv",
                    mask_enabled=state.mask_enabled,
                    mask_patterns=state.mask_patterns,
                )

    try:
        return await asyncio.to_thread(_sync_read_table)
    except Error as e:
        logger.error(f"Database error reading table {table}: {str(e)}")
        raise ResourceError(f"Database error: {str(e)}") from e


PIPELINE_NAME_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def _validate_pipeline_name(name: str) -> str:
    """Validate pipeline name format."""
    if not name:
        raise ValueError("Pipeline name is required")
    if not PIPELINE_NAME_PATTERN.match(name):
        raise ValueError(
            "Invalid pipeline name: must start with letter or underscore, "
            "contain only alphanumeric characters and underscores"
        )
    return name


def _format_pipeline_version(ns_timestamp: int) -> str:
    """Convert nanosecond timestamp to HTTP API version format (UTC)."""
    seconds = ns_timestamp // 1_000_000_000
    nanoseconds = ns_timestamp % 1_000_000_000
    dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    return f"{dt.strftime('%Y-%m-%d %H:%M:%S')}.{nanoseconds:09d}"


@tool()
async def list_pipelines(
    name: Annotated[
        str | None, Field(description="Optional pipeline name to filter by")
    ] = None,
) -> str:
    """List all pipelines or get details of a specific pipeline."""
    state = get_state()

    if name:
        query = (
            "SELECT name, pipeline, created_at::bigint as version "
            "FROM greptime_private.pipelines WHERE name = %s"
        )
        params = (name,)
    else:
        query = (
            "SELECT name, pipeline, created_at::bigint as version "
            "FROM greptime_private.pipelines"
        )
        params = ()

    def _sync_list():
        with state.get_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, params)
                columns = [desc[0] for desc in cursor.description]
                rows = cursor.fetchall()
                return columns, rows

    try:
        columns, rows = await asyncio.to_thread(_sync_list)
        if not rows:
            return "No pipelines found."

        version_idx = columns.index("version")
        converted_rows = []
        for row in rows:
            row_list = list(row)
            if row_list[version_idx] is not None:
                row_list[version_idx] = _format_pipeline_version(row_list[version_idx])
            converted_rows.append(tuple(row_list))

        result = format_results(
            columns,
            converted_rows,
            "markdown",
            mask_enabled=False,
            mask_patterns=[],
        )
        return result

    except Error as e:
        # greptime_private.pipelines only exists after the first pipeline is
        # created. A fresh instance is equivalent to having no pipelines, so
        # report the empty result instead of surfacing the table error.
        if getattr(e, "errno", None) == ERRNO_TABLE_NOT_FOUND:
            return "No pipelines found."
        logger.error(f"Error listing pipelines: {e}")
        return f"Error listing pipelines: {str(e)}"


@tool()
async def create_pipeline(
    name: Annotated[str, Field(description="Name of the pipeline to create")],
    pipeline: Annotated[
        str, Field(description="Pipeline configuration in YAML format")
    ],
) -> str:
    """Create a new pipeline in GreptimeDB.

    Stores a new version of the pipeline; it does not replace existing ones.
    Refused unless the server runs with write mode enabled.
    """
    _require_write("create_pipeline")
    state = get_state()
    name = _validate_pipeline_name(name)

    url = f"{state.http_base_url}/v1/pipelines/{quote(name)}"
    auth = state.get_http_auth()

    try:
        async with state.http_session.post(
            url,
            data=pipeline,
            headers={"Content-Type": "application/x-yaml"},
            auth=auth,
        ) as response:
            response_text = await response.text()

            if response.status == 200:
                try:
                    result = json.loads(response_text)
                    pipelines = result.get("pipelines", [])
                    version = pipelines[0]["version"] if pipelines else "unknown"
                    return (
                        f"Pipeline '{name}' created successfully.\nVersion: {version}"
                    )
                except (json.JSONDecodeError, KeyError, IndexError):
                    return f"Pipeline '{name}' created successfully."
            else:
                error_detail = response_text if response_text else "No details"
                return (
                    f"Error creating pipeline (HTTP {response.status}): {error_detail}"
                )

    except aiohttp.ClientError as e:
        logger.error(f"HTTP error creating pipeline '{name}': {e}")
        return f"Error creating pipeline: {str(e)}"


@tool()
async def dryrun_pipeline(
    data: Annotated[
        str,
        Field(
            description="Test data in JSON or NDJSON format (single object or array)"
        ),
    ],
    pipeline: Annotated[
        str | None,
        Field(
            description=(
                "Pipeline configuration in YAML format (inline). Provide this to test a pipeline without saving it."
            )
        ),
    ] = None,
    pipeline_name: Annotated[
        str | None,
        Field(
            description=(
                "Name of the saved pipeline to test. Provide either 'pipeline' or 'pipeline_name', not both."
            )
        ),
    ] = None,
    data_type: Annotated[
        str | None,
        Field(
            description=(
                "Content type of the data (e.g., 'application/x-ndjson'). If omitted, GreptimeDB will use default."
            )
        ),
    ] = None,
) -> str:
    """Test a pipeline with sample data without writing to the database.

    You can test a pipeline in two ways:
    - Provide 'pipeline' with inline YAML configuration
    - Provide 'pipeline_name' to test a previously saved pipeline

    Args:
        pipeline: Pipeline YAML configuration (inline)
        pipeline_name: Name of saved pipeline (mutually exclusive with pipeline)
        data: Test data in JSON/NDJSON format
        data_type: Optional content type (e.g., 'application/x-ndjson')
    """
    state = get_state()

    if not data or not data.strip():
        return "Error: data parameter is required"

    if pipeline is not None and pipeline_name is not None:
        return "Error: Provide either 'pipeline' or 'pipeline_name', not both"

    if pipeline is None and pipeline_name is None:
        return "Error: Provide either 'pipeline' or 'pipeline_name'"

    if pipeline_name is not None:
        pipeline_name = _validate_pipeline_name(pipeline_name)

    url = f"{state.http_base_url}/v1/pipelines/_dryrun"
    request_body = {"data": data}

    if data_type:
        request_body["data_type"] = data_type

    if pipeline is not None:
        request_body["pipeline"] = pipeline
    elif pipeline_name is not None:
        request_body["pipeline_name"] = pipeline_name

    auth = state.get_http_auth()
    logger.debug(f"Dryrun request URL: {url}")
    logger.debug(f"Dryrun request body: {request_body}")

    try:
        async with state.http_session.post(
            url,
            json=request_body,
            auth=auth,
        ) as response:
            response_text = await response.text()

            if response.status == 200:
                try:
                    result = json.loads(response_text)
                    return json.dumps(result, indent=2, ensure_ascii=False)
                except json.JSONDecodeError:
                    return response_text
            else:
                error_detail = response_text if response_text else "No details"
                return (
                    f"Error testing pipeline (HTTP {response.status}): {error_detail}"
                )

    except aiohttp.ClientError as e:
        logger.error(f"HTTP error testing pipeline: {e}")
        return f"Error testing pipeline: {str(e)}"


@tool()
async def delete_pipeline(
    name: Annotated[str, Field(description="Name of the pipeline to delete")],
    version: Annotated[
        str, Field(description="Version of the pipeline to delete (timestamp)")
    ],
) -> str:
    """Delete a specific version of a pipeline from GreptimeDB.

    Irreversible, and refused unless the server runs with write mode enabled.
    """
    _require_write("delete_pipeline")
    state = get_state()
    name = _validate_pipeline_name(name)

    if not version:
        return "Error: version is required to delete a pipeline"

    url = f"{state.http_base_url}/v1/pipelines/{quote(name)}?version={quote(version)}"
    auth = state.get_http_auth()

    try:
        async with state.http_session.delete(url, auth=auth) as response:
            response_text = await response.text()

            if response.status == 200:
                return f"Pipeline '{name}' (version: {version}) deleted successfully."
            else:
                error_detail = response_text if response_text else "No details"
                return (
                    f"Error deleting pipeline (HTTP {response.status}): {error_detail}"
                )

    except aiohttp.ClientError as e:
        logger.error(f"HTTP error deleting pipeline '{name}': {e}")
        return f"Error deleting pipeline: {str(e)}"


DASHBOARD_NAME_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_\-]*$")


def _validate_dashboard_name(name: str) -> str:
    """Validate dashboard name format."""
    if not name:
        raise ValueError("Dashboard name is required")
    if not DASHBOARD_NAME_PATTERN.match(name):
        raise ValueError(
            "Invalid dashboard name: must start with letter or underscore, "
            "contain only alphanumeric characters, underscores, and hyphens"
        )
    return name


@tool()
async def list_dashboards() -> str:
    """List all Perses dashboard definitions stored in GreptimeDB."""
    state = get_state()
    url = f"{state.http_base_url}/v1/dashboards"
    auth = state.get_http_auth()

    try:
        async with state.http_session.get(url, auth=auth) as response:
            response_text = await response.text()

            if response.status == 200:
                try:
                    result = json.loads(response_text)
                    return json.dumps(result, indent=2, ensure_ascii=False)
                except json.JSONDecodeError:
                    return response_text
            else:
                error_detail = response_text if response_text else "No details"
                return (
                    f"Error listing dashboards (HTTP {response.status}): {error_detail}"
                )

    except aiohttp.ClientError as e:
        logger.error(f"HTTP error listing dashboards: {e}")
        return f"Error listing dashboards: {str(e)}"


@tool()
async def create_dashboard(
    name: Annotated[str, Field(description="Name of the dashboard")],
    definition: Annotated[
        str, Field(description="Perses dashboard definition in JSON format")
    ],
) -> str:
    """Create or update a Perses dashboard definition in GreptimeDB.

    Overwrites any dashboard already stored under this name. Refused unless
    the server runs with write mode enabled.
    """
    _require_write("create_dashboard")
    state = get_state()
    name = _validate_dashboard_name(name)

    url = f"{state.http_base_url}/v1/dashboards/{quote(name)}"
    auth = state.get_http_auth()

    try:
        json_definition = json.loads(definition)
    except json.JSONDecodeError as e:
        return f"Error: Invalid JSON definition: {str(e)}"

    try:
        async with state.http_session.post(
            url,
            json=json_definition,
            auth=auth,
        ) as response:
            response_text = await response.text()

            if response.status == 200:
                return f"Dashboard '{name}' saved successfully."
            else:
                error_detail = response_text if response_text else "No details"
                return (
                    f"Error creating dashboard (HTTP {response.status}): {error_detail}"
                )

    except aiohttp.ClientError as e:
        logger.error(f"HTTP error creating dashboard '{name}': {e}")
        return f"Error creating dashboard: {str(e)}"


@tool()
async def delete_dashboard(
    name: Annotated[str, Field(description="Name of the dashboard to delete")],
) -> str:
    """Delete a Perses dashboard definition from GreptimeDB.

    Irreversible, and refused unless the server runs with write mode enabled.
    """
    _require_write("delete_dashboard")
    state = get_state()
    name = _validate_dashboard_name(name)

    url = f"{state.http_base_url}/v1/dashboards/{quote(name)}"
    auth = state.get_http_auth()

    try:
        async with state.http_session.delete(url, auth=auth) as response:
            response_text = await response.text()

            if response.status == 200:
                return f"Dashboard '{name}' deleted successfully."
            else:
                error_detail = response_text if response_text else "No details"
                return (
                    f"Error deleting dashboard (HTTP {response.status}): {error_detail}"
                )

    except aiohttp.ClientError as e:
        logger.error(f"HTTP error deleting dashboard '{name}': {e}")
        return f"Error deleting dashboard: {str(e)}"


def _register_prompts():
    """Register prompts from templates."""
    templates = templates_loader()

    for name, template_data in templates.items():
        config = template_data["config"]
        template_content = template_data["template"]
        description = config.get("description", f"Prompt: {name}")

        args_config = config.get("arguments", [])
        arg_info = [
            (arg["name"], arg.get("description", ""), arg.get("required", False))
            for arg in args_config
            if isinstance(arg, dict) and "name" in arg
        ]

        invalid_args = [n for n, _, _ in arg_info if not n.isidentifier()]
        if invalid_args:
            logger.warning(
                f"Skipping prompt '{name}': invalid argument names {invalid_args}"
            )
            continue

        arg_params = ", ".join(
            (
                f"{arg_name}: Annotated[str, {repr(arg_desc)}]"
                if required
                else f"{arg_name}: Annotated[str, {repr(arg_desc)}] = ''"
            )
            for arg_name, arg_desc, required in arg_info
        )

        arg_tuples = ", ".join(f'("{n}", {n})' for n, _, _ in arg_info)
        if arg_params:
            arg_params = f"*, {arg_params}"

        func_code = f"""
def prompt_fn({arg_params}) -> str:
    context = dict([{arg_tuples}])
    return render_prompt_template(template_content, context)
"""
        namespace = {
            "template_content": template_content,
            "Annotated": Annotated,
            "render_prompt_template": render_prompt_template,
        }
        exec(func_code, namespace)
        prompt_fn = namespace["prompt_fn"]
        prompt_fn.__doc__ = description
        prompt_fn.__name__ = name
        mcp.prompt(name=name, description=description)(prompt_fn)


# Register prompts at module load
_register_prompts()


def _transport_security(config: Config) -> TransportSecuritySettings:
    """Build DNS rebinding protection settings.

    An empty allowed_hosts disables protection, for compatibility with proxies,
    gateways, and Kubernetes services.
    """
    if not config.allowed_hosts:
        logger.info("DNS rebinding protection: disabled")
        return TransportSecuritySettings(enable_dns_rebinding_protection=False)

    kwargs = {
        "enable_dns_rebinding_protection": True,
        "allowed_hosts": config.allowed_hosts,
    }
    if config.allowed_origins:
        kwargs["allowed_origins"] = config.allowed_origins
    logger.info(
        f"DNS rebinding protection: enabled "
        f"(allowed_hosts: {config.allowed_hosts}, "
        f"allowed_origins: {config.allowed_origins or 'default'})"
    )
    return TransportSecuritySettings(**kwargs)


def main():
    """Main entry point."""
    global _config
    _config = Config.from_env_arguments()

    logger.info(f"Audit logging: {'enabled' if _config.audit_enabled else 'disabled'}")

    if _config.transport == "stdio":
        logger.info("Starting MCP server with transport: stdio")
        mcp.run()
        return

    logger.info(
        f"Starting MCP server with transport: {_config.transport} "
        f"on {_config.listen_host}:{_config.listen_port}"
    )
    mcp.run(
        transport=_config.transport,
        host=_config.listen_host,
        port=_config.listen_port,
        transport_security=_transport_security(_config),
    )


if __name__ == "__main__":
    main()
