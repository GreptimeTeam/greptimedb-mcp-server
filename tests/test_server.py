import pytest
import json
import logging
from dataclasses import replace
from unittest.mock import MagicMock, patch

from mcp.server.mcpserver.exceptions import ResourceError, ToolError
from mcp.types import CallToolRequestParams

from greptimedb_mcp_server.config import Config
from greptimedb_mcp_server import server
from greptimedb_mcp_server.server import (
    AppState,
    execute_sql,
    describe_table,
    health_check,
    execute_tql,
    query_range,
    explain_query,
    read_table_resource,
    list_pipelines,
    create_pipeline,
    dryrun_pipeline,
    delete_pipeline,
    _process_query_result,
    _validate_pipeline_name,
    _validate_dashboard_name,
    list_dashboards,
    create_dashboard,
    delete_dashboard,
)
from greptimedb_mcp_server.utils import templates_loader

from conftest import SEMANTICS_VIEW_COLUMNS


@pytest.fixture(autouse=True)
def setup_state():
    """Initialize application state for tests."""
    config = Config(
        host="localhost",
        port=4002,
        user="testuser",
        password="testpassword",
        database="testdb",
        time_zone="",
        pool_size=5,
        http_port=4000,
        http_protocol="http",
        mask_enabled=False,
        mask_patterns="",
        transport="stdio",
        listen_host="0.0.0.0",
        listen_port=8080,
        audit_enabled=False,
        allow_write=False,
        allowed_hosts=[],
        allowed_origins=[],
    )
    # Set global config for get_config() calls
    server._config = config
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
        "pool_size": 5,
        "pool_reset_session": True,
        **db_config,
    }

    server._state = AppState(
        db_config=db_config,
        pool_config=pool_config,
        templates=templates_loader(),
        http_base_url=f"http://{config.host}:{config.http_port}",
        mask_enabled=config.mask_enabled,
        mask_patterns=[],
        allow_write=config.allow_write,
        http_session=None,
    )

    yield

    server._state = None


@pytest.mark.asyncio
async def test_lifespan_passes_query_read_timeout_to_connection_pool():
    config = replace(
        server.get_config(),
        query_read_timeout=45,
    )

    with patch.object(server, "get_config", return_value=config):
        async with server.lifespan(server.mcp) as state:
            assert state.db_config["read_timeout"] == 45
            assert state.pool_config["read_timeout"] == 45


@pytest.fixture
def write_mode():
    """Enable write mode, which the four state-changing tools now require."""
    server._state.allow_write = True
    yield
    server._state.allow_write = False


@pytest.mark.parametrize(
    "call",
    [
        lambda: create_pipeline(name="p", pipeline="version: 2"),
        lambda: delete_pipeline(name="p", version="2024-01-01"),
        lambda: create_dashboard(name="d", definition='{"kind": "Dashboard"}'),
        lambda: delete_dashboard(name="d"),
    ],
    ids=["create_pipeline", "delete_pipeline", "create_dashboard", "delete_dashboard"],
)
@pytest.mark.asyncio
async def test_state_changing_tools_refused_in_read_only(call):
    """Read-only mode refuses every tool that changes stored state.

    The state fixture leaves http_session as None, so a tool that slipped past
    the gate would fail on the session rather than pass quietly.
    """
    with pytest.raises(ToolError) as excinfo:
        await call()
    assert "read-only mode" in str(excinfo.value)
    assert "--allow-write" in str(excinfo.value)


@pytest.mark.asyncio
async def test_execute_sql_sheds_rows_to_fit_byte_budget(monkeypatch):
    """An oversized result loses rows but stays parseable and says why.

    Rows are wider than the truncation notice, so shedding them actually
    shrinks the result; with narrower rows no shed rendering can fit.
    """
    server._state.max_result_bytes = 1200
    _stub_query_rows(
        monkeypatch,
        lambda q: q.startswith("SELECT"),
        [(i, "x" * 200, "2024-01-01 00:00:00") for i in range(10)],
    )
    result = await execute_sql(query="SELECT * FROM users", format="json")

    meta = json.loads(result)
    assert len(result.encode("utf-8")) <= 1200
    assert 0 < meta["row_count"] < 10
    assert meta["truncated"] is True
    assert "result budget" in meta["truncation_reason"]


@pytest.mark.parametrize("fmt", ["csv", "markdown"])
def test_non_json_result_says_when_rows_were_dropped(fmt):
    """A shed must be visible in every format, not only in the JSON envelope.

    csv is execute_sql's default, and a quietly short csv reads as the whole
    answer rather than part of one.
    """
    server._state.max_result_bytes = 600
    rows = [(i, "x" * 60) for i in range(50)]

    result = _process_query_result(
        {"type": "query", "columns": ["id", "val"], "rows": rows, "has_more": False},
        fmt,
        1.0,
    )

    assert "truncated" in result
    assert "result budget" in result
    assert len(result.encode("utf-8")) <= 600


def test_one_outsized_row_still_yields_parseable_json():
    """Shedding has to converge, or the backstop cuts valid JSON into junk.

    A proportional estimate never settles when one row dwarfs the rest, so
    this shape used to exhaust the rounds and get cut blind.
    """
    server._state.max_result_bytes = 65536
    rows = [(0, "x" * 60000)] + [(i, "y" * 10) for i in range(1, 1000)]

    result = _process_query_result(
        {"type": "query", "columns": ["id", "val"], "rows": rows, "has_more": False},
        "json",
        1.0,
    )

    meta = json.loads(result)
    assert len(result.encode("utf-8")) <= 65536
    assert 0 < meta["row_count"] < len(rows)
    assert meta["truncated"] is True


def test_tools_do_not_duplicate_the_payload_as_structured_output():
    """Every tool returns a string, so structuredContent would be a copy.

    With it on, the SDK sends the same bytes twice and the byte budget covers
    half of what actually goes over the wire.
    """
    for name in ("execute_sql", "describe_table", "health_check"):
        assert server.mcp._tool_manager.get_tool(name).output_schema is None, name


def _stub_query_rows(monkeypatch, matcher, rows):
    """Override mocked query results for one family of statements."""
    import conftest

    original = conftest.MockCursor.execute

    def stub(self, query, args=None):
        original(self, query, args)
        if matcher(query):
            self._results = rows
            self._fetch_index = 0

    monkeypatch.setattr(conftest.MockCursor, "execute", stub)


@pytest.mark.asyncio
async def test_truncation_advice_names_only_real_arguments(monkeypatch):
    """Advice must be actionable on the tool that gave it.

    One message was shared by all three query tools and told every caller to
    lower `limit`, which execute_tql does not take. A backticked name that is
    not an argument sends the reader looking for one that is not there.
    """
    import inspect
    import re

    server._state.max_result_bytes = 1200
    rows = [("2024-01-01 00:00:00", "host1", "x" * 120) for _ in range(10)]
    _stub_query_rows(monkeypatch, lambda q: True, rows)

    calls = {
        execute_sql: execute_sql(query="SELECT * FROM users", format="json"),
        execute_tql: execute_tql(
            query="rate(m[5m])",
            start="2024-01-01T00:00:00Z",
            end="2024-01-01T01:00:00Z",
            step="1m",
        ),
        query_range: query_range(
            table="metrics", select="ts, host, avg(cpu) RANGE '5m'", align="1m"
        ),
    }
    for fn, coro in calls.items():
        reason = json.loads(await coro)["truncation_reason"]
        named = set(re.findall(r"`(\w+)`", reason))
        assert named, f"{fn.__name__} gave no actionable argument"
        assert named <= set(inspect.signature(fn).parameters), fn.__name__


@pytest.mark.asyncio
async def test_show_tables_respects_limit():
    """The single-column listing is bounded by limit like any other read."""
    result = await execute_sql(query="SHOW TABLES", limit=1)

    assert "users" in result
    assert "orders" not in result
    assert "truncated at 1 rows" in result


@pytest.mark.asyncio
async def test_execute_sql_select():
    """Test executing a SELECT query"""
    result = await execute_sql(query="SELECT * FROM users")

    assert "id,name" in result
    assert "1," in result
    assert "John" in result


@pytest.fixture
def sql_result_connection(monkeypatch):
    connection = MagicMock()
    connection.__enter__.return_value = connection
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.description = [("value", None)]
    cursor.rowcount = -1
    cursor.fetchmany.return_value = [(1,)]
    cursor.fetchone.return_value = None
    monkeypatch.setattr(server.AppState, "get_connection", lambda _: connection)
    return connection, cursor


@pytest.mark.asyncio
@pytest.mark.parametrize("allow_write", [False, True])
@pytest.mark.parametrize("fmt", ["csv", "json", "markdown"])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1 AS value",
        "/* query tag */ SELECT 1 AS value",
        "-- query tag\nSELECT 1 AS value",
        " \n/* tag\n */ -- tag\r\nSELECT 1 AS value",
        "-- query tag /*\nSELECT 1 AS value /* trailing tag */",
    ],
)
async def test_execute_sql_commented_select(
    sql_result_connection, query, fmt, allow_write
):
    connection, cursor = sql_result_connection
    server._state.allow_write = allow_write

    result = await execute_sql(query=query, format=fmt)

    if fmt == "json":
        payload = json.loads(result)
        assert payload["data"] == [{"value": 1}]
        assert payload["row_count"] == 1
        assert payload["truncated"] is False
    elif fmt == "csv":
        assert result.splitlines() == ["value", "1"]
    else:
        assert "| value |" in result
        assert "| 1 |" in result
    cursor.execute.assert_called_once_with(query)
    cursor.fetchmany.assert_called_once_with(1000)
    cursor.fetchone.assert_called_once_with()
    connection.commit.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        "/* query tag */ SELECT value FROM metrics",
        "-- query tag\nSELECT value FROM metrics",
        "-- query tag /*\nSELECT 1 AS value /* trailing tag */",
    ],
)
async def test_execute_sql_commented_select_drains_truncated_result(
    sql_result_connection, query
):
    connection, cursor = sql_result_connection
    cursor.fetchone.side_effect = [(2,), (3,), None]

    payload = json.loads(await execute_sql(query=query, limit=1, format="json"))

    assert payload["data"] == [{"value": 1}]
    assert payload["row_count"] == 1
    assert payload["truncated"] is True
    cursor.fetchmany.assert_called_once_with(1)
    assert cursor.fetchone.call_count == 3
    connection.commit.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        "/* query tag */ SELECT 1 WHERE false",
        "-- query tag /*\nSELECT 1 AS value /* trailing tag */",
    ],
)
async def test_execute_sql_commented_select_empty_result(sql_result_connection, query):
    connection, cursor = sql_result_connection
    cursor.fetchmany.return_value = []

    payload = json.loads(await execute_sql(query=query, format="json"))

    assert payload["data"] == []
    assert payload["row_count"] == 0
    assert payload["truncated"] is False
    cursor.fetchmany.assert_called_once_with(1000)
    cursor.fetchone.assert_called_once_with()
    connection.commit.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", ["", "/* query tag */ ", "-- query tag\n"])
@pytest.mark.parametrize(
    "query", ["SELECT 1 AS value", "SHOW TABLES", "SHOW DATABASES"]
)
async def test_execute_sql_commented_read_missing_metadata(
    sql_result_connection, prefix, query
):
    connection, cursor = sql_result_connection
    cursor.description = None

    with pytest.raises(ToolError, match="no result-set metadata"):
        await execute_sql(query=prefix + query)
    cursor.fetchmany.assert_not_called()
    cursor.fetchone.assert_not_called()
    connection.commit.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("query", ["SHOW TABLES", "SHOW DATABASES"])
@pytest.mark.parametrize("prefix", ["/* query tag */ ", "-- query tag\n"])
async def test_execute_sql_commented_show_listing(sql_result_connection, prefix, query):
    connection, cursor = sql_result_connection
    cursor.description = [("name", None)]
    cursor.fetchmany.return_value = [("public",)]
    cursor.fetchone.side_effect = [("other",), None]

    result = await execute_sql(query=prefix + query, limit=1, format="json")

    assert result.startswith("name\npublic\n[truncated at 1 rows;")
    cursor.execute.assert_called_once_with(prefix + query)
    cursor.fetchmany.assert_called_once_with(1)
    assert cursor.fetchone.call_count == 2
    connection.commit.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", ["", "/* query tag */ ", "-- query tag\n"])
async def test_execute_sql_commented_write_commits(sql_result_connection, prefix):
    connection, cursor = sql_result_connection
    server._state.allow_write = True
    cursor.description = None
    cursor.rowcount = 2
    query = prefix + "INSERT INTO metrics VALUES (1)"

    result = await execute_sql(query=query)

    assert result == "Query executed successfully. Rows affected: 2"
    cursor.execute.assert_called_once_with(query)
    cursor.fetchmany.assert_not_called()
    cursor.fetchone.assert_not_called()
    connection.commit.assert_called_once_with()


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", ["", "/* query tag */ ", "-- query tag\n"])
async def test_execute_sql_commented_write_still_blocked(sql_result_connection, prefix):
    connection, cursor = sql_result_connection

    with pytest.raises(ToolError, match="Dangerous operation blocked"):
        await execute_sql(query=prefix + "DROP TABLE users")
    cursor.execute.assert_not_called()
    connection.commit.assert_not_called()


@pytest.mark.asyncio
async def test_execute_sql_dangerous_blocked():
    """Test security gate blocking dangerous queries"""
    with pytest.raises(ToolError) as excinfo:
        await execute_sql(query="DROP TABLE users")

    assert str(excinfo.value).startswith("Dangerous operation blocked:")
    assert "Forbidden `DROP` operation" in str(excinfo.value)


def _assert_failed_audit(caplog, name, expected):
    records = [
        r.message for r in caplog.records if r.name == "greptimedb_mcp_server.audit"
    ]
    assert len(records) == 1
    assert f"[AUDIT] {name}" in records[0]
    assert "success=False" in records[0]
    assert f'error="{expected}"' in records[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["database", "read_only", "metadata"])
async def test_execute_sql_failure_status_and_audit(
    sql_result_connection, caplog, failure
):
    """Check the SDK protocol result, not just the tool's exception or text."""
    connection, cursor = sql_result_connection
    server._config = replace(server._config, audit_enabled=True)
    query = "SELECT * FROM mcp_repro_missing_table_9f4a7c21"
    if failure == "database":
        reason = "Table 'mcp_repro_missing_table_9f4a7c21' doesn't exist"
        cursor.execute.side_effect = server.Error(reason)
        expected = f"Error executing query: {reason}"
    elif failure == "read_only":
        query = "DROP TABLE users"
        expected = "Dangerous operation blocked: Forbidden `DROP` operation"
    else:
        cursor.description = None
        expected = "Read query returned no result-set metadata"

    with caplog.at_level(logging.INFO, logger="greptimedb_mcp_server.audit"):
        result = await server.mcp._handle_call_tool(
            None, CallToolRequestParams(name="execute_sql", arguments={"query": query})
        )

    raw = result.model_dump(by_alias=True)
    assert raw["isError"] is True
    assert expected in raw["content"][0]["text"]
    _assert_failed_audit(caplog, "execute_sql", expected)
    if failure == "read_only":
        cursor.execute.assert_not_called()
    else:
        cursor.execute.assert_called_once_with(query)
    connection.commit.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tool, arguments, prefix",
    [
        (
            execute_sql,
            {"query": "SELECT * FROM missing_table"},
            "Error executing query: ",
        ),
        (
            server.query_semantic_graph,
            {
                "view": "summary",
                "start_time": "2024-01-01T00:00:00Z",
                "end_time": "2024-01-01T01:00:00Z",
            },
            "Could not determine whether the semantic graph is readable: ",
        ),
    ],
)
async def test_tool_error_respects_byte_budget(
    sql_result_connection, caplog, tool, arguments, prefix
):
    _, cursor = sql_result_connection
    reason = "缺" * 90 + " Database diagnostic details"
    cursor.execute.side_effect = server.Error(reason)
    budget = 192
    server._state.max_result_bytes = budget
    server._config = replace(server._config, audit_enabled=True)

    with caplog.at_level(logging.INFO, logger="greptimedb_mcp_server.audit"):
        with pytest.raises(ToolError) as excinfo:
            await tool(**arguments)

    original = prefix + reason
    _assert_failed_audit(caplog, tool.__name__, original)
    text = str(excinfo.value)
    assert text == server.truncate_to_budget(original, budget, "output")
    assert len(text.encode("utf-8")) <= budget
    assert "缺" in text and "\ufffd" not in text


@pytest.mark.asyncio
@pytest.mark.parametrize("fmt", ["csv", "json", "markdown"])
async def test_execute_sql_empty_result_status_and_audit(
    sql_result_connection, caplog, fmt
):
    connection, cursor = sql_result_connection
    cursor.fetchmany.return_value = []
    server._config = replace(server._config, audit_enabled=True)

    with caplog.at_level(logging.INFO, logger="greptimedb_mcp_server.audit"):
        result = await server.mcp._handle_call_tool(
            None,
            CallToolRequestParams(
                name="execute_sql",
                arguments={"query": "SELECT 1 AS value WHERE false", "format": fmt},
            ),
        )

    raw = result.model_dump(by_alias=True)
    assert raw["isError"] is False
    if fmt == "json":
        payload = json.loads(raw["content"][0]["text"])
        assert payload["data"] == []
        assert payload["row_count"] == 0
        assert payload["truncated"] is False
    records = [
        r.message for r in caplog.records if r.name == "greptimedb_mcp_server.audit"
    ]
    assert len(records) == 1
    assert "success=True" in records[0]
    assert "error=" not in records[0]
    connection.commit.assert_not_called()


@pytest.mark.asyncio
async def test_execute_sql_write_allowed_when_enabled():
    """Write mode lets destructive SQL bypass the security gate."""
    server._state.allow_write = True
    try:
        result = await execute_sql(query="DROP TABLE users")
    finally:
        server._state.allow_write = False

    assert "Dangerous operation blocked" not in result
    assert "executed successfully" in result


@pytest.mark.asyncio
async def test_execute_sql_show_tables():
    """Test SHOW TABLES query execution"""
    result = await execute_sql(query="SHOW TABLES")

    assert "table_name" in result  # Uses actual column name from cursor.description
    assert "users" in result
    assert "orders" in result


@pytest.mark.asyncio
async def test_execute_sql_show_databases():
    """Test SHOW DATABASES query execution"""
    result = await execute_sql(query="SHOW DATABASES")

    assert "Databases" in result
    assert "public" in result
    assert "greptime_private" in result


@pytest.mark.asyncio
async def test_execute_sql_json_format():
    """Test execute_sql with JSON format"""
    result = await execute_sql(query="SELECT * FROM users", format="json")

    data = json.loads(result)
    assert "data" in data
    assert "row_count" in data
    assert "execution_time_ms" in data
    assert len(data["data"]) == 2


@pytest.mark.asyncio
async def test_execute_sql_markdown_format():
    """Test execute_sql with markdown format"""
    result = await execute_sql(query="SELECT * FROM users", format="markdown")

    assert "|" in result
    assert "id" in result
    assert "name" in result
    assert "---" in result


@pytest.mark.asyncio
async def test_execute_sql_missing_query():
    """Test execute_sql with missing query parameter"""
    with pytest.raises(ToolError) as excinfo:
        await execute_sql(query="")
    assert "Query is required" in str(excinfo.value)


@pytest.mark.asyncio
async def test_execute_sql_invalid_format():
    """Test execute_sql with invalid format parameter"""
    with pytest.raises(ToolError) as excinfo:
        await execute_sql(query="SELECT 1", format="xml")
    assert "Invalid format" in str(excinfo.value)


@pytest.mark.asyncio
async def test_execute_sql_with_limit():
    """Test execute_sql with limit parameter"""
    result = await execute_sql(query="SELECT * FROM users", limit=1)
    assert "id" in result or "name" in result


@pytest.mark.asyncio
async def test_execute_sql_union_allowed():
    """Test execute_sql allows UNION queries"""
    result = await execute_sql(query="SELECT * FROM users UNION SELECT * FROM admins")
    assert "id" in result or "name" in result


@pytest.mark.asyncio
async def test_describe_table():
    """Test describe_table tool returns schema, semantics, samples, and guidance."""
    result = await describe_table(table="users")
    data = json.loads(result)

    assert data["table"] == "users"
    assert data["table_schema"] == "testdb"
    assert data["table_comment"] == "user activity table"
    assert data["schema"]["time_index"] == "ts"
    assert data["schema"]["primary_keys"] == ["id"]
    assert data["schema"]["columns"][0]["name"] == "id"
    assert "comment" not in data["schema"]["columns"][0]
    name_col = next(c for c in data["schema"]["columns"] if c["name"] == "name")
    assert name_col["comment"] == "user name"
    assert data["semantics"]["available"] is True
    assert data["semantics"]["found"] is True
    assert data["semantics"]["signal_type"] == "metric"
    assert data["semantics"]["options"]["metric.type"] == "counter"
    assert data["samples"]["included"] is True
    assert data["samples"]["strategy"] == "latest_by_time_index"
    assert data["samples"]["limit"] == 5
    assert len(data["samples"]["rows"]) == 2
    assert data["guidance"]


@pytest.mark.asyncio
async def test_describe_table_without_samples():
    """Test describe_table can skip sample rows."""
    result = await describe_table(table="users", include_samples=False)
    data = json.loads(result)

    assert data["samples"]["included"] is False
    assert data["semantics"]["found"] is True


@pytest.mark.asyncio
async def test_describe_table_without_semantics():
    """Test describe_table can skip table semantic metadata."""
    result = await describe_table(table="users", include_semantics=False)
    data = json.loads(result)

    assert data["semantics"]["included"] is False
    assert data["samples"]["included"] is True


@pytest.mark.asyncio
async def test_describe_table_without_semantic_row():
    """Test describe_table when table_semantics exists but the table has no row."""
    result = await describe_table(table="orders")
    data = json.loads(result)

    assert data["semantics"]["available"] is True
    assert data["semantics"]["found"] is False
    assert "No table semantic metadata was found" in data["guidance"][0]


@pytest.mark.asyncio
async def test_describe_table_semantics_unavailable():
    """Test describe_table gracefully handles old versions without table_semantics."""

    class Cursor:
        def __init__(self):
            self.query = ""
            self._results = []

        def execute(self, query, args=None):
            self.query = query
            if "information_schema.table_semantics" in query:
                raise server.Error("table not found")
            if "information_schema.tables" in query:
                self._results = []
            elif "information_schema.columns" in query:
                self._results = [
                    ("id", "Int64", "TAG", "NO"),
                    ("ts", "TimestampMillisecond", "TIMESTAMP", "NO"),
                ]
            elif "SELECT * FROM" in query:
                self._results = [(1, "2024-01-01 00:00:00")]

        def fetchall(self):
            return self._results

        def fetchone(self):
            return None

        @property
        def description(self):
            if "SELECT * FROM" in self.query:
                return [("id", None), ("ts", None)]
            return []

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    server._state.pool = None
    server._state.get_connection = lambda: Connection()

    result = await describe_table(table="users")
    data = json.loads(result)

    assert data["schema"]["time_index"] == "ts"
    assert data["semantics"]["available"] is False
    assert data["semantics"]["found"] is False
    assert data["samples"]["included"] is True


@pytest.mark.asyncio
async def test_describe_table_non_object_semantic_options():
    """Test describe_table tolerates semantic_options that is valid JSON but not an object."""

    class Cursor:
        def __init__(self):
            self.query = ""
            self._results = []

        def execute(self, query, args=None):
            self.query = query
            if query.startswith("DESC TABLE information_schema.table_semantics"):
                self._results = [(name,) for name in SEMANTICS_VIEW_COLUMNS]
            elif "information_schema.table_semantics" in query:
                self._results = [
                    (
                        "greptime",
                        "testdb",
                        "users",
                        1,
                        "metric",
                        "opentelemetry",
                        "1.0",
                        "",
                        "declared",
                        "[1, 2, 3]",
                        None,
                    )
                ]
            elif "information_schema.tables" in query:
                self._results = []
            elif "information_schema.columns" in query:
                self._results = [
                    ("id", "Int64", "TAG", "NO"),
                    ("ts", "TimestampMillisecond", "TIMESTAMP", "NO"),
                ]
            elif "SELECT * FROM" in query:
                self._results = [(1, "2024-01-01 00:00:00")]

        def fetchall(self):
            return self._results

        def fetchone(self):
            return None

        @property
        def description(self):
            if "SELECT * FROM" in self.query:
                return [("id", None), ("ts", None)]
            return []

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    server._state.pool = None
    server._state.get_connection = lambda: Connection()

    result = await describe_table(table="users")
    data = json.loads(result)

    assert data["semantics"]["found"] is True
    assert data["semantics"]["options"] == {}
    assert data["semantics"]["raw_options"] == "[1, 2, 3]"
    assert "not a JSON object" in data["semantics"]["options_parse_error"]


@pytest.mark.asyncio
async def test_describe_table_not_found():
    """Test describe_table surfaces a clear error when no columns are visible."""

    class Cursor:
        def __init__(self):
            self.query = ""

        def execute(self, query, args=None):
            self.query = query

        def fetchall(self):
            return []

        @property
        def description(self):
            return []

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    server._state.pool = None
    server._state.get_connection = lambda: Connection()

    result = await describe_table(table="ghost")
    data = json.loads(result)

    assert data["schema"]["columns"] == []
    assert "not found" in data["error"]
    assert "semantics" not in data
    assert "samples" not in data


@pytest.mark.asyncio
async def test_describe_table_invalid_name():
    """Test describe_table with invalid table name"""
    with pytest.raises(ToolError) as excinfo:
        await describe_table(table="123invalid")
    assert "Invalid table name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_describe_table_missing_table():
    """Test describe_table with missing table parameter"""
    with pytest.raises(ToolError) as excinfo:
        await describe_table(table="")
    assert "Table name is required" in str(excinfo.value)


@pytest.mark.asyncio
async def test_health_check():
    """Test health_check tool"""
    result = await health_check()

    health = json.loads(result)
    assert health["status"] == "healthy"
    assert health["host"] == "localhost"
    assert health["port"] == 4002
    assert "version" in health
    assert "response_time_ms" in health


@pytest.mark.asyncio
async def test_execute_tql():
    """Test execute_tql tool"""
    result = await execute_tql(
        query="rate(http_requests_total[5m])",
        start="2024-01-01T00:00:00Z",
        end="2024-01-01T01:00:00Z",
        step="1m",
    )

    data = json.loads(result)
    assert "tql" in data
    assert "data" in data
    assert "row_count" in data
    assert "TQL EVAL" in data["tql"]


@pytest.mark.asyncio
async def test_execute_tql_sheds_rows_to_keep_json_parseable(monkeypatch):
    """Oversized TQL JSON should drop rows before the backstop slices bytes."""
    server._state.max_result_bytes = 1200
    _stub_query_rows(
        monkeypatch,
        lambda query: "TQL" in query.upper(),
        [("2024-01-01 00:00:00", "host1", "x" * 120) for _ in range(10)],
    )

    result = await execute_tql(
        query="rate(http_requests_total[5m])",
        start="2024-01-01T00:00:00Z",
        end="2024-01-01T01:00:00Z",
        step="1m",
    )

    data = json.loads(result)
    assert 0 < data["row_count"] < 10
    assert data["truncated"] is True
    assert "result budget" in data["truncation_reason"]
    assert len(result.encode("utf-8")) <= 1200


@pytest.mark.asyncio
async def test_execute_tql_with_lookback():
    """Test execute_tql with optional lookback parameter"""
    result = await execute_tql(
        query="rate(x[5m])",
        start="2024-01-01T00:00:00Z",
        end="2024-01-01T01:00:00Z",
        step="1m",
        lookback="5m",
    )

    data = json.loads(result)
    assert "tql" in data
    assert "5m" in data["tql"]


@pytest.mark.asyncio
async def test_execute_tql_missing_params():
    """Test execute_tql with missing required parameters"""
    with pytest.raises(ToolError) as excinfo:
        await execute_tql(query="rate(x[5m])", start="", end="", step="")
    assert "required" in str(excinfo.value)


@pytest.mark.asyncio
async def test_execute_tql_injection_blocked():
    """Test execute_tql blocks injection in parameters"""
    with pytest.raises(ToolError) as excinfo:
        await execute_tql(
            query="rate(x[5m])",
            start="2024-01-01'; DROP TABLE users; --",
            end="2024-01-01T01:00:00Z",
            step="1m",
        )
    assert "Invalid characters" in str(excinfo.value)


@pytest.mark.asyncio
async def test_execute_tql_escapes_literal_quotes():
    """Literal start/end values with quotes should be escaped, not injected"""
    result = await execute_tql(
        query="rate(http_requests_total[5m])",
        start="2024-01-01T00:00:00Z'quoted'",
        end="2024-01-01T01:00:00Z",
        step="1m",
    )

    data = json.loads(result)
    # Quotes should be doubled inside the TQL string to keep the literal safe
    assert "2024-01-01T00:00:00Z''quoted''" in data["tql"]


async def _assert_query_failure(tool, arguments, expected, caplog, via_mcp):
    server._config = replace(server._config, audit_enabled=True)
    with caplog.at_level(logging.INFO, logger="greptimedb_mcp_server.audit"):
        if via_mcp:
            result = await server.mcp._handle_call_tool(
                None, CallToolRequestParams(name=tool.__name__, arguments=arguments)
            )
            assert result.is_error is True
            assert expected in result.content[0].text
        else:
            with pytest.raises(ToolError) as excinfo:
                await tool(**arguments)
            assert str(excinfo.value) == expected

    _assert_failed_audit(caplog, tool.__name__, expected)


@pytest.mark.asyncio
@pytest.mark.parametrize("via_mcp", [False, True], ids=["direct", "mcp"])
@pytest.mark.parametrize(
    "tool, arguments, keyword",
    [
        (
            execute_tql,
            {
                "query": "rate(x[5m]); DROP TABLE users",
                "start": "1704067200",
                "end": "1704070800",
                "step": "1m",
            },
            "DROP",
        ),
        (
            query_range,
            # INTO passes fragment validation and is rejected by the security gate.
            {
                "table": "metrics",
                "select": "avg(cpu) RANGE '5m' INTO archive",
                "align": "1m",
            },
            "INTO",
        ),
        (explain_query, {"query": "DROP TABLE users"}, "DROP"),
    ],
)
async def test_query_read_only_rejection(
    sql_result_connection, caplog, tool, arguments, keyword, via_mcp
):
    _, cursor = sql_result_connection
    expected = f"Dangerous operation blocked: Forbidden `{keyword}` operation"
    await _assert_query_failure(tool, arguments, expected, caplog, via_mcp)
    cursor.execute.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("via_mcp", [False, True], ids=["direct", "mcp"])
@pytest.mark.parametrize(
    "tool, arguments, diagnostic",
    [
        (
            execute_tql,
            {"query": "up", "start": "1704067200", "end": "1704070800", "step": "1m"},
            "Error executing TQL",
        ),
        (
            query_range,
            {"table": "metrics", "select": "avg(cpu) RANGE '5m'", "align": "1m"},
            "Error executing range query",
        ),
        (explain_query, {"query": "SELECT * FROM users"}, "Error explaining query"),
    ],
)
async def test_query_database_error(
    sql_result_connection, caplog, tool, arguments, diagnostic, via_mcp
):
    _, cursor = sql_result_connection
    cursor.execute.side_effect = server.Error("Lost connection")
    expected = f"{diagnostic}: Lost connection"
    await _assert_query_failure(tool, arguments, expected, caplog, via_mcp)
    cursor.execute.assert_called_once()


@pytest.mark.asyncio
async def test_query_range():
    """Test query_range tool"""
    result = await query_range(
        table="metrics",
        select="ts, host, avg(cpu) RANGE '5m'",
        align="1m",
        by="host",
    )

    data = json.loads(result)
    assert "query" in data
    assert "data" in data
    assert "ALIGN" in data["query"]


@pytest.mark.asyncio
async def test_query_range_sheds_rows_to_keep_json_parseable(monkeypatch):
    """Oversized RANGE JSON should stay valid instead of being cut mid-object."""
    server._state.max_result_bytes = 1200
    _stub_query_rows(
        monkeypatch,
        lambda query: "ALIGN" in query.upper(),
        [("2024-01-01 00:00:00", "host1", "x" * 120) for _ in range(10)],
    )

    result = await query_range(
        table="metrics",
        select="ts, host, avg(cpu) RANGE '5m'",
        align="1m",
        by="host",
    )

    data = json.loads(result)
    assert 0 < data["row_count"] < 10
    assert data["truncated"] is True
    assert "result budget" in data["truncation_reason"]
    assert len(result.encode("utf-8")) <= 1200


@pytest.mark.asyncio
async def test_query_range_with_where():
    """Test query_range with where condition"""
    result = await query_range(
        table="metrics",
        select="ts, avg(cpu)",
        align="1m",
        where="host = 'server1'",
    )

    data = json.loads(result)
    assert "query" in data
    assert "WHERE" in data["query"]


@pytest.mark.asyncio
async def test_query_range_with_by():
    """Test query_range with BY clause"""
    result = await query_range(
        table="metrics", select="ts, avg(cpu)", align="1m", by="host"
    )

    data = json.loads(result)
    assert "query" in data
    assert "BY" in data["query"]


@pytest.mark.asyncio
async def test_query_range_invalid_table():
    """Test query_range with invalid table name"""
    with pytest.raises(ToolError) as excinfo:
        await query_range(table="123-bad", select="ts, avg(cpu)", align="1m")
    assert "Invalid table name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_query_range_missing_params():
    """Test query_range with missing required parameters"""
    with pytest.raises(ToolError) as excinfo:
        await query_range(table="metrics", select="", align="")
    assert "required" in str(excinfo.value)


@pytest.mark.asyncio
async def test_query_range_injection_blocked():
    """Test query_range blocks injection in where clause"""
    with pytest.raises(ToolError) as excinfo:
        await query_range(
            table="metrics",
            select="ts, avg(cpu)",
            align="1m",
            where="1=1; DROP TABLE users; --",
        )
    assert "Dangerous pattern" in str(excinfo.value)


@pytest.mark.asyncio
async def test_query_range_align_injection_blocked():
    """Test query_range blocks injection in align parameter"""
    with pytest.raises(ToolError) as excinfo:
        await query_range(
            table="metrics",
            select="ts, avg(cpu)",
            align="1m' OR '1'='1",
        )
    assert "Invalid align" in str(excinfo.value)


@pytest.mark.asyncio
async def test_query_range_invalid_align():
    """Test query_range rejects invalid duration format"""
    with pytest.raises(ToolError) as excinfo:
        await query_range(
            table="metrics",
            select="ts, avg(cpu)",
            align="invalid",
        )
    assert "Invalid align" in str(excinfo.value)


@pytest.mark.asyncio
async def test_query_range_fill_injection_blocked():
    """Test query_range blocks injection in fill parameter"""
    with pytest.raises(ToolError) as excinfo:
        await query_range(
            table="metrics",
            select="ts, avg(cpu)",
            align="1m",
            fill="NULL; DROP TABLE users; --",
        )
    assert "Invalid fill" in str(excinfo.value)


@pytest.mark.asyncio
async def test_query_range_valid_fill():
    """Test query_range accepts valid fill values"""
    # Test NULL
    result = await query_range(
        table="metrics", select="ts, avg(cpu)", align="1m", fill="NULL"
    )
    data = json.loads(result)
    assert "FILL NULL" in data["query"]

    # Test numeric
    result = await query_range(
        table="metrics", select="ts, avg(cpu)", align="1m", fill="0"
    )
    data = json.loads(result)
    assert "FILL 0" in data["query"]


@pytest.mark.asyncio
async def test_explain_query():
    """Test explain_query tool"""
    result = await explain_query(query="SELECT * FROM users")

    assert "plan" in result
    assert "|" in result


@pytest.mark.asyncio
async def test_explain_query_with_analyze():
    """Test explain_query with analyze=true"""
    result = await explain_query(query="SELECT * FROM users", analyze=True)

    assert "plan" in result or "|" in result


@pytest.mark.asyncio
async def test_explain_query_missing_query():
    """Test explain_query with missing query parameter"""
    with pytest.raises(ToolError) as excinfo:
        await explain_query(query="")
    assert "query is required" in str(excinfo.value)


def _spy_executed_queries(monkeypatch):
    """Capture every SQL string passed to the mocked cursor."""
    import conftest

    captured = []
    original = conftest.MockCursor.execute

    def spy(self, query, args=None):
        captured.append(query)
        return original(self, query, args)

    monkeypatch.setattr(conftest.MockCursor, "execute", spy)
    return captured


@pytest.mark.asyncio
async def test_explain_query_with_verbose(monkeypatch):
    """analyze=true + verbose=true must emit EXPLAIN ANALYZE VERBOSE"""
    captured = _spy_executed_queries(monkeypatch)

    await explain_query(query="SELECT * FROM users", analyze=True, verbose=True)

    assert any("EXPLAIN ANALYZE VERBOSE" in q for q in captured)


@pytest.mark.asyncio
async def test_explain_query_verbose_without_analyze(monkeypatch):
    """verbose is orthogonal to analyze: EXPLAIN VERBOSE without ANALYZE"""
    captured = _spy_executed_queries(monkeypatch)

    await explain_query(query="SELECT * FROM users", verbose=True)

    assert any(q.strip().startswith("EXPLAIN VERBOSE") for q in captured)


@pytest.mark.asyncio
async def test_explain_query_tql_verbose(monkeypatch):
    """verbose=true on TQL must emit TQL ANALYZE VERBOSE"""
    captured = _spy_executed_queries(monkeypatch)

    await explain_query(query="TQL EVAL (0, 100, '30s') up", analyze=True, verbose=True)

    assert any("TQL ANALYZE VERBOSE" in q for q in captured)


@pytest.mark.asyncio
async def test_read_table_resource():
    """Test reading a table resource"""
    result = await read_table_resource(table="users")

    assert "id,name" in result
    assert "1,John" in result
    assert "2,Jane" in result


@pytest.mark.asyncio
async def test_read_table_resource_invalid_name():
    """Test read_table_resource with invalid table name"""
    with pytest.raises(ResourceError) as excinfo:
        await read_table_resource(table="123invalid")
    assert "Invalid table name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_describe_table_schema_qualified():
    """Test describe_table with schema.table format"""
    result = await describe_table(table="public.users")
    data = json.loads(result)
    assert data["table_schema"] == "public"
    assert data["table_name"] == "users"
    assert data["schema"]["time_index"] == "ts"


@pytest.mark.asyncio
@pytest.mark.parametrize("table", ["greptime.public.users", "other.public.users"])
async def test_describe_table_catalog_qualified(table):
    result = await describe_table(table=table)
    data = json.loads(result)
    assert data["table_schema"] == "public"
    assert data["table_name"] == "users"
    assert data["schema"]["time_index"] == "ts"


@pytest.mark.asyncio
@pytest.mark.parametrize("table", ["public.users", "greptime.public.users"])
async def test_describe_table_qualified_sample(table):
    """Samples use the same schema as the metadata query."""
    executed = []

    class Cursor:
        def __init__(self):
            self.query = ""
            self._results = []

        def execute(self, query, args=None):
            self.query = query
            executed.append(query)
            if "information_schema.columns" in query:
                self._results = [
                    ("id", "Int64", "TAG", "NO"),
                    ("ts", "TimestampMillisecond", "TIMESTAMP", "NO"),
                ]
            elif "information_schema.table_semantics" in query:
                self._results = []
            elif "information_schema.tables" in query:
                self._results = []
            elif "SELECT * FROM" in query:
                self._results = [(1, "2024-01-01 00:00:00")]

        def fetchall(self):
            return self._results

        def fetchone(self):
            return None

        @property
        def description(self):
            if "SELECT * FROM" in self.query:
                return [("id", None), ("ts", None)]
            return []

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    server._state.pool = None
    server._state.get_connection = lambda: Connection()

    result = await describe_table(table=table)
    data = json.loads(result)

    sample_query = next(q for q in executed if "SELECT * FROM" in q)
    assert "`public`.`users`" in sample_query
    assert "greptime" not in sample_query
    assert data["samples"]["strategy"] == "latest_by_time_index"


@pytest.mark.asyncio
async def test_describe_table_error_returns_json():
    """On a database Error, describe_table returns a JSON object, not a bare string."""

    class Cursor:
        def execute(self, query, args=None):
            raise server.Error("boom")

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    server._state.pool = None
    server._state.get_connection = lambda: Connection()

    result = await describe_table(table="public.users")
    data = json.loads(result)
    assert data["table"] == "public.users"
    assert "Error describing table" in data["error"]


@pytest.mark.asyncio
async def test_describe_table_sample_limit_clamped():
    """Test describe_table clamps sample limit."""
    result = await describe_table(table="users", sample_limit=100)
    data = json.loads(result)
    assert data["samples"]["limit"] == 20


@pytest.mark.asyncio
async def test_execute_tql_csv_format():
    """Test execute_tql with CSV format"""
    result = await execute_tql(
        query="rate(http_requests_total[5m])",
        start="2024-01-01T00:00:00Z",
        end="2024-01-01T01:00:00Z",
        step="1m",
        format="csv",
    )
    # CSV format returns raw CSV, not JSON wrapper
    assert "ts" in result or "value" in result


@pytest.mark.asyncio
async def test_execute_tql_invalid_format():
    """Test execute_tql with invalid format parameter"""
    with pytest.raises(ToolError) as excinfo:
        await execute_tql(
            query="rate(x[5m])",
            start="2024-01-01T00:00:00Z",
            end="2024-01-01T01:00:00Z",
            step="1m",
            format="xml",
        )
    assert "Invalid format" in str(excinfo.value)


@pytest.mark.asyncio
async def test_query_range_csv_format():
    """Test query_range with CSV format"""
    result = await query_range(
        table="metrics",
        select="ts, avg(cpu)",
        align="1m",
        format="csv",
    )
    # CSV format returns raw CSV, not JSON wrapper
    assert "ts" in result or "avg" in result


@pytest.mark.asyncio
async def test_query_range_invalid_format():
    """Test query_range with invalid format parameter"""
    with pytest.raises(ToolError) as excinfo:
        await query_range(
            table="metrics",
            select="ts, avg(cpu)",
            align="1m",
            format="xml",
        )
    assert "Invalid format" in str(excinfo.value)


@pytest.mark.asyncio
async def test_query_range_schema_qualified_table():
    """Test query_range with schema.table format"""
    result = await query_range(
        table="public.metrics",
        select="ts, avg(cpu)",
        align="1m",
    )
    data = json.loads(result)
    assert "query" in data
    assert "public.metrics" in data["query"]


# Pipeline tools tests


def test_validate_pipeline_name_valid():
    """Test valid pipeline names"""
    assert _validate_pipeline_name("test_pipeline") == "test_pipeline"
    assert _validate_pipeline_name("Pipeline1") == "Pipeline1"
    assert _validate_pipeline_name("_private") == "_private"
    assert _validate_pipeline_name("a") == "a"


def test_validate_pipeline_name_invalid():
    """Test invalid pipeline names"""
    with pytest.raises(ValueError) as excinfo:
        _validate_pipeline_name("")
    assert "Pipeline name is required" in str(excinfo.value)

    with pytest.raises(ValueError) as excinfo:
        _validate_pipeline_name("123invalid")
    assert "Invalid pipeline name" in str(excinfo.value)

    with pytest.raises(ValueError) as excinfo:
        _validate_pipeline_name("test-pipeline")
    assert "Invalid pipeline name" in str(excinfo.value)

    with pytest.raises(ValueError) as excinfo:
        _validate_pipeline_name("test.pipeline")
    assert "Invalid pipeline name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_list_pipelines():
    """Test list_pipelines tool"""
    result = await list_pipelines()
    # Since we're using mocked DB, check for expected output format
    assert "No pipelines found." in result or "name" in result


@pytest.mark.asyncio
async def test_list_pipelines_with_name():
    """Test list_pipelines with specific name filter"""
    result = await list_pipelines(name="test_pipeline")
    assert "No pipelines found." in result or "name" in result


@pytest.mark.asyncio
async def test_list_pipelines_missing_table_returns_empty():
    """A fresh instance with no pipeline table yet is reported as empty, not an error."""

    class Cursor:
        def execute(self, query, args=None):
            error = server.Error("Table 'greptime_private.pipelines' doesn't exist")
            error.errno = 1146
            raise error

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    server._state.pool = None
    server._state.get_connection = lambda: Connection()

    result = await list_pipelines()
    assert result == "No pipelines found."


@pytest.mark.asyncio
async def test_list_pipelines_other_error_still_reported():
    """Non-TableNotFound database errors must not be masked as an empty list."""

    class Cursor:
        def execute(self, query, args=None):
            error = server.Error("connection lost")
            error.errno = 2013
            raise error

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    server._state.pool = None
    server._state.get_connection = lambda: Connection()

    result = await list_pipelines()
    assert "Error listing pipelines" in result


@pytest.mark.asyncio
async def test_create_pipeline_invalid_name(write_mode):
    """Test create_pipeline with invalid name"""
    with pytest.raises(ToolError) as excinfo:
        await create_pipeline(name="123-invalid", pipeline="version: 2")
    assert "Invalid pipeline name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_dryrun_pipeline_invalid_pipeline_name():
    """Test dryrun_pipeline with invalid pipeline name"""
    with pytest.raises(ToolError) as excinfo:
        await dryrun_pipeline(pipeline_name="123-invalid", data='{"message": "test"}')
    assert "Invalid pipeline name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_dryrun_pipeline_missing_data():
    """Test dryrun_pipeline without required data parameter"""
    result = await dryrun_pipeline(pipeline="version: 2", data="")
    assert "Error: data parameter is required" in result


@pytest.mark.asyncio
async def test_dryrun_pipeline_both_pipeline_and_name():
    """Test dryrun_pipeline with both pipeline and pipeline_name (should error)"""
    result = await dryrun_pipeline(
        pipeline="version: 2", pipeline_name="test_pipeline", data='{"message": "test"}'
    )
    assert "Error: Provide either 'pipeline' or 'pipeline_name', not both" in result


@pytest.mark.asyncio
async def test_dryrun_pipeline_neither_pipeline_nor_name():
    """Test dryrun_pipeline without pipeline or pipeline_name (should error)"""
    result = await dryrun_pipeline(data='{"message": "test"}')
    assert "Error: Provide either 'pipeline' or 'pipeline_name'" in result


@pytest.mark.asyncio
async def test_delete_pipeline_invalid_name(write_mode):
    """Test delete_pipeline with invalid name"""
    with pytest.raises(ToolError) as excinfo:
        await delete_pipeline(name="123-invalid", version="2024-01-01")
    assert "Invalid pipeline name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_delete_pipeline_missing_version(write_mode):
    """Test delete_pipeline with missing version"""
    result = await delete_pipeline(name="test_pipeline", version="")
    assert "Error: version is required" in result


# Dashboard tools tests


def test_validate_dashboard_name_valid():
    """Test valid dashboard names"""
    assert _validate_dashboard_name("test_dashboard") == "test_dashboard"
    assert _validate_dashboard_name("Dashboard1") == "Dashboard1"
    assert _validate_dashboard_name("_private") == "_private"
    assert _validate_dashboard_name("a") == "a"
    assert _validate_dashboard_name("test-dashboard") == "test-dashboard"
    assert _validate_dashboard_name("dash_board-123") == "dash_board-123"


def test_validate_dashboard_name_invalid():
    """Test invalid dashboard names"""
    with pytest.raises(ValueError) as excinfo:
        _validate_dashboard_name("")
    assert "Dashboard name is required" in str(excinfo.value)

    with pytest.raises(ValueError) as excinfo:
        _validate_dashboard_name("123invalid")
    assert "Invalid dashboard name" in str(excinfo.value)

    with pytest.raises(ValueError) as excinfo:
        _validate_dashboard_name("test.dashboard")
    assert "Invalid dashboard name" in str(excinfo.value)

    with pytest.raises(ValueError) as excinfo:
        _validate_dashboard_name("test dashboard")
    assert "Invalid dashboard name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_create_dashboard_invalid_name(write_mode):
    """Test create_dashboard with invalid name"""
    with pytest.raises(ToolError) as excinfo:
        await create_dashboard(name="123.invalid", definition='{"kind": "Dashboard"}')
    assert "Invalid dashboard name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_create_dashboard_invalid_json(write_mode):
    """Test create_dashboard with invalid JSON"""
    result = await create_dashboard(name="test_dashboard", definition="not valid json")
    assert "Error: Invalid JSON definition" in result


@pytest.mark.asyncio
async def test_delete_dashboard_invalid_name(write_mode):
    """Test delete_dashboard with invalid name"""
    with pytest.raises(ToolError) as excinfo:
        await delete_dashboard(name="123.invalid")
    assert "Invalid dashboard name" in str(excinfo.value)


@pytest.mark.asyncio
async def test_audit_uses_registered_tool_name(caplog):
    """Audit records the name the client called, not the function's."""
    server._config = replace(server._config, audit_enabled=True)

    @server.tool(name="renamed_tool")
    async def original_name() -> str:
        return "ok"

    try:
        with caplog.at_level(logging.INFO, logger="greptimedb_mcp_server.audit"):
            await original_name()
    finally:
        server.mcp.remove_tool("renamed_tool")

    assert "[AUDIT] renamed_tool" in caplog.text


@pytest.mark.asyncio
async def test_tool_parameter_descriptions_reach_sdk_schema():
    tools = await server.mcp.list_tools()
    for tool in tools:
        for name, parameter in tool.input_schema["properties"].items():
            assert parameter.get("description"), (tool.name, name)
    dryrun = next(tool for tool in tools if tool.name == "dryrun_pipeline")
    assert "data" in dryrun.input_schema["required"]


@pytest.mark.asyncio
@pytest.mark.parametrize("fmt", ["csv", "markdown", "json"])
@pytest.mark.parametrize("count", [2, 3])
async def test_sql_reports_row_limit_truncation(monkeypatch, fmt, count):
    _stub_query_rows(
        monkeypatch,
        lambda q: q.startswith("SELECT"),
        [(i, "name") for i in range(count)],
    )
    result = await execute_sql(query="SELECT id FROM users", limit=2, format=fmt)
    if fmt == "json":
        assert json.loads(result)["truncated"] is (count > 2)
    else:
        assert ("truncated" in result) is (count > 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("fmt", ["csv", "markdown", "json"])
@pytest.mark.parametrize("count", [2, 3])
async def test_tql_reports_read_limit_truncation(monkeypatch, fmt, count):
    monkeypatch.setattr(server, "MAX_QUERY_LIMIT", 2)
    _stub_query_rows(
        monkeypatch,
        lambda q: q.startswith("TQL"),
        [(i, "host", i) for i in range(count)],
    )
    result = await execute_tql(query="cpu", start="0", end="10", step="1s", format=fmt)
    if fmt == "json":
        data = json.loads(result)
        assert data["row_count"] == 2
        assert data["truncated"] is (count > 2)
    else:
        assert ("truncated" in result) is (count > 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("fmt", ["csv", "markdown", "json"])
@pytest.mark.parametrize("count", [2, 3])
async def test_range_reports_limit_truncation(monkeypatch, fmt, count):
    _stub_query_rows(
        monkeypatch,
        lambda q: "ALIGN" in q.upper(),
        [("2024-01-01 00:00:00", "host", i) for i in range(count)],
    )
    result = await query_range(
        table="t", select="ts, host, avg(v) RANGE '5m'", align="1m", limit=2, format=fmt
    )
    if fmt == "json":
        data = json.loads(result)
        assert data["row_count"] == 2
        assert data["truncated"] is (count > 2)
        # The mock ignores LIMIT; a database stops at it, so the probe row
        # has to be asked for in the statement itself.
        assert data["query"].endswith("LIMIT 3")
    else:
        assert ("truncated" in result) is (count > 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("query", ["SHOW TABLES", "SHOW DATABASES"])
@pytest.mark.parametrize("limit", [1, 2, 3])
async def test_listing_truncation_advice_respects_limit_cap(monkeypatch, query, limit):
    monkeypatch.setattr(server, "MAX_QUERY_LIMIT", 2)
    _stub_query_rows(monkeypatch, lambda q: q == query, [("a",), ("b",), ("c",)])
    result = await execute_sql(query=query, limit=limit)
    assert "truncated" in result
    if limit == 1:
        assert "raise `limit` up to 2" in result
    else:
        assert "raise `limit`" not in result
        assert "information_schema" in result
