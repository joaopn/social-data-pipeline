"""`sdp_data`, the module the assistant's scripts query with: against a stand-in MCP server behind the real gateway (SSE for postgres, streamable HTTP for starrocks and mongo), as in the sandbox. The calls through the gateway are skipped when the `mcp` package is not installed, `as_frame` when pandas is not."""

import importlib.util
import json
import shutil
import socket
import subprocess
import sys
import time

import pytest
import standins

from social_data_pipeline.chat import claude, sdp_data
from social_data_pipeline.gateway.server import Gateway
from social_data_pipeline.gateway.table import MCP, Listener, Table, Upstream

HAS_MCP = importlib.util.find_spec("mcp") is not None
HAS_PANDAS = importlib.util.find_spec("pandas") is not None
needs_mcp = pytest.mark.skipif(not HAS_MCP, reason="the mcp package is not installed")
TOOLS = [{"name": name, "inputSchema": {"type": "object"}} for name in ("read_query", "write_query", "execute_sql", "query", "aggregate")]


def starrocks_result(columns, rows):
    return {"content": [{"type": "text", "text": "cut text"}], "structuredContent": {"success": True, "execution_time": 0.01, "column_names": columns, "rows": rows}}


def text_result(text, error=False):
    return {"content": [{"type": "text", "text": text}], **({"isError": True} if error else {})}


@pytest.fixture(autouse=True)
def unrecorded(monkeypatch):
    """Under `python -m pytest` the running script is pytest's own `__main__.py`: nothing is recorded beside it."""
    monkeypatch.setattr(sdp_data, "_SCRIPT", None, raising=False)


@pytest.fixture
def served(monkeypatch):
    """The real gateway with a postgres (SSE) and a starrocks and mongo (streamable HTTP) listener, all forwarding to one stand-in MCP server whose answers come from `.answers[tool]` (a result, or a function of the arguments); `.calls` holds the (tool, arguments) it was called with. The environment is the sandbox's, with all three attached."""
    calls, answers = [], {}

    def call(tool, arguments):
        calls.append((tool, arguments))
        answer = answers[tool]
        return answer(arguments) if callable(answer) else answer

    server = standins.serve(standins.Mcp, tools=TOOLS, call=call)
    upstream = Upstream("http", "127.0.0.1", server.server_address[1])
    gw = Gateway(Table("127.0.0.1", (Listener(0, MCP, upstream, paths=("/sse", "/messages/")), Listener(0, MCP, upstream, paths=("/mcp",)), Listener(0, MCP, upstream, paths=("/mcp",))), ""), "", log=lambda line: None)
    gw.start()
    monkeypatch.setitem(sdp_data.DATABASES, "postgres", (gw.ports[0], "sse", "/sse"))
    monkeypatch.setitem(sdp_data.DATABASES, "starrocks", (gw.ports[1], "http", "/mcp"))
    monkeypatch.setitem(sdp_data.DATABASES, "mongo", (gw.ports[2], "http", "/mcp"))
    monkeypatch.setenv("SDP_CHAT_GATEWAY", "127.0.0.1")
    monkeypatch.setenv("SDP_CHAT_DATABASES", "postgres,mongo,starrocks")
    server.calls, server.answers = calls, answers
    yield server
    gw.stop()
    standins.stop(server)


def test_the_table_is_the_runners_and_the_module_stands_alone(tmp_path):
    """Bug class: the helper's copy of the gateway's ports drifting from the runner's (every query sent to the wrong server), or the module importing the chat package, which `python3 -I` in the sandbox cannot see."""
    assert sdp_data.DATABASES == claude.DATABASES
    shutil.copy(sdp_data.__file__, tmp_path / "sdp_data.py")
    done = subprocess.run([sys.executable, "-I", "-c", "import sys; sys.path.insert(0, sys.argv[1]); import sdp_data; print(sdp_data.read_query.__name__)", str(tmp_path)], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0 and done.stdout.strip() == "read_query", done.stderr


def test_a_scripts_queries_are_recorded_beside_it_and_replaced_by_its_next_run(tmp_path):
    """Bug class: a figure shown with the queries of an earlier run, a failed query recorded as one of its own, a record that grows without a bound or lands in the folder the script changed to, or a piped script's queries put under some other name."""
    shutil.copy(sdp_data.__file__, tmp_path / "sdp_data.py")
    (tmp_path / "elsewhere").mkdir()
    # The call to the server is replaced: it answers two rows, or a refusal for a query that says so.
    script = """
import json, os, sys
sys.path.insert(0, sys.argv[1])
import sdp_data
os.chdir(sys.argv[2])
os.environ.update(SDP_CHAT_GATEWAY="127.0.0.1", SDP_CHAT_DATABASES="starrocks,mongo")
for server, query in json.loads(sys.argv[3]):
    query = "x" * 300_000 if query == "large" else query
    good = {"content": [{"type": "text", "text": "[{}, {}]"}], "structuredContent": {"success": True, "column_names": ["n"], "rows": [[1], [2]]}}
    sdp_data._run = lambda make: {"isError": True} if query == "bad" else good
    try:
        sdp_data.read_query(server, query)
    except sdp_data.QueryError:
        pass
"""
    (tmp_path / "volume.py").write_text(script)
    record = tmp_path / "volume.query.json"

    def run(queries, piped=False):
        done = subprocess.run([sys.executable, "-I", "-" if piped else "volume.py", str(tmp_path), "elsewhere", json.dumps(queries)], cwd=tmp_path, input=script if piped else None, capture_output=True, text=True, timeout=60)
        assert done.returncode == 0, done.stderr
        return done.stderr

    run([["starrocks", f"SELECT {i}"] for i in range(25)])
    first = json.loads(record.read_text())
    assert [entry["query"] for entry in first["queries"]] == [f"SELECT {i}" for i in range(20)] and first["more"] == 5
    find = {"collection": "c", "filter": {"a": "\u00e9"}}
    run([["mongo", find], ["starrocks", "bad"], ["starrocks", "large"]])
    second = json.loads(record.read_text())
    assert [(entry["server"], entry["query"], entry["rows"]) for entry in second["queries"]] == [("mongo", find, 2)] and second["more"] == 1
    assert set(second["queries"][0]) == {"server", "query", "seconds", "rows", "at"}
    record.unlink()
    run([["starrocks", "SELECT 1"]], piped=True)
    assert sorted(path.name for path in tmp_path.iterdir() if path.name != "__pycache__") == ["elsewhere", "sdp_data.py", "volume.py"] and list((tmp_path / "elsewhere").iterdir()) == []
    record.mkdir()
    assert run([["starrocks", "SELECT 1"]]).startswith("sdp_data: the query was not recorded in volume.query.json")


@needs_mcp
def test_starrocks_rows_come_back_as_dicts_through_the_gateway(served):
    """Bug class: the rows read from the tool's text (cut at 10,000 characters by the server) instead of its structured result, or the SQL sent under the wrong argument."""
    served.answers["read_query"] = starrocks_result(["month", "n"], [["2024-01", 5], ["2024-02", 7]])
    assert sdp_data.read_query("starrocks", "SELECT month, n FROM t") == [{"month": "2024-01", "n": 5}, {"month": "2024-02", "n": 7}]
    assert served.calls == [("read_query", {"query": "SELECT month, n FROM t"})]


@needs_mcp
@pytest.mark.skipif(not HAS_PANDAS, reason="pandas is not installed")
def test_as_frame_gives_a_dataframe_and_keeps_the_columns_of_an_empty_result(served):
    """Bug class: an empty result losing its columns (a script's `df["n"]` failing with a KeyError instead of finding no rows)."""
    served.answers["read_query"] = starrocks_result(["month", "n"], [["2024-01", 5]])
    frame = sdp_data.read_query("starrocks", "SELECT 1", as_frame=True)
    assert list(frame.columns) == ["month", "n"] and frame["n"].tolist() == [5]
    served.answers["read_query"] = starrocks_result(["month", "n"], [])
    empty = sdp_data.read_query("starrocks", "SELECT 1", as_frame=True)
    assert list(empty.columns) == ["month", "n"] and len(empty) == 0


@needs_mcp
def test_postgres_rows_are_read_from_the_servers_text_without_running_it(served):
    """Bug class: postgres-mcp's answer (Python's text of a list of dicts) read with `eval`, or a Decimal, a datetime with its zone or a UUID failing the read; a value of another type passing silently."""
    text = "[{'n': Decimal('12'), 'share': Decimal('0.5'), 'at': datetime.datetime(2024, 1, 2, 3, 4, tzinfo=datetime.timezone.utc), 'id': UUID('12345678-1234-5678-1234-567812345678'), 'x': None, 'neg': -1}]"
    served.answers["execute_sql"] = text_result(text)
    rows = sdp_data.read_query("postgres", "SELECT ...")
    assert rows == [{"n": 12, "share": 0.5, "at": sdp_data.datetime.datetime(2024, 1, 2, 3, 4, tzinfo=sdp_data.datetime.timezone.utc), "id": "12345678-1234-5678-1234-567812345678", "x": None, "neg": -1}]
    assert served.calls == [("execute_sql", {"sql": "SELECT ..."})]
    served.answers["execute_sql"] = text_result("[{'n': __import__('os').getpid()}]")
    with pytest.raises(sdp_data.QueryError, match=r"^sdp_data: postgres: .*cannot be read"):
        sdp_data.read_query("postgres", "SELECT ...")


@needs_mcp
def test_a_postgres_result_over_one_mib_is_read_whole_over_sse(served):
    """Bug class (measured: the `mcp` package's SSE transport caps one event at 1 MiB with no setting): a large result failing, or hanging until the time limit, on PostgreSQL only."""
    served.answers["execute_sql"] = text_result(repr([{"word": "x" * 1000, "i": i} for i in range(1500)]))
    rows = sdp_data.read_query("postgres", "SELECT ...", timeout=20)
    assert len(rows) == 1500 and rows[-1]["i"] == 1499


@needs_mcp
def test_mongo_asks_for_one_row_more_than_the_bound_and_never_takes_the_servers_default_of_100(served):
    """Bug class: a find without a limit cut silently at the server's default of 100 documents; an aggregation not bounded on the server."""
    served.answers["query"] = text_result('[{"_id": "65a", "n": 1}]')
    served.answers["aggregate"] = text_result('[{"_id": "2024-01", "n": 3}]')
    assert sdp_data.read_query("mongo", {"collection": "posts", "database": "reddit", "filter": {"n": 1}}, max_rows=10, timeout=5) == [{"_id": "65a", "n": 1}]
    assert sdp_data.read_query("mongo", {"collection": "posts", "pipeline": [{"$group": {"_id": "$month", "n": {"$sum": 1}}}]}, max_rows=10, timeout=5) == [{"_id": "2024-01", "n": 3}]
    assert served.calls == [
        ("query", {"collection": "posts", "database": "reddit", "filter": {"n": 1}, "maxTimeMS": 5000, "limit": 11}),
        ("aggregate", {"collection": "posts", "maxTimeMS": 5000, "pipeline": [{"$group": {"_id": "$month", "n": {"$sum": 1}}}, {"$limit": 11}]}),
    ]


@needs_mcp
def test_the_bounds_fail_loudly_naming_the_database_and_the_bound(served):
    """Bug class: a result over a bound cut silently, read without end, or waited on without end."""
    served.answers["read_query"] = starrocks_result(["n"], [[1], [2], [3]])
    with pytest.raises(sdp_data.QueryError, match=r"^sdp_data: starrocks: the result has more than 2 rows \(max_rows\)"):
        sdp_data.read_query("starrocks", "SELECT n FROM t", max_rows=2)
    served.answers["read_query"] = starrocks_result(["s"], [["y" * 1000]] * 200)
    with pytest.raises(sdp_data.QueryError, match=r"^sdp_data: starrocks: the answer is larger than 50,000 bytes \(max_bytes\)"):
        sdp_data.read_query("starrocks", "SELECT s FROM t", max_bytes=50_000, timeout=20)

    def slow(arguments):
        time.sleep(3)
        return starrocks_result(["n"], [[1]])

    served.answers["read_query"] = slow
    started = time.monotonic()
    with pytest.raises(sdp_data.QueryError, match=r"^sdp_data: starrocks: no answer within 0.5 seconds \(timeout\)"):
        sdp_data.read_query("starrocks", "SELECT sleep(3)", timeout=0.5)
    assert time.monotonic() - started < 2.5


@needs_mcp
@pytest.mark.parametrize("database, tool, answer, reason", [
    ("starrocks", "read_query", {"content": [{"type": "text", "text": "Error: denied"}], "structuredContent": {"success": False, "error_message": "Access denied; you need the SELECT privilege"}}, "Access denied; you need the SELECT privilege"),
    ("starrocks", "read_query", text_result("Unknown table x", error=True), "Unknown table x"),
    ("postgres", "execute_sql", text_result("Error: permission denied for table posts"), "permission denied for table posts"),
    ("mongo", "query", text_result("Failed to query collection posts: not authorized", error=True), "not authorized"),
])
def test_a_refusal_of_the_server_is_raised_with_the_database_and_its_reason(served, database, tool, answer, reason):
    """Bug class: an MCP error (a refused or failed query) read as an empty result, or raised without saying which database refused and why."""
    served.answers[tool] = answer
    query = {"collection": "posts"} if database == "mongo" else "SELECT 1"
    with pytest.raises(sdp_data.QueryError, match=rf"^sdp_data: {database}: the query was refused: .*{reason}"):
        sdp_data.read_query(database, query, timeout=10)


def test_a_database_not_attached_or_unknown_is_refused_before_any_connection(monkeypatch):
    """Bug class: a script reaching a database the chat was not given, or a typo failing as a connection error."""
    monkeypatch.setenv("SDP_CHAT_GATEWAY", "127.0.0.1")
    monkeypatch.setenv("SDP_CHAT_DATABASES", "mongo")
    with socket.socket() as listening:
        listening.bind(("127.0.0.1", 0))
        listening.listen()
        listening.settimeout(0.2)
        monkeypatch.setitem(sdp_data.DATABASES, "starrocks", (listening.getsockname()[1], "http", "/mcp"))
        with pytest.raises(sdp_data.QueryError, match=r"^sdp_data: starrocks is not attached to this chat \(attached: mongo\)$"):
            sdp_data.read_query("starrocks", "SELECT 1")
        with pytest.raises(TimeoutError):
            listening.accept()
    with pytest.raises(sdp_data.QueryError, match=r"^sdp_data: 'mysql' is not a database server: "):
        sdp_data.read_query("mysql", "SELECT 1")


def test_a_database_name_in_place_of_the_server_says_the_first_argument_is_the_server():
    """Bug class: the assistant passing the StarRocks database (`reddit`) as the first argument and being told only that it is unknown, with nothing saying where the database name goes."""
    with pytest.raises(sdp_data.QueryError) as raised:
        sdp_data.read_query("reddit", "SELECT 1 FROM comments")
    assert str(raised.value) == "sdp_data: 'reddit' is not a database server: give starrocks, postgres or mongo, and name databases and tables inside the query (for example reddit.comments)"


@needs_mcp
def test_the_server_is_taken_by_position_or_by_the_keyword_server(served):
    """Bug class: the rename breaking the positional call scripts already make, or the keyword the role text names (`server=`) not being accepted; the old keyword `database=` is not taken."""
    served.answers["read_query"] = starrocks_result(["n"], [[1]])
    assert sdp_data.read_query("starrocks", "SELECT 1 AS n FROM reddit.comments") == [{"n": 1}]
    assert sdp_data.read_query(server="starrocks", query="SELECT 1 AS n FROM reddit.comments") == [{"n": 1}]
    assert served.calls == [("read_query", {"query": "SELECT 1 AS n FROM reddit.comments"})] * 2
    with pytest.raises(TypeError):
        sdp_data.read_query(database="starrocks", query="SELECT 1")


@pytest.mark.parametrize("query, reason", [
    ("db.posts.find()", "must be a dict"),
    ({"collection": "posts", "pipeline": [], "filter": {}}, "does not take \\(filter\\)"),
    ({"filter": {}}, "needs \"collection\""),
    ({"collection": "posts", "limit": 0}, "\"limit\" must be"),
])
def test_a_mongo_query_of_another_shape_is_refused_saying_the_shape(monkeypatch, query, reason):
    """Bug class: a query the helper cannot send as asked (a key dropped silently, a shell string) reaching the server as something else."""
    monkeypatch.setenv("SDP_CHAT_GATEWAY", "127.0.0.1")
    monkeypatch.setenv("SDP_CHAT_DATABASES", "mongo")
    with pytest.raises(sdp_data.QueryError, match=f"^sdp_data: mongo: .*{reason}"):
        sdp_data.read_query("mongo", query)


# ── the query time limit ──────────────────────────────────────────────────


@pytest.fixture
def recorded(monkeypatch):
    """`read_query` with the MCP call replaced: `.calls` holds the (tool, arguments, timeout, limit) each call was given; the answer is an empty MongoDB result."""
    calls = []

    async def call(database, url, kind, tool, arguments, max_bytes, timeout, limit=None):
        calls.append((tool, arguments, timeout, limit))
        return text_result("[]")

    monkeypatch.setattr(sdp_data, "_call", call)
    monkeypatch.setenv("SDP_CHAT_GATEWAY", "127.0.0.1")
    monkeypatch.setenv("SDP_CHAT_DATABASES", "postgres,mongo,starrocks")
    monkeypatch.delenv("SDP_CHAT_QUERY_SECONDS", raising=False)
    return calls


def test_the_limits_constants_are_the_runners():
    """Bug class: the helper's copy of the limit's variable, bound or margin drifting from the runner's (the helper then waits on another limit than the role text names)."""
    assert (sdp_data.QUERY_ENV, sdp_data.QUERY_SECONDS_MAX, sdp_data.QUERY_MARGIN) == (claude.QUERY_ENV, claude.QUERY_SECONDS_MAX, claude.QUERY_MARGIN_SECONDS)


@pytest.mark.parametrize("limit, asked, timeout, max_time_ms", [
    (None, None, 100.0, 100_000),
    (None, 300, 300, 300_000),
    ("90", None, 100.0, 90_000),
    ("90", 300, 100.0, 90_000),
    ("90", 30, 30, 30_000),
    ("90", 95, 95, 90_000),
    ("3600", None, 3610.0, 3_600_000),
])
def test_the_timeout_follows_the_query_limit(monkeypatch, recorded, limit, asked, timeout, max_time_ms):
    """Bug class: a script waiting past the limit the database enforces (or giving up before it), a larger `timeout=` not lowered, MongoDB asked for a longer `maxTimeMS` than the limit, or without a limit today's default of 100 s changed."""
    if limit is not None:
        monkeypatch.setenv("SDP_CHAT_QUERY_SECONDS", limit)
    keywords = {} if asked is None else {"timeout": asked}
    assert sdp_data.read_query("mongo", {"collection": "posts"}, **keywords) == []
    [(tool, arguments, waited, given)] = recorded
    assert tool == "query" and waited == timeout and arguments["maxTimeMS"] == max_time_ms
    assert given == (None if limit is None else int(limit))


@pytest.mark.parametrize("value", ["0", "3601", "abc", "9.5", "12345"])
def test_a_malformed_limit_fails_the_call_naming_the_variable(monkeypatch, recorded, value):
    """Bug class: a malformed limit taken as none (the script then waits on another limit than the database's)."""
    monkeypatch.setenv("SDP_CHAT_QUERY_SECONDS", value)
    with pytest.raises(sdp_data.QueryError, match="SDP_CHAT_QUERY_SECONDS is not a whole number of seconds from 1 to 3600"):
        sdp_data.read_query("starrocks", "SELECT 1")
    assert recorded == []


@pytest.mark.parametrize("database, message, hinted", [
    ("mongo", "Failed to query collection posts: operation exceeded time limit", True),
    ("starrocks", "Error executing statement: Query reached its timeout of 90 seconds", True),
    ("starrocks", "Access denied; you need the SELECT privilege", False),
    ("postgres", "canceling statement due to statement timeout", False),
])
def test_a_refusal_for_the_time_limit_names_the_limit_and_the_queue(database, message, hinted):
    """Bug class: the assistant told only that the query was refused when the database stopped it at the limit, with nothing pointing to the query queue; or PostgreSQL, which ignores the limit, said to be stopped by it."""
    text = str(sdp_data._refused(database, message, 90))
    assert text.startswith(f"sdp_data: {database}: the query was refused: ")
    assert ("stopped after 90 seconds (the chat's query time limit)" in text and "query queue" in text) is hinted
    assert "query queue" not in str(sdp_data._refused(database, message))


@pytest.mark.parametrize("asked, timeout", [(None, 100.0), (300, 300), (30, 30)])
def test_postgres_keeps_its_timeout_whatever_the_limit(monkeypatch, recorded, asked, timeout):
    """Bug class: a PostgreSQL call (whose server ignores the limit and keeps its own) cut short, or its caller's `timeout=` lowered, by the limit of MongoDB and StarRocks."""
    monkeypatch.setenv("SDP_CHAT_QUERY_SECONDS", "20")
    keywords = {} if asked is None else {"timeout": asked}
    assert sdp_data.read_query("postgres", "SELECT 1", **keywords) == []
    [(tool, arguments, waited, given)] = recorded
    assert tool == "execute_sql" and waited == timeout and given is None
