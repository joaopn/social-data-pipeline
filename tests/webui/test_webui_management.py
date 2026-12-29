"""Tests for the Management pages (`webui.management`, `webui.pages`): what they show of the broker's answers, and the properties that hold over all of them.

The contracts pinned here, each test naming the bug class it catches:

- h. Markup, quotes and a `javascript:` string in every kind of text the broker hands over (a source name, a profile, state-file values of several JSON types, a progress file name, an error-log section, a verify message, a run's source and flags, a run's output, an audit value, a command's output and errors) are served escaped, in element and attribute positions; no form value or option is made from them; no name that is not plain becomes a link.
- i. No GET or HEAD of any route asks the broker for anything but a read verb or `hello`.
- j. Each read of each page failing on its own leaves the page and its other blocks.
- k. The scans of `test_webui_pages.py` (no inline script, style or event attribute) over every new page and partial; the headers over the new routes are in `test_webui_guard.py`.
- And what each page shows: the sources, a source's state, finished files and error logs (one too large: the terminal command instead), the databases with their checks, the runs, one run's facts and its cancel form while it is alive, the broker's greeting, the audit view and the table of actions.

Every special character in this file is written as an escape.
"""

from __future__ import annotations

import html
import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from test_webui_pages import inline_code
from webui_helpers import (
    PASSWORD,
    RUN_ID,
    a_run,
    choose,
    confirm,
    db_status,
    db_verify,
    error_logs,
    figures_read,
    form_token,
    log_in,
    main_html,
    pending_path,
    run_list,
    source_list,
    source_progress,
    source_settings,
    source_status,
)

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.control import verbs
from social_data_pipeline.webui import actions, overview, words

HOSTILE = "<script>alert('x')</script>\"&"
SCRIPT = "javascript:alert(1)"
RAW_MARKS = ("<script>", "alert('x')", "</script>\"")
ESCAPED_MARK = "&lt;script&gt;alert(&#39;x&#39;)&lt;/script&gt;"
HX = {"hx-request": "true"}


@pytest.fixture
def app(make_app):
    return make_app(action_wait_seconds=0.5)


@pytest.fixture
def client(app, make_client):
    made = make_client(app)
    assert log_in(made).status_code == 303
    return made


def raw_hostile(page):
    return [mark for mark in RAW_MARKS if mark in page]


def attributes(page):
    """(name, value) of every attribute of every tag of a page."""
    return [(name, html.unescape(value)) for tag in re.findall(r"<[a-zA-Z][^>]*>", page) for name, value in re.findall(r'\s([a-zA-Z][\w:-]*)="([^"]*)"', tag)]


def hostile_answers(broker):
    """Answers of every read verb with the hostile text in each place the pages show one."""
    broker.answers["source.list"] = source_list({"name": HOSTILE, "profiles": [HOSTILE]}, {"name": SCRIPT, "profiles": []}, {"name": "demo", "profiles": ["parse"]})
    broker.answers["source.status"] = lambda fields: source_status(
        fields["name"], profiles=[HOSTILE, "parse", "postgres_ingest"], platform=HOSTILE, data_types=[HOSTILE, 3, None], paths={HOSTILE: HOSTILE, "parsed": {"nested": HOSTILE}}, warnings=[HOSTILE],
        ingestion=[{"db_type": HOSTILE, "has_state_files": True, "entries": [{"label": HOSTILE, "count": 2, "latest": {"k": HOSTILE}, "in_progress": [HOSTILE, 1, None, True], "failed_count": 1.5, "last_updated": HOSTILE}]}],
    )
    item = {"data_type": HOSTILE, "exists": True, "not_readable": None, "finished": HOSTILE, "being_written": 2, "newest": {"name": HOSTILE, "modified": HOSTILE}}
    broker.answers["source.progress"] = lambda fields: source_progress(fields["name"], warnings=[HOSTILE], stages=[{"stage": HOSTILE, "kind": "parse", "path": HOSTILE, "not_readable": None, "data_types": [item, {**item, "not_readable": HOSTILE}]}])
    broker.answers["source.error_logs"] = lambda fields: error_logs(fields["profile"], name=fields["name"], files=[{"label": HOSTILE, "failed": [{"filename": HOSTILE, "error": HOSTILE + "\x1b[31m\nsecond line", "timestamp": HOSTILE}]}], sections=[{"log_file": HOSTILE, "header": [HOSTILE], "output": [HOSTILE, 5]}])
    broker.answers["db.status"] = db_status(
        configured=["postgres", HOSTILE],
        databases=[{"db": "postgres", "path": HOSTILE, "port": HOSTILE, "running": True}, {"db": HOSTILE, "path": HOSTILE, "port": 1, "running": False}],
        auth={"enabled": True, "rw_users": [{"db": "postgres", "user": HOSTILE}]},
        mcp=[{"db": HOSTILE, "port": HOSTILE, "running": True}],
    )
    broker.answers["db.verify"] = db_verify(results={"postgres": {"ok": False, "findings": [{"category": HOSTILE, "message": HOSTILE, "fix": HOSTILE}]}, HOSTILE: {"ok": False, "findings": [{"category": HOSTILE, "message": HOSTILE, "fix": HOSTILE}]}}, ok=False, warnings=[HOSTILE])
    broker.answers["run.list"] = run_list(
        a_run(id=HOSTILE, source=SCRIPT, profile=HOSTILE, state=HOSTILE, flags={HOSTILE: HOSTILE}),
        a_run(source=HOSTILE, flags={"filter": HOSTILE, "n": [HOSTILE]}, started_by=HOSTILE, started=HOSTILE, exit_code=HOSTILE),
        a_run(id="live-0123456789ab", kind="terminal", source="..", state="running"),
    )
    broker.answers["run.logs"] = lambda fields: {"data": {"id": fields["run_id"], "kind": "web", "state": "finished", "text": HOSTILE + "\n" if fields["offset"] == 0 else "", "next_offset": len(HOSTILE) + 1, "complete": True}}
    broker.answers["audit.list"] = {"data": [{"n": 1, "t": HOSTILE, "session": HOSTILE, "event": "call_refused", "verb": HOSTILE, "code": HOSTILE, "field": None}, {"n": 2, "t": "2026-11-21T10:00:00Z", "session": 3, "event": HOSTILE, "verb": "db.stop", "fields": {}, "outcome": HOSTILE, "exit_code": HOSTILE}, {"unreadable": True}]}
    broker.answers["db.stop"] = {"exit_code": 1, "output": HOSTILE + "\n", "errors": HOSTILE + "\x1b[1m\n"}


def test_hostile_text_is_escaped_everywhere_and_never_an_attribute(client, broker):
    """Bug class: cross-site scripting through anything the broker hands over (names, state files, logs, Docker's output, the audit log, a command's output), in a text position or in an attribute (a form's value, an option, a link)."""
    hostile_answers(broker)
    token = form_token(client)
    outcome_page = client.get(confirm(client, pending_path(choose(client, "db.stop", token)), token).headers["location"]).text
    page_of_run = client.get(f"/runs/{RUN_ID}").text
    view = re.search(r'hx-get="(/runs/[^"]+)" hx-trigger="load"', page_of_run).group(1)
    pages = {route: client.get(route).text for route in ("/sources", "/sources/demo", "/services", "/runs", "/system", "/system?tab=activity")}
    pages[f"/runs/{RUN_ID}"] = page_of_run
    pages["output"] = client.get(html.unescape(view), headers=HX).text
    pages["outcome"] = outcome_page
    allowed_values = {token, "", *actions.TABLE, *actions.VALID_PROFILES, *actions.SERVICES, *actions.DATABASES, "demo", "yes", RUN_ID, "live-0123456789ab", "dark", "light", "nord", "dracula", "gruvbox-dark", "solarized-light", "catppuccin-latte", "nord-light", "system", "opus", "sonnet", "haiku"}
    for route, page in pages.items():
        assert raw_hostile(page) == [], route
        assert ESCAPED_MARK in page or "&lt;script&gt;" in page, route
        for name, value in attributes(page):
            # A title holds the whole text of what is cut on the page; `raw_hostile` has checked its escapes.
            assert name == "title" or ("<" not in value and SCRIPT not in value), (route, name)
            if name == "value":
                assert value in allowed_values, (route, value)
            if name in ("href", "hx-get", "action"):
                assert value.startswith("/") and not value.startswith("//"), (route, value)
        assert [value for name, value in attributes(page) if name == "href" and value.startswith(("/sources/", "/runs/r", "/runs/l"))] == [value for name, value in attributes(page) if name == "href" and re.fullmatch(r"/sources/demo(\?fresh=1|\?tab=[a-z]+(&step=[a-z_]+)?(&run=[a-z_]+#run)?)?|/runs/(r[0-9]{8}T[0-9]{6}-[0-9a-f]{6}|live-[0-9a-f]{12})(#output-title)?", value)], route
    assert pages["/sources"].count(ESCAPED_MARK) >= 2
    assert pages["/sources/demo"].count("&lt;script&gt;") >= 15
    assert pages["/system"].count(ESCAPED_MARK) >= 4 and pages["/system?tab=activity"].count(ESCAPED_MARK) >= 5
    assert pages["output"].count(ESCAPED_MARK) == 1 and main_html(pages["outcome"]).count(ESCAPED_MARK) == 2
    assert 'href="/sources/demo"' in pages["/sources"] and 'href="/runs/live-0123456789ab"' in pages["/runs"]
    forms = re.findall(r'<input type="hidden" name="db" value="([^"]*)">', pages["/services"])
    assert forms == ["postgres", "postgres"]


@pytest.mark.parametrize("name", ["a/b", ".hidden", "-dash", "x" * 65, "caf\u00e9", "with space", SCRIPT, HOSTILE])
def test_a_source_name_that_is_not_plain_is_not_a_link_nor_a_page(client, broker, name):
    """Bug class: a link or a page built from any name (a path, a scheme or markup of the name's author's choosing), or a page asking the broker for a name it would refuse."""
    broker.answers["source.list"] = source_list({"name": name, "profiles": []})
    broker.answers["run.list"] = run_list(a_run(source=name))
    for route in ("/sources", "/runs"):
        page = client.get(route).text
        assert [value for key, value in attributes(page) if key == "href" and value.startswith("/sources/")] == []
    broker.requests.clear()
    assert client.get("/sources/" + name.replace("/", "%2F").replace(" ", "%20")).status_code == 404
    assert broker.requests == []


# ── i. nothing state-changing on any GET ────────────────────────────────────


def state_of(app, client):
    """Everything the web UI keeps for a client's session, and the number of sessions."""
    work = app.sessions.get(client.cookies.get("__Host-sdp_session")).work
    return (len(app.sessions), sorted(work._pending), work.outcome_ids(), [(key, view.offset, view.held, view.shown, view.mode) for key, view in work._views.items()], work.db_password_kept)


def test_no_get_or_head_asks_the_broker_for_anything_but_reads_and_no_head_changes_anything(client, broker, app):
    """Bug class: a GET or a HEAD (a reload, a prefetch, a link opened by another site through the browser) that runs or confirms an action; a HEAD (which a browser or a proxy may send on its own) that makes or advances an output view, takes a pending action, or makes anything else."""
    token = form_token(client)
    pending = pending_path(choose(client, "db.reset", token, db="postgres"))
    outcome = confirm(client, pending_path(choose(client, "db.stop", token)), token).headers["location"]
    view = html.unescape(re.search(r'hx-get="([^"]+)" hx-trigger="load"', main_html(client.get(f"/runs/{RUN_ID}").text)).group(1))
    live_view = html.unescape(re.search(r'hx-get="([^"]+)" hx-trigger="load"', main_html(client.get("/runs/live-0123456789ab").text)).group(1))
    broker.calls.clear()
    broker.requests.clear()
    routes = [view, live_view, "/", "/overview", "/sources", "/sources/demo?fresh=1", "/services", "/databases", "/databases/postgres", "/workers", "/runs", f"/runs/{RUN_ID}", f"/runs/{RUN_ID}?offset=5", "/runs/live-0123456789ab", "/system", "/system?tab=activity", "/system?tab=permissions", pending, outcome, "/login", "/healthz", "/static/app.css"]
    before = state_of(app, client)
    for route in routes:
        for headers in ({}, HX):
            assert client.head(route, headers=headers).status_code in (200, 303, 405), route
    assert state_of(app, client) == before
    assert {call[2] for call in broker.calls if call[0] == "call"} <= set(overview.READ_VERBS)
    for route in routes:
        for headers in ({}, HX):
            assert client.get(route, headers=headers).status_code in (200, 303), route
    read_verbs = {name for name, verb in verbs.VERBS.items() if verb.cls == "read"}
    assert broker.calls and {call[0] for call in broker.calls} <= {"call", "hello"}
    assert {call[2] for call in broker.calls if call[0] == "call"} <= read_verbs
    assert {"db.status", "db.verify", "source.list", "source.status", "source.progress", "run.list", "run.logs", "audit.list"} <= {call[2] for call in broker.calls if call[0] == "call"}
    assert client.get(pending).status_code == 200
    assert [client.head(route).status_code for route in (f"/runs/{RUN_ID}", view, pending, outcome, "/sources", "/system")] == [405] * 6


# ── j. each read fails on its own block ─────────────────────────────────────


def failing(verb, broker, when=None):
    """Make `verb` fail with `timeout` (only for the fields `when` accepts, when given)."""
    kept = broker.answers[verb]

    def answer(fields):
        if when is None or when(fields):
            raise broker_client.BrokerError("timeout", "x")
        return kept(fields) if callable(kept) else kept

    broker.answers[verb] = answer


TIMEOUT = words.CODE_SENTENCES["timeout"]


@pytest.mark.parametrize("verb, when, kept, gone", [
    ("source.status", None, ["newest RS_2024-01.parquet", "Finished files per stage"], ["Platform"]),
    ("source.progress", None, ["Platform", "No errors.", "Run parse"], ["newest RS_2024-01.parquet"]),
    ("source.error_logs", lambda fields: fields["profile"] == "postgres_ingest", ["Platform", "newest RS_2024-01.parquet", re.compile(r'<h3 class="mono">mongo_ingest</h3>\s*<div class="cli mt">[^<]*</div>\s*<p class="muted">No errors.</p>'), "Run parse"], []),
])
def test_each_read_of_the_source_page_fails_on_its_own(client, broker, verb, when, kept, gone):
    """Bug class: one failed read of a source (a damaged state file, a time-out) failing the whole page, or taking the forms with it when it is not the read they need."""
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=["parse", "postgres_ingest", "mongo_ingest"])
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=["parse", "postgres_ingest", "mongo_ingest"])
    failing(verb, broker, when)
    response = client.get("/sources/demo?step=parse")
    assert response.status_code == 200
    assert response.text.count(TIMEOUT) == 1
    for text in kept:
        assert (text.search(response.text) if isinstance(text, re.Pattern) else text in response.text), text
    for text in gone:
        assert text not in response.text, text
    if verb == "source.status":
        assert "profiles are not known" in response.text and "Remove the source…</button>" in response.text


@pytest.mark.parametrize("verb, kept", [("db.status", ["PostgreSQL", "MongoDB", "no drift", "not known"]), ("db.verify", ["PostgreSQL", "MongoDB", "running", "Reset: delete its data…", "not read"])])
def test_each_read_of_the_services_page_fails_on_its_own(client, broker, verb, kept):
    """Bug class: the checks lost because the status failed, or the status lost because the checks (which probe the containers) failed."""
    failing(verb, broker)
    response = client.get("/services")
    assert response.status_code == 200 and response.text.count(TIMEOUT) == 1
    for text in kept:
        assert text in response.text, text


@pytest.mark.parametrize("route", ["/sources", "/runs", f"/runs/{RUN_ID}"])
def test_a_page_of_one_read_says_why_and_keeps_its_frame(client, broker, route):
    """Bug class: a page whose only read failed answered with an error status or a blank page instead of the sentence; the run page losing its output view with the list."""
    failing("source.list" if route == "/sources" else "run.list", broker)
    response = client.get(route)
    assert response.status_code == 200 and TIMEOUT in response.text and 'aria-label="Management"' in response.text
    if route.startswith("/runs/"):
        assert 'class="output-view"' in response.text


# ── k. the scans over the new pages and partials ────────────────────────────


def test_no_new_page_or_partial_holds_inline_code(client, broker, monkeypatch):
    """Bug class: inline code in a page or a part of a page that only this version renders (a pending page, an outcome, an output piece, a refusal, a busy answer), which the policy blocks."""
    hostile_answers(broker)
    token = form_token(client)
    pending = pending_path(choose(client, "db.reset", token, db="postgres"))
    rendered = [client.get(pending).text, confirm(client, pending, token).text, confirm(client, pending, token, "made-up-wrong-pw").text, choose(client, "run.start", token, profile="x").text]
    outcome = confirm(client, pending, token, PASSWORD).headers["location"]
    rendered += [client.get(outcome).text, client.get(outcome, headers=HX).text]
    for route in ("/sources", "/sources/demo", "/services", "/runs", f"/runs/{RUN_ID}", "/system"):
        rendered.append(client.get(route).text)
    view = html.unescape(re.search(r'hx-get="([^"]+)" hx-trigger="load"', main_html(rendered[-2])).group(1))
    rendered.append(client.get(view, headers=HX).text)
    from social_data_pipeline.webui import calls

    view = html.unescape(re.search(r'hx-get="([^"]+)" hx-trigger="load"', main_html(client.get(f"/runs/{RUN_ID}").text)).group(1))

    async def full(self, function, wait_seconds=0):
        return calls.BUSY_GATE

    monkeypatch.setattr(calls.Gate, "run", full)
    busy = [client.get("/sources"), client.get(view, headers=HX)]
    assert busy[0].status_code == 503 and "busy: trying again" in busy[1].text
    rendered += [response.text for response in busy]
    for page in rendered:
        assert inline_code(page) == []


# ── what the pages show ─────────────────────────────────────────────────────


def test_the_source_page_shows_state_progress_and_error_logs(client, broker):
    """Bug class: a source page that leaves out a stage, a failed file or a mongoimport section, or that reads the error logs of profiles the source does not have."""
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=["parse", "mongo_ingest"], ingestion=[{"db_type": "mongo", "has_state_files": True, "entries": [{"label": "ingest_submissions", "count": 12, "latest": "RS_2024-02", "in_progress": None, "failed_count": 1, "last_updated": "2026-11-20T09:00:00Z"}]}])
    broker.answers["source.error_logs"] = lambda fields: error_logs(fields["profile"], files=[{"label": "submissions", "failed": [{"filename": "RS_2024-03", "error": "made-up import error", "timestamp": "2026-11-20"}]}], sections=[{"log_file": "mongoimport_1.log", "header": ["File: RS_2024-03"], "output": ["made-up mongoimport line"]}])
    page = client.get("/sources/demo").text
    for text in ('<td rowspan="1">MongoDB</td><td>ingest_submissions</td><td>12</td><td class="bad"><b>1</b></td><td class="nw">RS_2024-02</td>', '<b>3</b><span class="unfinished">1 unfinished file, left by a run that ended</span>', "RS_2024-01.parquet", "RS_2024-03", "made-up import error", "made-up mongoimport line", 'Errors <span class="n">1</span>', "1 failed load<"):
        assert text in page, text
    assert [request["fields"].get("profile") for request in broker.requests if request["verb"] == "source.error_logs"] == ["mongo_ingest"]


def test_the_source_page_opens_on_its_graph_and_shows_a_selected_steps_details(client, broker):
    """Bug class: the graph not the first tab (or the old `?tab=pipeline` link landing nowhere), a step of the source's settings not drawn or not a link, or the panel of a step naming another step's state, folder or command, or offering a second run of a step that runs."""
    profiles = ["parse", "lingua", "ml", "sr_ingest", "sr_ml"]
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=profiles, ml_classifiers=["toxic_roberta", "go_emotions"])
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=profiles, paths={"dumps": "./data/dumps/demo", "parsed": "./data/parsed/demo", "output": "./data/output/demo"})
    broker.answers["run.list"] = run_list(a_run(profile="ml", source="demo", flags={"classifier": "toxic_roberta"}))
    page = client.get("/sources/demo").text
    assert '<a class="tab on" href="/sources/demo?tab=graph" aria-current="page">Pipeline</a>' in page and 'class="gsvg"' in page
    for step in ("dumps", "parse", "lingua", "ml.toxic_roberta", "ml.go_emotions", "sr_ingest", "sr_ml"):
        assert f'href="/sources/demo?tab=graph&amp;step={step}"' in page, step
    page = client.get("/sources/demo?tab=pipeline&step=ml.toxic_roberta").text
    assert '<a class="gn run gpu sel" href="/sources/demo?tab=graph&amp;step=ml.toxic_roberta" aria-current="true">' in page and 'id="step-title">toxic_roberta</h2>' in page
    assert '<dt>Writes</dt><dd class="mono">./data/output/demo/toxic_roberta</dd>' in page and '<dt>Reads</dt><dd class="mono">./data/output/demo/lingua</dd>' in page
    assert f'href="/runs/{RUN_ID}">Follow the run</a>' in page and 'value="run.start"' not in page
    page = client.get("/sources/demo?step=ml.go_emotions").text
    assert "<span>python sdp.py run <b>ml</b> --source demo --classifier go_emotions</span>" in page and "Run go_emotions</button>" in page


def test_the_rail_reads_the_sizes_after_the_page_and_a_failed_read_stays_in_its_row(client, broker):
    """Bug class: the left column's sizes read while the page draws (a huge tree slows every Sources page), one source's failed size read taking the other rows' figures with it, an out-of-band id made of the raw name (a dot reads as a class), or the dot of failed loads lost."""
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": ["parse", "lingua"]}, {"name": "big.one", "profiles": ["parse"]})
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], ingestion=[{"db_type": "mongo", "has_state_files": True, "entries": [{"label": "ingest_x", "count": 1, "latest": "x", "in_progress": None, "failed_count": 1 if fields["name"] == "demo" else 0, "last_updated": "x"}]}])
    failing("source.size", broker, lambda fields: fields["name"] == "big.one")
    demo, big = overview.cell_key("demo"), overview.cell_key("big.one")
    page = client.get("/sources/demo").text
    assert '<span hx-get="/sources/_rail?stamp=1" hx-trigger="load" hx-swap="outerHTML" hidden></span>' in page
    assert f'<span class="sub" id="rs-{big}">\u2013</span>' in page
    broker.requests.clear()
    # The column waits for no disk: what it has not is read in the background, for the next opening.
    client.get("/sources/_rail", headers=HX)
    figures_read(client)
    part = client.get("/sources/_rail", headers=HX)
    assert part.status_code == 200 and "<span hx-get" not in part.text
    assert re.search(f'<span class="sub" id="rs-{demo}" hx-swap-oob="true" title="[^"]*">1.4 GB</span>', part.text)
    assert f'<span class="sub" id="rs-{big}" hx-swap-oob="true">\u2013</span>' in part.text
    assert f'<span class="dot bad" id="rd-{demo}" hx-swap-oob="true" title="failed loads"></span>' in part.text and f'<span class="dot" id="rd-{big}" hx-swap-oob="true"></span>' in part.text
    assert "big.one" not in part.text and [(request["verb"], request["fields"].get("name")) for request in broker.requests] == [("run.list", None), *((verb, "big.one") for _, verb in overview.SOURCE_READS), ("run.list", None)]


def marked(page):
    """The left column of a page (None without one), and the addresses it marks as the open page."""
    column = re.search(r'<nav class="side" aria-label="Management">(.*?)</nav>', page, re.S)
    return column and (column[1], re.findall(r'href="([^"]+)"[^>]* aria-current="page"', column[1]))


def test_every_management_page_has_the_left_column_with_its_row_marked(client):
    """Bug class: a page of the Management window without the column (no way out of it), with the old tab bar still above it, or with another page's row marked; the Queue window losing its tab bar with it."""
    token = form_token(client)
    pages = {"/overview": "/overview", "/sources": "/sources/demo", "/sources/demo": "/sources/demo", "/add-source": "/add-source"}
    pages.update({path: path for path in ("/services", "/runs", "/system")})
    pages.update({"/config": "/system", "/databases/postgres": "/services", "/workers": "/services", f"/runs/{RUN_ID}": "/runs", "/databases/setup?new=1": "/services", "/setup/mcp": "/services", "/indexes": "/services"})
    pages[pending_path(choose(client, "db.stop", token))] = "/services"
    pages[pending_path(choose(client, "worker.remove", token, name="gpu-01"))] = "/services"
    run = pending_path(choose(client, "run.start", token, profile="parse", source="demo"))
    pages[run] = "/sources/demo"
    for path, row in pages.items():
        page = client.get(path, follow_redirects=True).text
        assert marked(page) and marked(page)[1] == [row] and 'class="subbar"' not in page, path
    assert marked(client.get(confirm(client, run, token).headers["location"]).text)[1] == ["/sources/demo"]
    page = client.get("/queue").text
    assert marked(page) is None and '<nav class="subbar" aria-label="Queue">' in page


def test_the_left_column_is_drawn_from_what_is_kept(client, broker):
    """Bug class: the column asking the broker while a page draws (every page as slow as the slowest folder), or drawn without the size, the failed loads and the runs already known."""
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], ingestion=[{"db_type": "mongo", "has_state_files": True, "entries": [{"label": "ingest_x", "count": 1, "latest": "x", "in_progress": None, "failed_count": 1, "last_updated": "x"}]}])
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": ["parse"]}, {"name": "live", "profiles": ["parse"]})
    broker.answers["run.list"] = run_list(a_run(source="live"))
    client.get("/overview")
    figures_read(client)
    broker.calls.clear()
    column, _ = marked(client.get("/add-source").text)
    assert not {"source.list", "source.status", "source.size", "run.list"} & set(broker.verbs_called())
    for name, dot in (("demo", '<span class="dot bad" id="rd-{}" title="failed loads">'), ("live", '<span class="dot run" id="rd-{}" title="running">')):
        key = overview.cell_key(name)
        assert dot.format(key) in column and re.search(f'id="rs-{key}" title="[^"]*">1.4 GB</span>', column), name
    assert '<span id="side-runs" class="n" title="1 running">1</span>' in column


def test_the_column_part_brings_the_rows_and_the_runs_when_the_page_had_none(client, broker, make_app, make_client):
    """Bug class: a column that stays without its sources while no list of sources is kept, the open source's row not marked in it, or the number of runs missing."""
    broker.answers["run.list"] = run_list(a_run())
    column, _ = marked(client.get("/add-source").text)
    assert "/sources/demo" not in column and 'hx-get="/sources/_rail?rows=1"' in column and '<span id="side-runs"></span>' in column
    part = client.get("/sources/_rail?rows=1&open=demo", headers=HX).text
    assert '<a class="srow on" href="/sources/demo" aria-current="page"><span class="dot run"' in part and 'hx-get="/sources/_rail" hx-trigger="load"' in part
    assert '<span id="side-runs" class="n" title="1 running" hx-swap-oob="true">1</span>' in part
    broker.answers["source.list"] = broker_client.BrokerError("failed", "x")
    # An application that has read no list yet: the page of a source's action names the source to mark.
    client = make_client(make_app())
    log_in(client)
    pending = pending_path(choose(client, "run.start", form_token(client), profile="parse", source="demo"))
    assert 'hx-get="/sources/_rail?rows=1&amp;open=demo"' in client.get(pending).text
    part = client.get("/sources/_rail?rows=1", headers=HX).text
    assert "The sources could not be read." in part and "/sources/_rail" not in part


def run_form(page):
    """The profile the panel's run form starts (None without one), and its Classifier list's options (value, selected; None without a list)."""
    form = re.search(r'name="profile" value="(\w+)"(.*?)</form>', page, re.S)
    select = re.search(r'<select name="classifier">(.*?)</select>', form[2], re.S) if form else None
    return form and form[1], select and re.findall(r'<option value="([^"]*)"( selected)?>', select[1])


def test_the_run_form_is_the_steps_and_lists_the_sources_classifiers(client, broker, make_app, make_client):
    """Bug class: the panel's form running another profile than the step's or the one the address asks for, a classifier step not preselecting its classifier, the Classifier list offering classifiers the profile does not read (or missing lingua's own table for sr_ml), or a source whose settings could not be read with no way to run its profiles, or with a list drawn from those settings."""
    profiles = ["parse", "lingua", "ml", "sr_ingest", "sr_ml"]
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=profiles, ml_classifiers=["toxic_roberta", "go_emotions"], sr_prefer_lingua=False)
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=profiles)
    assert run_form(client.get("/sources/demo?step=lingua").text) == ("lingua", [("", " selected"), ("lingua", "")])
    assert run_form(client.get("/sources/demo?step=ml.go_emotions").text) == ("ml", [("", ""), ("toxic_roberta", ""), ("go_emotions", " selected")])
    assert run_form(client.get("/sources/demo?step=sr_ml").text) == ("sr_ml", [("", " selected"), ("toxic_roberta", ""), ("go_emotions", ""), ("lingua", "")])
    assert run_form(client.get("/sources/demo?run=sr_ingest").text) == ("sr_ingest", None)
    assert run_form(client.get("/sources/demo?step=dumps").text) == (None, None)
    failing("source.settings", broker)
    client = make_client(make_app())
    log_in(client)
    page = client.get("/sources/demo?run=ml").text
    assert run_form(page) == ("ml", None) and '<input type="text" name="classifier"' in page
    assert re.findall(r'href="/sources/demo\?tab=graph&run=(\w+)"', page) == profiles


@pytest.mark.parametrize("classifier, sent", [("", {}), ("go_emotions", {"classifier": "go_emotions"})])
def test_a_run_posted_from_the_classifier_list_sends_the_fields_it_always_did(client, broker, classifier, sent):
    """Bug class: "All classifiers" (an empty value) sent as an empty `--classifier`, or a classifier picked in the list not sent with `run.start`."""
    token = form_token(client)
    path = pending_path(choose(client, "run.start", token, profile="ml", source="demo", classifier=classifier, filter="", admin_password=""))
    assert confirm(client, path, token).status_code == 303
    assert [request["fields"] for request in broker.requests if request["verb"] == "run.start"] == [{"profile": "ml", "source": "demo", **sent}]


UNFINISHED_CASES = [
    pytest.param([], True, "1 unfinished file, left by a run that ended", "unfinished", id="no-run"),
    pytest.param([a_run(profile="parse", source="demo")], True, "1 being written", "muted", id="its-run"),
    pytest.param([a_run(kind="task", profile=None, task="source.download", label="download demo", source="demo")], True, "1 being written", "muted", id="a-task-of-the-source"),
    pytest.param([a_run(profile="lingua", source="demo"), a_run(profile="parse", source="other")], True, "1 unfinished file, left by a run that ended", "unfinished", id="other-profile-or-source"),
    pytest.param([a_run(profile="parse", source="demo", state="finished")], True, "1 unfinished file, left by a run that ended", "unfinished", id="its-run-ended"),
    pytest.param([a_run(kind="terminal", id="live-0123456789ab", profile="parse", source=None)], True, "1 unfinished file: whether a run still writes them cannot be told", "unfinished", id="terminal-run-of-unknown-source"),
    pytest.param([], False, "1 unfinished file: whether a run still writes them cannot be told", "unfinished", id="docker-out-of-reach"),
]


@pytest.mark.parametrize("runs, docker, words_, look", UNFINISHED_CASES)
def test_an_unfinished_file_is_being_written_only_while_a_run_of_the_source_is_alive(client, broker, runs, docker, words_, look):
    """Bug class: "1 being written" for a `.temp` file that a stopped or crashed run left behind, with nothing running (seen on the maintainer's deployment), so the operator never learns the run ended unfinished; or the reverse, a file a live run of the source writes shown as left over. A run started in a terminal whose source Docker does not hand over, or Docker out of reach, cannot be told apart: the page says so."""
    broker.answers["run.list"] = run_list(*runs, docker_available=docker)
    page = client.get("/sources/demo").text
    assert f'<b>3</b><span class="{look}">{words_}</span>' in page
    assert f'<span class="small {look}">{words_}</span>' in client.get("/sources/demo?step=parse").text
    assert ("being written" in page) is (words_ == "1 being written")


def test_an_error_log_too_large_to_send_names_the_terminal_command(client, broker):
    """Bug class: an error log the broker refused as too large shown as an unexplained failure, with no way to read it."""
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=["postgres_ingest"])
    broker.answers["source.error_logs"] = broker_client.BrokerError("too_large", "x")
    page = client.get("/sources/demo").text
    assert "<code>python sdp.py source error-logs demo --profile=postgres_ingest</code>" in page


def test_the_run_page_shows_the_facts_and_a_cancel_form_only_while_alive(client, broker):
    """Bug class: a cancel offered for a run that has ended (refused by the broker) or missing for one that is alive, or another run's facts shown."""
    broker.answers["run.list"] = run_list(a_run(state="running", flags={"filter": "RS_*"}), a_run(id="r20261121T101500-ffffff", state="finished", exit_code=0))
    page = client.get(f"/runs/{RUN_ID}").text
    assert 'name="action" value="run.cancel"' in page and f'name="run_id" value="{RUN_ID}"' in page and "filter=RS_*" in page
    assert [request["fields"] for request in broker.requests if request["verb"] == "run.list"][-1] == {"limit": 1000}
    page = client.get("/runs/r20261121T101500-ffffff").text
    assert "run.cancel" not in page and '<dd><span class="st ok"><i></i>finished</span></dd>' in page
    page = client.get("/runs/r20261121T101500-eeeeee").text
    assert "does not hold this run" in page and 'class="output-view"' in page


def test_the_runs_and_system_pages_list_what_the_broker_says(client, broker):
    """Bug class: runs of one kind left out (terminal runs, ended ones), the audit view in the wrong order, a refused call's verb or outcome left out, or the table of actions not the one the pages use."""
    broker.answers["run.list"] = run_list(a_run(), a_run(id="live-0123456789ab", kind="terminal", started_by=None), a_run(id="r20261121T091500-aaaaaa", state="cancelled", started="2026-11-21T09:15:00Z", ended="2026-11-21T09:20:00Z", exit_code=130))
    page = client.get("/runs").text
    assert page.index(RUN_ID) < page.index("live-0123456789ab") < page.index("r20261121T091500-aaaaaa") and "cancelled \u00b7 exit 130" in page and 'title="Ended 2026-11-21 09:20:00 UTC">5 min</td>' in page
    broker.answers["audit.list"] = {"data": [
        {"n": 1, "t": "2026-11-21T10:00:00Z", "session": 1, "event": "login"},
        {"n": 2, "t": "2026-11-21T10:01:00Z", "session": 1, "event": "call_refused", "verb": "db.reset", "code": "run_active", "field": None},
        {"n": 3, "t": "2026-11-21T10:02:00Z", "session": 1, "event": "call_ended", "verb": "db.stop", "fields": {}, "db_password_from": "none", "outcome": "exited", "exit_code": 0},
    ]}
    page = main_html(client.get("/system?tab=activity").text)
    assert page.index("Stop database services") < page.index("Reset a database") < page.index("Logged in")
    assert all(text in page for text in (">db.reset</td>", "refused \u00b7 run_active", ">db.stop</td>", "</i>done</span>", "session 1", 'title="2026-11-21 10:02:00 UTC"'))
    assert [request["fields"] for request in broker.requests if request["verb"] == "audit.list"][-1] == {"limit": 200}
    groups = main_html(client.get("/system?tab=permissions").text).split('<details class="more">')[1:]
    for cls, group in zip(("read", "write", "step_up"), groups, strict=True):
        assert re.findall(r'<tr><td class="mono">([^<]+)</td>', group) == [action.name for action in actions.TABLE.values() if action.cls == cls]


def test_a_task_shows_its_label_on_the_runs_page_its_page_and_the_overview(client, broker):
    """Bug class: a task (a CLI action started as a run, which has no profile) shown as "-" on "-" or with a `sdp run` command it does not stand for, or without the Cancel form while it is alive. A pipeline run keeps its profile, its source and its command."""
    task = a_run(kind="task", profile=None, task="source.download", label="download \u00b7 demo", flags={"data_type": "posts"})
    broker.answers["run.list"] = run_list(task, a_run(id="r20261121T091500-aaaaaa", profile="lingua"))

    runs_page = client.get("/runs").text
    run_page = client.get(f"/runs/{RUN_ID}").text
    overview = client.get("/overview").text

    assert '<b class="mono">download \u00b7 </b><a href="/sources/demo">demo</a>' in runs_page and '<b class="mono">lingua</b> on <a href="/sources/demo">demo</a>' in runs_page
    assert '<h1 id="facts-title">download \u00b7 demo</h1>' in run_page and "python sdp.py run" not in run_page
    assert '<dd class="mono">source.download</dd>' in run_page and 'name="action" value="run.cancel"' in run_page and "data_type=posts" in run_page
    assert '<b class="mono">download \u00b7 </b><a href="/sources/demo">demo</a>' in overview and '<b class="mono">lingua</b> on <a href="/sources/demo">demo</a>' in overview
    assert "python sdp.py run <b>lingua</b>" in client.get("/runs/r20261121T091500-aaaaaa").text


def test_the_navigation_links_every_management_page(client):
    """Bug class: a Management page that cannot be reached from the frame, or one still marked as coming later."""
    page = client.get("/overview").text
    for address in ("/overview", "/sources/demo", "/services", "/runs", "/system"):
        assert f'href="{address}"' in page
    assert "next update" not in page and "next update" not in client.get("/runs").text


def test_a_started_run_links_to_its_page(client, broker, app):
    """Bug class: the outcome of `run.start` not leading to the run, or linking an id the broker sent that has no run id's form."""
    token = form_token(client)
    response = confirm(client, pending_path(choose(client, "run.start", token, profile="parse", source="demo")), token)
    assert f'<a href="/runs/{RUN_ID}">' in client.get(response.headers["location"]).text
    broker.answers["run.start"] = {"run_id": "../../x"}
    response = confirm(client, pending_path(choose(client, "run.start", token, profile="lingua", source="demo")), token)
    page = response.text if response.status_code == 200 else client.get(response.headers["location"]).text
    assert "../../x" not in page and "did not have the expected shape" in page
