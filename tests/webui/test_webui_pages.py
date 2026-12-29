"""Tests for the pages of the web UI: the templates, what the Overview shows, and the bound on broker calls.

The contracts pinned here, each test naming the bug class it catches:

- f. No template and no rendered page holds an inline script, an inline style, a `style=` or an `on...=` attribute, and nothing is marked safe.
- g. Markup and quotes in a source name, a database name, a run's source, a profile and an error text are served escaped; a name that is not a plain name is not a link; a plain name's link is its URL-encoded form.
- h. Each of the three reads failing alone leaves the other two blocks; the notices for a database without authentication and for ports open beyond the machine; the pages of this version call nothing but read verbs.
- i. A slow broker call stalls neither the login page nor the health check, and the bound on workers is kept: a call beyond it is answered "busy" at once and reaches no broker.
"""

from __future__ import annotations

import html
import re
import threading
import time
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from markupsafe import escape
from webui_helpers import ORIGIN, a_job, a_run, a_worker, choose, confirm, db_status, figures_read, form_token, log_in, main_html, pages_verbs, pending_path, run_list, session_cookie, source_list, source_pending, source_progress, source_settings, source_size, source_status, with_cookie, workers_by_ping

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.control import verbs
from social_data_pipeline.webui import app as webapp
from social_data_pipeline.webui import kept, overview, queue, words

PACKAGE = Path(webapp.__file__).resolve().parent
HOSTILE = "<script>alert('x')</script>\"&"
INLINE_SCRIPT = re.compile(r"<script(?![^>]*\bsrc=)[^>]*>", re.IGNORECASE)
INLINE_STYLE = re.compile(r"<style\b", re.IGNORECASE)
STYLE_ATTRIBUTE = re.compile(r"<[^>]*\sstyle\s*=", re.IGNORECASE)
EVENT_ATTRIBUTE = re.compile(r"<[^>]*\son[a-z]+\s*=", re.IGNORECASE)


def inline_code(text):
    """What of the forbidden forms `text` holds."""
    return [pattern.pattern for pattern in (INLINE_SCRIPT, INLINE_STYLE, STYLE_ATTRIBUTE, EVENT_ATTRIBUTE) if pattern.search(text)]


@pytest.fixture
def app(make_app):
    return make_app()


@pytest.fixture
def client(app, make_client):
    made = make_client(app)
    assert log_in(made).status_code == 303
    return made


def blocks_of(page):
    """The text of each section of the Overview, by its title."""
    found = {}
    for title, body in re.findall(r'<h[23] id="[a-z]+-title"[^>]*>([^<]+)</h[23]>(.*?)</section>', page, re.DOTALL):
        found[title] = body
    return found


def flat(markup):
    """The text of some markup, its tags and runs of white space made one space."""
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", markup)).split())


# ── f. no inline code ───────────────────────────────────────────────────────


def test_no_template_holds_inline_code_or_marks_anything_safe():
    """Bug class: an inline script, style or event handler in a template, which the policy `default-src 'self'` blocks (a broken page) or which tempts a loosening of the policy; a value marked safe, which turns hostile text into markup."""
    templates = sorted((PACKAGE / "templates").glob("*.html"))
    assert len(templates) >= 6
    for path in templates:
        text = path.read_text()
        assert inline_code(text) == [], path.name
        assert "|safe" not in text.replace(" ", "") and "Markup" not in text and "autoescape false" not in text, path.name
    for path in PACKAGE.glob("*.py"):
        text = path.read_text()
        assert "Markup(" not in text and "autoescape=False" not in text and "|safe" not in text, path.name


def test_the_checks_find_what_they_look_for():
    """Bug class: patterns that never match, which would make the scans above pass whatever the templates hold."""
    for sample in ("<script>x</script>", "<style>a{}</style>", '<p style="x">', '<a href="/" onclick="x">', "<BODY ONLOAD=x>"):
        assert inline_code(sample), sample
    assert inline_code('<script src="/static/app.js" defer></script>') == []


def test_no_rendered_page_holds_inline_code(client, broker, make_app, make_client):
    """Bug class: inline code that only appears in a page as rendered (a block, a notice, an error output)."""
    broker.answers["db.status"] = db_status(auth={"enabled": False, "rw_users": []}, mcp=[{"db": "postgres", "port": 8000, "running": True}])
    broker.answers["run.list"] = run_list(a_run(), docker_available=False)
    pages = [client.get(route).text for route in ("/overview", "/sources", "/sources/demo", "/services", "/runs", "/system")]
    broker.answers["source.list"] = broker_client.BrokerError("failed", "x", details={"errors": HOSTILE})
    pages.append(client.get("/overview?fresh=1", follow_redirects=True).text)
    stranger = make_client(make_app())
    pages += [stranger.get("/login").text, stranger.get("/login?why=ended").text, log_in(stranger, "made-up-wrong-pw").text]
    for page in pages:
        assert page.startswith("<!doctype html>")
        assert inline_code(page) == []


# ── g. rendering ────────────────────────────────────────────────────────────


def test_hostile_text_is_served_escaped(client, broker):
    """Bug class: cross-site scripting through data: a source name, a database name, a run's source, a profile or a command's error output written into the page as markup."""
    broker.answers["db.status"] = db_status(configured=[HOSTILE], databases=[{"db": HOSTILE, "port": HOSTILE, "running": True}], auth={"enabled": True, "rw_users": []})
    broker.answers["source.list"] = source_list({"name": HOSTILE, "profiles": [HOSTILE]})
    broker.answers["run.list"] = broker_client.BrokerError("failed", "x", details={"errors": HOSTILE + "\x1b[31m"})
    page = client.get("/overview").text
    assert HOSTILE not in page and "<script>" not in page
    assert page.count(str(escape(HOSTILE))) >= 5

    broker.answers["run.list"] = run_list(a_run(source=HOSTILE, profile=HOSTILE, id=HOSTILE, state="running"))
    page = client.get("/overview?fresh=1", follow_redirects=True).text
    assert HOSTILE not in page and "<script>" not in page
    assert page.count(str(escape(HOSTILE))) >= 3


@pytest.mark.parametrize("name", ["a/b", "../etc", ".hidden", "with space", "q?x=1", "h#frag", "caf\u00e9", "-dash", "x" * 65, "a%2Fb", "javascript:alert(1)"])
def test_a_name_that_is_not_plain_is_not_a_link(client, broker, name):
    """Bug class: a link built from any name, which makes a path, a query, a fragment or a scheme of the name's author's choosing."""
    broker.answers["source.list"] = source_list({"name": name, "profiles": []})
    broker.answers["run.list"] = run_list(a_run(source=name))
    page = client.get("/overview").text
    hrefs = re.findall(r'href="([^"]*)"', page)
    assert [href for href in hrefs if href.startswith("/sources/")] == []
    assert str(escape(overview.text(name))) in page


def test_a_plain_name_is_a_link_of_its_url_encoded_form(client, broker):
    """Bug class: a plain name linked without encoding (the pattern is the only thing standing between a name and a path), or linked to the wrong page."""
    names = ["demo", "Reddit_2024.v2-x", "0"]
    broker.answers["source.list"] = source_list(*({"name": name, "profiles": []} for name in names))
    page = client.get("/overview").text
    # Each source's name links to its page.
    hrefs = list(dict.fromkeys(re.findall(r'href="(/sources/[^"?#]*)"', page)))
    assert hrefs == [f"/sources/{name}" for name in names]
    assert overview.link("/sources/", "Reddit_2024.v2-x") == "/sources/Reddit_2024.v2-x"
    assert [client.get(href).status_code for href in hrefs] == [200, 200, 200]
    assert client.get("/sources/.hidden").status_code == 404


# ── h. the Overview ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("failing", overview.READ_VERBS)
def test_each_read_failing_alone_leaves_the_other_blocks(client, broker, failing):
    """Bug class: one failed read (Docker down for `run.list`, a damaged source for `source.list`) failing the whole page."""
    broker.answers["run.list"] = run_list(a_run())
    broker.answers[failing] = broker_client.BrokerError("timeout", "x")
    response = client.get("/overview")
    assert response.status_code == 200
    blocks = blocks_of(response.text)
    # A failed read is one line of "Needs attention"; what the other reads say stays in its place.
    labels = {"db.status": "Databases", "source.list": "Sources", "run.list": "Runs", "db.restart_needed": "Restart check", "worker.list": "Workers"}
    assert response.text.count(words.CODE_SENTENCES["timeout"]) == 1
    assert f"<b>{labels[failing]}:</b> {words.CODE_SENTENCES['timeout']}" in blocks["Needs attention"]
    kept = {"db.status": ("Services", "PostgreSQL MongoDB stopped"), "source.list": ("Sources", "demo"), "run.list": ("Running", "parse on demo")}
    for verb, (title, text) in kept.items():
        assert (text in flat(blocks.get(title, ""))) == (verb != failing), verb


def test_an_answer_of_another_shape_fails_its_block_only(client, broker):
    """Bug class: an unexpected answer (a list for a dict, a huge number) raising and failing the page."""
    broker.answers["db.status"] = {"data": {"configured": ["postgres"], "databases": "not a list"}}
    broker.answers["source.list"] = {"data": {"sources": [{"name": "demo", "profiles": "parse"}]}}
    broker.answers["run.list"] = {"data": {"docker_available": True, "runs": [10 ** 5000]}}
    response = client.get("/overview")
    assert response.status_code == 200
    assert response.text.count(str(escape(overview.SHAPE_SENTENCE))) == 3


def test_a_database_without_authentication_gets_a_standing_notice(client, broker):
    """Bug class: a database that anyone on the network can read and change shown like any other."""
    broker.answers["db.status"] = db_status(auth={"enabled": False, "rw_users": []})
    page = client.get("/overview").text
    assert "<b>No authentication:</b> the database postgres runs without it" in page and "<b>No authentication:</b> the database mongo runs without it" in page
    broker.answers["db.status"] = db_status()
    page = client.get("/overview?fresh=1", follow_redirects=True).text
    assert "No authentication" not in page
    broker.answers["db.status"] = db_status(auth={"enabled": True, "rw_users": [{"db": "postgres", "user": "postgres"}]})
    page = client.get("/overview?fresh=1", follow_redirects=True).text
    assert "the database mongo runs without it" in page and "the database postgres runs" not in page


def test_ports_open_beyond_the_machine_get_one_notice(client, broker):
    """Bug class: services reachable from every network the machine is on, shown without a word; or one notice per service that buries the rest of the page."""
    broker.answers["db.status"] = db_status(
        configured=["postgres", "starrocks"],
        databases=[{"db": "postgres", "port": "5432", "running": True}, {"db": "starrocks", "port": "9030", "fe_http_port": "8030", "running": True}],
        mcp=[{"db": "postgres", "port": 8000, "running": True}, {"db": "mongo", "port": 3000, "running": False}],
        jobs={"port": 8050, "running": True},
        auth={"enabled": True, "rw_users": [{"db": "postgres"}, {"db": "starrocks"}]},
    )
    page = client.get("/overview").text
    notices = re.findall(r"<b>Open ports:</b> 6 ports are published on every address of this machine\..*?</p>", page, re.DOTALL)
    assert len(notices) == 1
    assert "postgres (5432), starrocks (9030, 8030, 8040), postgres-mcp (8000), jobs (8050)." in " ".join(notices[0].split())
    broker.answers["db.status"] = db_status(databases=[{"db": "postgres", "port": "5432", "running": False}], configured=["postgres"])
    assert "Open ports" not in client.get("/overview?fresh=1", follow_redirects=True).text


def test_the_pages_call_nothing_but_read_verbs(client, broker, make_app, make_client):
    """Bug class: a page or a GET calling a verb that changes something (the full sweep of every GET route is `test_webui_management.py`, property i)."""
    for route in ("/", "/overview", "/sources", "/sources/demo", "/services", "/runs", "/system", "/login", "/healthz"):
        client.get(route)
        client.head(route)
    client.post("/logout", data={"form_token": form_token(client)}, headers={"origin": ORIGIN})
    called = broker.verbs_called()
    assert called and set(called) <= {name for name, verb in verbs.VERBS.items() if verb.cls == "read"}
    assert set(overview.READ_VERBS) <= set(called)
    assert all(call[3] == overview.READ_FIELDS.get(call[2], {}) for call in broker.calls if call[0] == "call" and call[2] in overview.READ_VERBS)


# ── i. a slow broker ────────────────────────────────────────────────────────


def test_a_slow_broker_stalls_neither_the_login_page_nor_the_health_check(make_app, make_client, broker):
    """Bug class: broker calls run on the event loop, or in a pool shared with everything else, so one slow call (a read takes up to 60 seconds) freezes the login page and the health check; and no bound on workers, so slow calls pile up threads."""
    from starlette.testclient import TestClient

    app = make_app(page_workers=1)
    cookie = session_cookie(log_in(make_client(app)))
    broker.calls.clear()
    broker.entered = 0
    broker.gate = threading.Event()
    results = []
    with TestClient(app, base_url="https://localhost:8443", client=("172.30.0.1", 50000), follow_redirects=False) as shared:
        slow = threading.Thread(target=lambda: results.append(shared.get("/overview", headers=with_cookie(cookie)).status_code))
        slow.start()
        deadline = time.monotonic() + 10
        while broker.entered < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert broker.entered == 1
        started = time.monotonic()
        assert shared.get("/login").status_code == 200
        assert shared.get("/login", headers=with_cookie(cookie)).status_code == 303
        assert shared.get("/healthz").text == "ok"
        busy = shared.get("/overview", headers=with_cookie(cookie))
        elapsed = time.monotonic() - started
        assert busy.status_code == 503 and webapp.BUSY in busy.text
        assert elapsed < 2
        assert broker.entered == 1
        broker.gate.set()
        slow.join(10)
    assert results == [200]
    assert pages_verbs(broker) == ["audit.list", *overview.READ_VERBS]


# ── j. the Overview's live figures (GET /overview/live) ─────────────────────

HX = {"hx-request": "true"}


def test_the_live_figures_need_a_session_the_broker_still_knows(client, app, broker, door, make_client, clock):
    """Bug class: the queue's number or a source's files shown to a browser without a session, or to one the broker has ended (the login page swapped into the Overview instead of a redirect); the Overview itself waiting for the scheduler."""
    door.add("pending", a_job())
    page = client.get("/overview").text
    assert 'hx-get="/overview/live" hx-trigger="load" hx-swap="outerHTML"' in page and door.requests == []
    stranger = make_client(app)
    assert stranger.get("/overview/live").status_code == 303 and stranger.get("/overview/live", headers=HX).headers["hx-redirect"] == "/login"
    broker.answers["audit.list"] = broker_client.BrokerError("session_ended", "x")
    clock.now += queue.SESSION_CHECK_SECONDS + 1
    ended = client.get("/overview/live", headers=HX)
    assert ended.status_code == 204 and ended.headers["hx-redirect"] == "/login?why=ended" and door.requests == []
    assert client.get("/overview", headers=HX).status_code in (204, 303)
    assert client.head("/overview/live").status_code == 405


def live_row(part, key):
    """The cells of one source that a live part sends out of band: ({step: what its title says of it} of the steps it has, the text of its other cells joined with " | ": origin, size, last run, problems)."""
    cells = {cell: re.search(rf'<div id="{cell}-{key}" hx-swap-oob="true"[^>]*>(.*?)(?=<div id="|$)', part, re.S)[1] for cell in ("ro", "rk", "rp", "rn", "rx")}
    steps = dict(html.unescape(title).split(": ", 1) for title in re.findall(r'<a class="step [^>]*?title="([^"]*)"', cells["rp"]))
    return steps, " | ".join(flat(cells[cell]) for cell in ("ro", "rk", "rn", "rx"))


def test_the_live_figures_fill_the_queue_line_and_each_sources_graph_from_table_calls_only(client, broker, door):
    """Bug class: a step that claims a state or a figure the reads do not give (a running profile not shown running, a load without its failures, a figure where nothing was counted), a graph that differs from the source page's, a wrong number of waiting queries, one source's failed read taking the other sources' graphs or the queue's line with it, a source's size on disk missing from its row, a call outside the table or without its time limit, or a page that waits for the figures of the sources instead of having them read in the background."""
    profiles = ["parse", "lingua", "ml", "sr_ingest", "mongo_ingest"]
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": profiles}, {"name": "b.2", "profiles": ["parse", "sr_ingest"]}, {"name": "third", "profiles": ["parse"]})
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=profiles, ml_classifiers=["toxic_roberta", "go_emotions"]) if fields["name"] == "demo" else source_settings(fields["name"], profiles=["parse", "sr_ingest"])
    broker.answers["run.list"] = run_list(a_run(profile="lingua", source="demo"))
    left = {"parse": (0, 7), "lingua": (3, 4), "ml.toxic_roberta": (0, 7), "ml.go_emotions": (6, 1), "sr_ingest": (2, 7), "mongo_ingest": "the step's state file cannot be read"}
    broker.answers["source.pending"] = lambda fields: broker_client.BrokerError("timeout", "x") if fields["name"] == "b.2" else source_pending(fields["name"], steps=left)
    stage = {"not_readable": None, "path": "x", "data_types": [{"data_type": "submissions", "exists": True, "not_readable": None, "finished": 3, "being_written": 1, "newest": None}, {"data_type": "comments", "exists": True, "not_readable": None, "finished": 4, "being_written": 0, "newest": None}]}
    stages = [{**stage, "stage": "parse", "kind": "parse"}, {**stage, "stage": "lingua", "kind": "lingua"}, {**stage, "stage": "toxic_roberta", "kind": "classifier"}, {**stage, "stage": "go_emotions", "kind": "classifier", "data_types": [{**stage["data_types"][0], "finished": 1}]}]
    broker.answers["source.progress"] = lambda fields: broker_client.BrokerError("timeout", "x") if fields["name"] == "b.2" else source_progress(fields["name"], stages=stages)
    loads = [{"db_type": "sr_ingest", "has_state_files": True, "entries": [{"label": "comments", "count": 5, "latest": "RC_2024-02", "in_progress": None, "failed_count": 2, "last_updated": None}, {"label": "submissions", "count": 2, "latest": "RS_2024-02", "in_progress": None, "failed_count": 0, "last_updated": None}]}]
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=profiles, ingestion=loads if fields["name"] == "demo" else [{**loads[0], "entries": [{**loads[0]["entries"][1], "count": 8}]}])
    broker.answers["source.size"] = lambda fields: broker_client.BrokerError("failed", "x") if fields["name"] == "b.2" else source_size(fields["name"], total_bytes=1_449_950_000, complete=False)
    broker.gate, broker.gate_verbs = threading.Event(), {"source.settings"}
    page = client.get("/overview").text
    demo, other, third = overview.cell_key("demo"), overview.cell_key("b.2"), overview.cell_key("third")
    # Before the live part: the steps the source has, none of them claimed.
    assert all(f'id="{cell}-{key}"' in page for cell in ("ro", "rk", "rp", "rn", "rx") for key in (demo, other, third))
    assert 'title="sr_ingest: not read"' in page and "up to date" not in main_html(page)
    # The page asks how far the background reader is, and its last answer asks no more.
    follows = 'hx-get="/overview/figures" hx-trigger="load delay:3s" hx-swap="outerHTML"'
    assert follows in page and "reading 0 of 3 sources" in page and "Refresh from disk" not in page
    under_way = client.get("/overview/figures", headers=HX).text
    assert follows in under_way and live_row(under_way, demo)[0]["parse"] == "not read"
    broker.gate.set()
    figures_read(client)
    last = client.get("/overview/figures", headers=HX).text
    assert "hx-get" not in last and "Refresh failed · </span>read <span" in last and live_row(last, demo)[0]["parse"] == "up to date · 7 of 7 files" and f'id="rs-{demo}" hx-swap-oob="true"' in last

    door.add("pending", a_job())
    door.add("pending", a_job("pg_0123abce"))
    per_source = ["source.settings", "source.pending", "source.progress", "source.status", "source.size"]
    asked = [(call[2], call[3]) for call in broker.calls if call[0] == "call"]
    assert [read for read in asked if read[0] in per_source] == [(verb, {"name": name}) for name in ("demo", "b.2", "third") for verb in per_source]
    assert {timeout for kind, verb, timeout in broker.timeouts if verb in per_source} == {webapp.BROKER_SECONDS}
    broker.calls.clear()
    broker.timeouts.clear()
    part = client.get("/overview/live", headers=HX)
    assert part.status_code == 200 and not part.text.startswith("<!doctype")
    assert "<b>Queue:</b> 2 queries wait for approval" in part.text and 'href="/queue"' in part.text
    steps, text = live_row(part.text, demo)
    assert steps == {
        "parse": "up to date · 7 of 7 files", "lingua": "running · 4 of 7 files · 1 being written", "toxic_roberta": "after lingua · 7 of 7 files", "go_emotions": "6 to run · 1 of 7 files",
        "sr_ingest": "2 failed · 7 of 9 files", "mongo_ingest": "not readable · 0 files; the step's state file cannot be read",
    }
    assert text.startswith("Custom · submissions | ≥ 1.4 GB 1 dump file | running started ") and text.endswith(" | 2 failed loads mongo_ingest: not readable · 3 unfinished files, left by a run that ended")
    assert f'title="{overview.SIZE_AT_LEAST}">≥ 1.4 GB</div>' in part.text and '<span id="ov-total" hx-swap-oob="true"> · <span title="at least: a folder of the source could not be read whole">≥ 2.9 GB</span> on disk</span>' in part.text
    assert 'href="/sources/demo?tab=files">2 failed loads</a>' in part.text
    steps, text = live_row(part.text, other)
    # Its files to run were not read, so none of its steps claims anything.
    assert steps == {"parse": "not read", "sr_ingest": "not read"}
    assert text == f"Custom · submissions | – | – | Files to run not read: {words.CODE_SENTENCES['timeout']} Finished files not read: {words.CODE_SENTENCES['timeout']} · Size not read: {words.sentence(broker_client.BrokerError('failed', 'x'))}"
    assert live_row(part.text, third)[0]["parse"] == "up to date · 7 of 7 files"
    asked = [(call[2], call[3]) for call in broker.calls if call[0] == "call"]
    # The workers are pinged in a thread of their own, alongside the rest, with a time limit above the ping's 10 s.
    assert asked.count(("worker.list", {"ping": True})) == 1 and {timeout for kind, verb, timeout in broker.timeouts if verb == "worker.list"} == {overview.LIVE_WORKERS_SECONDS}
    asked.remove(("worker.list", {"ping": True}))
    # The page asked, a moment ago, whether the session lives.
    assert asked == [("run.list", {})]
    assert {timeout for kind, verb, timeout in broker.timeouts if verb != "worker.list"} == {overview.LIVE_SECONDS}
    assert door.ops() == ["counts"] and door.timeouts == [("counts", overview.LIVE_SECONDS)]

    door.jobs.clear()
    assert "Nothing needs attention." in client.get("/overview/live?quiet=1", headers=HX).text
    assert "Queue:" not in client.get("/overview/live", headers=HX).text
    door.answers["counts"] = broker_client.BrokerUnreachable("no_reply")
    part = client.get("/overview/live", headers=HX).text
    assert "<b>Queue:</b> The scheduler did not answer." in part and f'id="rp-{demo}" hx-swap-oob="true"' in part

    broker.answers["run.list"] = broker_client.BrokerError("timeout", "x")
    part = client.get("/overview/live", headers=HX).text
    assert "<b>Runs:</b> they could not be read, so no step says running" in part
    steps, text = live_row(part, demo)
    # Runs not read: no step running, no last run claimed, and the page keeps the running block it has.
    assert steps["lingua"].startswith("3 to run") and " | – | " in text and "ov-running" not in part


def test_a_source_whose_settings_cannot_be_read_says_so_in_its_row_only(client, broker):
    """Bug class: a graph drawn without the source's settings (guessed steps), its progress and loads asked for nothing, or one source's failed read taking another source's graph or the page with it."""
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": ["parse"]}, {"name": "gone", "profiles": ["parse"]}, {"name": "odd", "profiles": ["parse"]})
    broker.answers["source.settings"] = lambda fields: {"demo": source_settings("demo", profiles=["parse"]), "gone": broker_client.BrokerError("timeout", "x"), "odd": {"data": {**source_settings("odd")["data"], "not_readable": "bad yaml"}}}[fields["name"]]
    client.get("/overview")
    figures_read(client)
    part = client.get("/overview/live", headers=HX).text
    assert live_row(part, overview.cell_key("demo"))[0] == {"parse": "up to date · 3 of 3 files"}
    assert live_row(part, overview.cell_key("gone")) == ({"parse": "not read"}, f"– | 1.4 GB 1 dump file | – | Settings not read: {words.CODE_SENTENCES['timeout']}")
    assert live_row(part, overview.cell_key("odd")) == ({"parse": "not read"}, "– | 1.4 GB 1 dump file | – | The graph cannot be drawn: its platform.yaml cannot be read. Look at it in a terminal with python sdp.py source settings odd.")
    asked = [(call[2], call[3]["name"]) for call in broker.calls if call[0] == "call" and call[2].startswith("source.") and call[2] != "source.list"]
    assert [verb for verb, name in asked if name != "demo"] == ["source.settings", "source.size"] * 2


# ── k. what the Management window keeps ─────────────────────────────────────


def test_a_second_opening_asks_for_the_runs_and_no_kept_figure(client, broker):
    """Bug class: a page of the Management window that starts the host's slow reads again on every view."""
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=("parse", "mongo_ingest"))
    broker.answers["worker.list"] = workers_by_ping(a_worker())
    openings = (("/overview", "/overview/live"), ("/sources/demo?tab=files", "/sources/_rail"), ("/services", "/workers/state"))
    for paths in openings:
        for path in paths:
            assert client.get(path).status_code == 200
        figures_read(client)
    for paths, asked in zip(openings, (["run.list"] * 2, ["run.list"] * 2, [])):
        broker.calls.clear()
        pages = [client.get(path) for path in paths]
        assert [page.status_code for page in pages] == [200] * len(paths) and [verb for verb in broker.verbs_called() if verb != "audit.list"] == asked
        assert ('read <span title="' if paths[0] == "/overview" else 'figures from <span title="') in pages[0].text
    # Refresh keeps the page's own address, and reads the page's figures again.
    assert 'href="/sources/demo?tab=files&amp;fresh=1"' in client.get("/sources/demo?tab=files").text
    broker.calls.clear()
    client.get("/sources/demo?tab=files&fresh=1")
    assert {"source.status", "source.progress", "source.settings", "source.size", "source.error_logs"} <= set(broker.verbs_called())


def test_a_run_that_ended_reads_its_source_again_and_no_other(client, broker):
    """Bug class: the figures of a source as they were before its run, shown after it, or every source read again because one run ended."""
    broker.answers["source.list"] = source_list({"name": "one", "profiles": ["parse"]}, {"name": "two", "profiles": ["parse"]})
    broker.answers["run.list"] = run_list(a_run(id="live-0123456789ab", kind="terminal", source="one"))
    client.get("/overview")
    figures_read(client)
    client.get("/overview/live")
    # A run started in a terminal leaves the list when it ends, without an end time.
    broker.answers["run.list"] = run_list()
    broker.calls.clear()
    client.get("/overview")
    client.get("/overview/live")
    figures_read(client)
    asked = [(call[2], call[3]["name"]) for call in broker.calls if call[0] == "call" and "name" in call[3]]
    assert asked == [("source.pending", "one"), ("source.progress", "one"), ("source.status", "one"), ("source.size", "one")]


def test_a_confirmed_action_reads_the_kept_figures_again(client, broker):
    """Bug class: a page that shows a database as stopped after the web UI started it."""
    client.get("/overview")
    token = form_token(client)
    broker.answers["db.status"] = db_status(databases=[{"db": "postgres", "port": "5432", "running": False}], configured=["postgres"])
    assert confirm(client, pending_path(choose(client, "db.stop", token, service="postgres")), token).status_code == 303
    broker.calls.clear()
    assert "PostgreSQL stopped" in flat(client.get("/overview").text)
    assert sorted(broker.verbs_called()) == sorted(overview.READ_VERBS)


def test_a_fresh_read_asks_every_verb_and_replaces_the_kept_answers(client, broker):
    """Bug class: `?fresh=1` drawn from the kept read (the page never refreshes), not keeping what it read (the next opening shows the first read for ever), or left in the address, so that a reload reads the disks again."""
    assert "PostgreSQL MongoDB stopped" in flat(client.get("/overview").text)
    figures_read(client)
    broker.answers["db.status"] = db_status(databases=[{"db": "postgres", "port": "5432", "running": False}], configured=["postgres"])
    broker.calls.clear()
    fresh = client.get("/overview?fresh=1")
    assert (fresh.status_code, fresh.headers["location"]) == (303, "/overview")
    assert "PostgreSQL stopped" in flat(client.get("/overview").text)
    figures_read(client)
    assert sorted(broker.verbs_called()) == sorted([*overview.READ_VERBS, *kept.SOURCE_FIGURES])
    broker.calls.clear()
    again = client.get("/overview")
    assert broker.verbs_called() == ["run.list"] and "PostgreSQL stopped" in flat(again.text) and "MongoDB" not in flat(again.text)


def refuse_kept_reads(broker):
    """Every read the Management window keeps is answered "busy"."""
    broker.answers.update({verb: broker_client.BrokerError("busy", "x") for verb in kept.KEPT_VERBS})


def kept_reads(broker):
    return [verb for verb in broker.verbs_called() if verb in kept.KEPT_VERBS]


def test_a_second_login_draws_what_the_first_one_read(app, client, make_client, broker):
    """Bug class: figures kept per login, so that every login starts the host's slow reads again and shows nothing while the host is busy."""
    figures = (("/overview", "PostgreSQL MongoDB stopped"), ("/sources/demo", "1.4 GB"), ("/services", "27017"))
    for path, _ in figures:
        client.get(path)
        figures_read(client)
    refuse_kept_reads(broker)
    second = make_client(app)
    log_in(second)
    broker.calls.clear()
    for path, figure in figures:
        page = flat(main_html(second.get(path).text))
        assert figure in page and "Refresh failed" not in page and page == flat(main_html(client.get(path).text)), path
    assert kept_reads(broker) == []


def test_a_refresh_that_fails_keeps_the_figures_and_says_so(client, broker):
    """Bug class: a Refresh while the host is busy that takes the figures away, says nothing of its failure, or is tried again by every view after it."""
    failed_part = '<span id="stamp-failed" hx-swap-oob="true">Refresh failed · </span>'
    # Each page with a figure of it, and the parts it asks once it has loaded that read figures it did not.
    openings = (("/services", "27017", ("/workers/state", "/sources/_rail?stamp=1")), ("/sources/demo", "1.4 GB", ()))
    for path, _, parts in openings:
        assert all("Refresh failed" not in client.get(address).text for address in (path, *parts)), path
        figures_read(client)
    refuse_kept_reads(broker)
    assert client.get("/overview?fresh=1").status_code == 303
    figures_read(client)
    # What the background reader could not read is said by every view until it has read again.
    for _ in range(2):
        page = flat(client.get("/overview").text)
        assert "PostgreSQL MongoDB stopped" in page and "1.4 GB on disk" in page and "Refresh failed · read just now Refresh from disk" in page
    for path, figure, parts in openings:
        page = flat(client.get(path + "?fresh=1").text)
        assert figure in page and "Refresh failed · figures from just now Refresh" in page, path
        assert all(failed_part in client.get(address).text for address in parts), path
        figures_read(client)
        broker.calls.clear()
        again = [flat(client.get(address).text) for address in (path, *parts)]
        assert figure in again[0] and not any("Refresh failed" in text for text in again) and kept_reads(broker) == [], path


def test_a_started_run_leaves_the_kept_figures(client, broker):
    """Bug class: every figure of the deployment read again because a run was started, which changes none of them yet."""
    paths = ("/overview", "/overview/live", "/sources/demo", "/services")
    for path in paths:
        client.get(path)
    token = form_token(client)
    assert confirm(client, pending_path(choose(client, "run.start", token, profile="parse", source="demo")), token).status_code == 303
    broker.calls.clear()
    assert [client.get(path).status_code for path in paths] == [200] * len(paths)
    assert kept_reads(broker) == []


def test_an_ended_session_goes_to_the_login_and_sees_no_kept_figure(client, app, broker):
    """Bug class: the kept figures, which outlive a session, drawn to the next request with the old cookie."""
    client.get("/overview")
    session_id = client.cookies.get("__Host-sdp_session")
    assert app.sessions.get(session_id) is not None
    broker.answers["run.list"] = broker_client.BrokerError("session_ended", "x")
    ended = client.get("/overview")
    assert ended.status_code == 303 and ended.headers["location"] == "/login?why=ended"
    assert app.sessions.get(session_id) is None and len(app.sessions) == 0
    assert client.get("/overview").status_code == 303


def test_every_management_page_asks_whether_the_session_lives_before_it_draws_kept_figures(app, make_client, broker, clock):
    """Bug class: a page whose figures are all kept, drawn without asking the broker anything, so that a login the broker has ended (a password change) still sees them."""
    paths = ("/services", "/system?tab=permissions", "/overview", "/add-source")
    clients = [make_client(app) for _ in paths]
    for one in clients:
        log_in(one)
        assert "PostgreSQL" in one.get("/services").text and ">demo</b>" in one.get("/overview").text
    broker.calls.clear()
    assert "PostgreSQL" in clients[0].get("/services").text and broker.verbs_called() == []
    # The broker ends every session: each page is the first one its login asks for after that.
    clock.now += queue.SESSION_CHECK_SECONDS + 1
    broker.answers = {verb: broker_client.BrokerError("session_ended", "x") for verb in broker.answers}
    for one, path in zip(clients, paths):
        ended = one.get(path)
        assert (ended.status_code, ended.headers.get("location")) == (303, "/login?why=ended"), path
        assert "demo" not in ended.text and "PostgreSQL" not in ended.text


SIZES = [(0, "0 B"), (999, "999 B"), (1000, "1.0 kB"), (999_949, "999.9 kB"), (999_950, "1.0 MB"), (12_345_678, "12.3 MB"), (1_449_999_999, "1.4 GB"), (1_450_000_000, "1.5 GB"), (2 * 10 ** 12, "2.0 TB"), (999_950 * 10 ** 12, "1000.0 PB"), (10 ** 27 - 1, "1000000000000.0 PB"), (10 ** 27, "more than 1000000000000 PB"), (10 ** 5000, "more than 1000000000000 PB")]


@pytest.mark.parametrize("size, shown", SIZES, ids=[f"{index}-{shown}" for index, (_, shown) in enumerate(SIZES)])
def test_a_size_is_written_as_the_cli_writes_it_and_never_raises(size, shown):
    """Bug class: the web UI's size of a source differing from `sdp source size` (another unit, base or rounding: 999,950 bytes is 1.0 MB, rounded half up, not 999.9 kB or 1000.0 kB), or a huge whole number raising while it is written (`str` of more than 4300 digits raises)."""
    import sdp

    assert overview.bytes_text(size) == shown
    if size < overview.SIZE_SHOWN_MAX:
        assert sdp._format_size(size) == shown


def test_a_size_not_read_whole_is_at_least_and_says_why():
    """Bug class: a lower bound shown as the size (a folder that could not be read counted as empty), or a source with no readable configuration shown as 0 B."""
    assert overview.size_figure(source_size(total_bytes=1_400_000_000, complete=False)) == {"text": "≥ 1.4 GB", "title": "at least: a folder of the source could not be read whole", "bytes": 1_400_000_000}
    assert overview.size_figure(source_size(total_bytes=1_400_000_000))["text"] == "1.4 GB"
    assert overview.size_figure(source_size(found=False)) is None


MALFORMED_SIZES = [
    ("a boolean total", {"total_bytes": True}),
    ("a negative total", {"total_bytes": -1}),
    ("a float total", {"total_bytes": 1.5}),
    ("a text total", {"total_bytes": "12"}),
    ("no total", {"total_bytes": None}),
    ("complete not a boolean", {"complete": 1}),
    ("found not a boolean", {"found": "yes"}),
]


@pytest.mark.parametrize("name, fields", MALFORMED_SIZES, ids=[m[0] for m in MALFORMED_SIZES])
def test_a_malformed_size_answer_is_a_shape_failure_of_its_row_only(client, broker, name, fields):
    """Bug class: a broker answer of another shape drawn as a size (True as "1 B", a negative), or its exception escaping and failing the whole live part."""
    answer = source_size()
    entry = answer["data"]["sources"][0]
    entry.update(fields)
    for key, value in fields.items():
        if value is None:
            del entry[key]
    with pytest.raises(overview.ShapeError):
        overview.size_figure(answer)
    broker.answers["source.size"] = answer
    client.get("/overview")
    figures_read(client)
    part = client.get("/overview/live", headers=HX)
    steps, text = live_row(part.text, overview.cell_key("demo"))
    assert part.status_code == 200 and "ov-total" not in part.text and steps["parse"] == "up to date · 3 of 3 files"
    assert text.startswith("Custom · submissions | –") and text.endswith(f"Size not read: {overview.SHAPE_SENTENCE}")
