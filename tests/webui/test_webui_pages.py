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
from webui_helpers import ORIGIN, a_job, a_run, db_status, form_token, log_in, main_html, run_list, session_cookie, source_list, source_progress, source_settings, source_size, source_status, with_cookie

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.control import verbs
from social_data_pipeline.webui import app as webapp
from social_data_pipeline.webui import overview, words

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
    pages = [client.get(route).text for route in ("/overview", "/sources", "/sources/demo", "/databases", "/databases/postgres", "/runs", "/system")]
    broker.answers["source.list"] = broker_client.BrokerError("failed", "x", details={"errors": HOSTILE})
    pages.append(client.get("/overview?fresh=1").text)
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
    page = client.get("/overview?fresh=1").text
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
    kept = {"db.status": ("Services", "PostgreSQL running MongoDB stopped"), "source.list": ("Sources", "demo Reading its settings and figures…"), "run.list": ("Running now", "r20261121T101500-0a1b2c")}
    for verb, (title, text) in kept.items():
        assert (text in flat(blocks[title])) == (verb != failing), verb


def test_an_answer_of_another_shape_fails_its_block_only(client, broker):
    """Bug class: an unexpected answer (a list for a dict, a huge number) raising and failing the page."""
    broker.answers["db.status"] = {"data": {"configured": ["postgres"], "databases": "not a list"}}
    broker.answers["source.list"] = {"data": {"sources": [{"name": "demo", "profiles": "parse"}]}}
    broker.answers["run.list"] = run_list(a_run(id=10 ** 5000))
    response = client.get("/overview")
    assert response.status_code == 200
    assert response.text.count(str(escape(overview.SHAPE_SENTENCE))) == 3


def test_a_database_without_authentication_gets_a_standing_notice(client, broker):
    """Bug class: a database that anyone on the network can read and change shown like any other."""
    broker.answers["db.status"] = db_status(auth={"enabled": False, "rw_users": []})
    page = client.get("/overview").text
    assert "<b>No authentication:</b> the database postgres runs without it" in page and "<b>No authentication:</b> the database mongo runs without it" in page
    broker.answers["db.status"] = db_status()
    page = client.get("/overview?fresh=1").text
    assert "No authentication" not in page
    broker.answers["db.status"] = db_status(auth={"enabled": True, "rw_users": [{"db": "postgres", "user": "postgres"}]})
    page = client.get("/overview?fresh=1").text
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
    notices = re.findall(r"<b>Open ports:</b> these services publish their ports.*?</p>", page, re.DOTALL)
    assert len(notices) == 1
    assert "postgres (5432), starrocks (9030, 8030, 8040), postgres-mcp (8000), jobs (8050)." in " ".join(notices[0].split())
    broker.answers["db.status"] = db_status(databases=[{"db": "postgres", "port": "5432", "running": False}], configured=["postgres"])
    assert "these services publish their ports" not in client.get("/overview?fresh=1").text


def test_the_runs_block_lists_only_runs_alive_now(client, broker):
    """Bug class: finished runs listed as if alive, or a terminal run left out."""
    broker.answers["run.list"] = run_list(a_run(id="r20261121T101500-aaaaaa", state="finished"), a_run(id="r20261121T101500-bbbbbb", state="detached"), a_run(id="live-0123456789ab", kind="terminal", state="running"), a_run(id="r20261121T101500-cccccc", state="cancelled"))
    runs = blocks_of(client.get("/overview").text)["Running now"]
    assert "bbbbbb" in runs and "live-0123456789ab" in runs
    assert "aaaaaa" not in runs and "cccccc" not in runs


def test_the_pages_call_nothing_but_read_verbs(client, broker, make_app, make_client):
    """Bug class: a page or a GET calling a verb that changes something (the full sweep of every GET route is `test_webui_management.py`, property i)."""
    for route in ("/", "/overview", "/sources", "/sources/demo", "/databases", "/databases/postgres", "/runs", "/system", "/login", "/healthz"):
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
    assert broker.verbs_called() == list(overview.READ_VERBS)


# ── j. the Overview's live figures (GET /overview/live) ─────────────────────

HX = {"hx-request": "true"}


def test_the_live_figures_need_a_session_the_broker_still_knows(client, app, broker, door, make_client):
    """Bug class: the queue's number or a source's files shown to a browser without a session, or to one the broker has ended (the login page swapped into the Overview instead of a redirect); the Overview itself waiting for the scheduler."""
    door.add("pending", a_job())
    page = client.get("/overview").text
    assert 'hx-get="/overview/live" hx-trigger="load" hx-swap="outerHTML"' in page and door.requests == []
    stranger = make_client(app)
    assert stranger.get("/overview/live").status_code == 303 and stranger.get("/overview/live", headers=HX).headers["hx-redirect"] == "/login"
    broker.answers["audit.list"] = broker_client.BrokerError("session_ended", "x")
    ended = client.get("/overview/live", headers=HX)
    assert ended.status_code == 204 and ended.headers["hx-redirect"] == "/login?why=ended" and door.requests == []
    assert client.get("/overview", headers=HX).status_code in (204, 303)
    assert client.head("/overview/live").status_code == 405


def test_the_grid_has_a_column_for_every_profile_and_no_other():
    """Bug class: a profile `sdp run` takes that the Overview's grid leaves out, or a column the broker refuses."""
    from social_data_pipeline.webui import actions

    assert sorted(overview.GRID_PROFILES) == sorted(actions.VALID_PROFILES) and len(set(overview.GRID_PROFILES)) == len(overview.GRID_PROFILES)


def live_row(part, key):
    """One source's badge that a live part sends out of band (its inside, in place of the badge the page drew): ({step: (state, figure or None)} of its graph, the text of its summary: what the badge shows folded)."""
    row = part.split(f'<details class="ov-badge" id="r-{key}" hx-swap-oob="innerHTML">')[1].split("</details>")[0]
    steps = {}
    for node in re.findall(r'<a class="gn .*?</a>', row, re.S):
        state, step = re.match(r'<a class="gn (\w+) \w+" href="/sources/[^"?]+\?tab=graph&amp;step=([\w.]+)">', node).groups()
        figure = re.search(r'<text class="gfig"[^>]*>([^<]*)</text>', node)
        steps[step] = (state, html.unescape(figure[1]) if figure else None)
    return steps, flat(row.split("</summary>")[0])


def test_the_live_figures_fill_the_queue_line_and_each_sources_graph_from_table_calls_only(client, broker, door, monkeypatch):
    """Bug class: a step that claims a state or a figure the reads do not give (a running profile not shown running, a load without its failures, a figure where nothing was counted), a graph that differs from the source page's, a wrong number of waiting queries, one source's failed read taking the other sources' graphs or the queue's line with it, a source's size on disk missing from its row, a call outside the table or without the short time limit, every source asked however many there are."""
    profiles = ["parse", "lingua", "ml", "sr_ingest", "mongo_ingest"]
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": profiles}, {"name": "b.2", "profiles": ["parse", "sr_ingest"]}, {"name": "third", "profiles": ["parse"]})
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=profiles, ml_classifiers=["toxic_roberta", "go_emotions"]) if fields["name"] == "demo" else source_settings(fields["name"], profiles=["parse", "sr_ingest"])
    broker.answers["run.list"] = run_list(a_run(profile="lingua", source="demo"))
    stage = {"not_readable": None, "path": "x", "data_types": [{"data_type": "submissions", "exists": True, "not_readable": None, "finished": 3, "being_written": 1, "newest": None}, {"data_type": "comments", "exists": True, "not_readable": None, "finished": 4, "being_written": 0, "newest": None}]}
    stages = [{**stage, "stage": "parse", "kind": "parse"}, {**stage, "stage": "lingua", "kind": "lingua"}, {**stage, "stage": "toxic_roberta", "kind": "classifier"}, {**stage, "stage": "go_emotions", "kind": "classifier", "data_types": [{**stage["data_types"][0], "finished": 1}]}]
    broker.answers["source.progress"] = lambda fields: broker_client.BrokerError("timeout", "x") if fields["name"] == "b.2" else source_progress(fields["name"], stages=stages)
    loads = [{"db_type": "sr_ingest", "has_state_files": True, "entries": [{"label": "comments", "count": 5, "latest": "RC_2024-02", "in_progress": None, "failed_count": 2, "last_updated": None}, {"label": "submissions", "count": 2, "latest": "RS_2024-02", "in_progress": None, "failed_count": 0, "last_updated": None}]}]
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=profiles, ingestion=loads if fields["name"] == "demo" else [{**loads[0], "entries": [{**loads[0]["entries"][1], "count": 8}]}])
    broker.answers["source.size"] = lambda fields: broker_client.BrokerError("failed", "x") if fields["name"] == "b.2" else source_size(fields["name"], total_bytes=1_449_950_000, complete=False)
    page = client.get("/overview").text
    demo, other, third = overview.cell_key("demo"), overview.cell_key("b.2"), overview.cell_key("third")
    assert f'<details class="ov-badge" id="r-{demo}">' in page and f'id="r-{other}"' in page and "gsvg" not in page
    assert main_html(page).count("Reading its settings and figures…") == 3

    door.add("pending", a_job())
    door.add("pending", a_job("pg_0123abce"))
    monkeypatch.setattr(overview, "LIVE_SOURCES_MAX", 2)
    broker.calls.clear()
    part = client.get("/overview/live", headers=HX)
    assert part.status_code == 200 and not part.text.startswith("<!doctype")
    assert "<b>Queue:</b> 2 queries wait for approval" in part.text and 'href="/queue"' in part.text
    steps, text = live_row(part.text, demo)
    assert steps == {
        "dumps": ("done", "1 file"), "parse": ("done", "7/1"), "lingua": ("run", "7/7"), "ml.toxic_roberta": ("done", "7/7"), "ml.go_emotions": ("queued", "1/7"),
        "sr_ingest": ("fail", "7/7"), "mongo_ingest": ("queued", "0/7"),
    }
    # Folded, the badge shows the platform, the size, the dump files and data types, a chip per step (with its figure while neither done nor not run), the profiles, the runs alive on the source and its failed loads.
    assert text == "demo Custom ≥ 1.4 GB 1 dump file · submissions ✓ parse ▶ lingua 7/7 ✓ toxic_roberta … go_emotions 1/7 ✕ sr_ingest 7/7 … mongo_ingest 0/7 5 profiles · 1 run · 2 failed loads"
    assert f'<big title="{overview.SIZE_AT_LEAST}">≥ 1.4 GB</big>' in part.text and '<span id="ov-total" hx-swap-oob="true"> · <span title="at least: a folder of the source could not be read whole">≥ 1.4 GB</span> on disk</span>' in part.text
    steps, text = live_row(part.text, other)
    assert steps == {"dumps": ("idle", None), "parse": ("idle", None), "sr_ingest": ("done", "8")}
    assert text == f"b.2 Custom submissions ○ parse ✓ sr_ingest Finished files not read: {words.CODE_SENTENCES['timeout']} · Size not read: {words.sentence(broker_client.BrokerError('failed', 'x'))} 2 profiles"
    assert live_row(part.text, third) == ({}, "third " + overview.LIVE_CUT.format(2, 3) + " 1 profile")
    asked = [(call[2], call[3]) for call in broker.calls if call[0] == "call"]
    per_source = ["source.settings", "source.progress", "source.status", "source.size"]
    # The workers are pinged in a thread of their own, alongside the rest, with a time limit above the ping's 10 s.
    assert asked.count(("worker.list", {"ping": True})) == 1 and {timeout for kind, verb, timeout in broker.timeouts[-12:] if verb == "worker.list"} == {overview.LIVE_WORKERS_SECONDS}
    asked.remove(("worker.list", {"ping": True}))
    assert asked == [("audit.list", {"limit": 1}), ("source.list", {}), ("run.list", {})] + [(verb, {"name": name}) for name in ("demo", "b.2") for verb in per_source]
    assert {timeout for kind, verb, timeout in broker.timeouts[-12:] if verb != "worker.list"} == {overview.LIVE_SECONDS}
    assert door.ops() == ["counts"] and door.timeouts == [("counts", overview.LIVE_SECONDS)]

    door.jobs.clear()
    assert "Nothing needs attention." in client.get("/overview/live?quiet=1", headers=HX).text
    assert "Queue:" not in client.get("/overview/live", headers=HX).text
    door.answers["counts"] = broker_client.BrokerUnreachable("no_reply")
    part = client.get("/overview/live", headers=HX).text
    assert "<b>Queue:</b> The scheduler did not answer: " in part and f'id="r-{demo}" hx-swap-oob="innerHTML"' in part

    broker.answers["run.list"] = broker_client.BrokerError("timeout", "x")
    part = client.get("/overview/live", headers=HX).text
    assert "<b>Runs:</b> they could not be read, so no step says running" in part
    steps, text = live_row(part, demo)
    # Runs not read: no step running, and the badge counts no run rather than none.
    assert steps["lingua"] == ("done", "7/7") and text.endswith("5 profiles · 2 failed loads")


def test_a_source_whose_settings_cannot_be_read_says_so_in_its_row_only(client, broker):
    """Bug class: a graph drawn without the source's settings (guessed steps), its progress and loads asked for nothing, or one source's failed read taking another source's graph or the page with it."""
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": ["parse"]}, {"name": "gone", "profiles": ["parse"]}, {"name": "odd", "profiles": ["parse"]})
    broker.answers["source.settings"] = lambda fields: {"demo": source_settings("demo", profiles=["parse"]), "gone": broker_client.BrokerError("timeout", "x"), "odd": {"data": {**source_settings("odd")["data"], "not_readable": "bad yaml"}}}[fields["name"]]
    broker.calls.clear()
    part = client.get("/overview/live", headers=HX).text
    assert set(live_row(part, overview.cell_key("demo"))[0]) == {"dumps", "parse"}
    assert live_row(part, overview.cell_key("gone")) == ({}, f"gone 1.4 GB 1 dump file Settings not read: {words.CODE_SENTENCES['timeout']} 1 profile")
    assert live_row(part, overview.cell_key("odd"))[1] == "odd 1.4 GB 1 dump file The graph cannot be drawn: its platform.yaml cannot be read. Look at it in a terminal with python sdp.py source settings odd. 1 profile"
    asked = [(call[2], call[3]["name"]) for call in broker.calls if call[0] == "call" and call[2].startswith("source.") and call[2] != "source.list"]
    assert [verb for verb, name in asked if name != "demo"] == ["source.settings", "source.size"] * 2


# ── k. what the Overview keeps per login ────────────────────────────────────

REFRESH = 'hx-get="/overview?fresh=1" hx-trigger="load" hx-select="main.main" hx-swap="outerHTML"'


def without_live(markup):
    """A page's markup with the live part's placeholder reduced to its class (what it asks differs between a fresh and a kept page)."""
    return re.sub(r'<div class="ov-alert quiet live"[^>]*>', '<div class="ov-alert quiet live">', markup)


def main_tag(page):
    """The opening tag of a page's `<main>`."""
    return re.search(r"<main[^>]*>", page)[0]


def test_a_second_opening_is_drawn_from_the_kept_read_and_asks_the_fresh_page(client, broker):
    """Bug class: the second opening of the Overview waiting for the four reads again (the kept read not used), or drawn from the kept read with no request that refreshes it (stale forever); the first opening drawing nothing fresh or carrying the refresh request (two reads per opening)."""
    broker.calls.clear()
    first = client.get("/overview")
    assert first.status_code == 200 and sorted(broker.verbs_called()) == sorted(overview.READ_VERBS)
    assert "hx-get" not in main_tag(first.text) and "/overview?fresh=1" not in first.text
    broker.calls.clear()
    second = client.get("/overview")
    assert second.status_code == 200 and broker.calls == []
    assert REFRESH in main_tag(second.text) and 'hx-disinherit="*"' in main_tag(second.text)
    assert without_live(main_html(second.text)) == without_live(main_html(first.text))


def test_a_fresh_read_asks_every_verb_and_replaces_the_kept_answers(client, broker):
    """Bug class: `?fresh=1` drawn from the kept read (the page never refreshes), carrying the refresh request itself (a loop), or not keeping what it read (the next opening shows the first read for ever)."""
    assert "PostgreSQL running MongoDB stopped" in flat(client.get("/overview").text)
    broker.answers["db.status"] = db_status(databases=[{"db": "postgres", "port": "5432", "running": False}], configured=["postgres"])
    broker.calls.clear()
    fresh = client.get("/overview?fresh=1", headers=HX)
    assert fresh.status_code == 200 and sorted(broker.verbs_called()) == sorted(overview.READ_VERBS)
    assert "hx-get" not in main_tag(fresh.text) and "PostgreSQL stopped" in flat(fresh.text)
    broker.calls.clear()
    kept = client.get("/overview")
    assert broker.calls == [] and "PostgreSQL stopped" in flat(kept.text) and "PostgreSQL running" not in flat(kept.text)


def test_kept_live_figures_are_answered_at_once_and_ask_the_fresh_ones(client, broker, door):
    """Bug class: `?kept=1` asking the broker (no gain), drawing nothing, or not chaining to the fresh figures (stale figures for ever); the fresh part carrying a load request (it would ask itself again without end); the page drawn from the kept read asking the fresh figures as well as its fresh main area (two live reads per opening)."""
    key = overview.cell_key("demo")
    page = client.get("/overview").text
    assert 'hx-get="/overview/live" hx-trigger="load"' in page
    broker.calls.clear()
    plain = client.get("/overview/live", headers=HX)
    assert plain.status_code == 200 and broker.verbs_called() and f'id="r-{key}" hx-swap-oob="innerHTML"' in plain.text
    assert 'hx-trigger="load"' not in plain.text and "hx-get" not in plain.text

    broker.calls.clear()
    asked = len(door.requests)
    kept = client.get("/overview/live?kept=1&quiet=1", headers=HX)
    assert kept.status_code == 200 and broker.calls == [] and len(door.requests) == asked
    assert f'id="r-{key}" hx-swap-oob="innerHTML"' in kept.text
    assert re.search(r'^<div class="live-chain" hx-get="/overview/live\?quiet=1" hx-trigger="load" hx-swap="outerHTML">.*Nothing needs attention\..*</div>', kept.text, re.S)
    only = client.get("/overview/live?kept=only", headers=HX)
    assert broker.calls == [] and f'id="r-{key}" hx-swap-oob="innerHTML"' in only.text and "hx-get" not in only.text

    from_kept = client.get("/overview").text
    assert 'hx-get="/overview/live?kept=only" hx-trigger="load"' in from_kept
    fresh = client.get("/overview?fresh=1", headers=HX).text
    assert 'hx-get="/overview/live?kept=1" hx-trigger="load"' in fresh


def test_kept_live_without_kept_figures_is_the_plain_route(client, broker, clock):
    """Bug class: `?kept=1` answering nothing when nothing is kept (the figures never come); figures the broker did not confirm kept and shown at the next opening."""
    key = overview.cell_key("demo")
    broker.calls.clear()
    part = client.get("/overview/live?kept=1", headers=HX)
    assert part.status_code == 200 and broker.verbs_called() and f'id="r-{key}" hx-swap-oob="innerHTML"' in part.text and "hx-get" not in part.text
    assert client.get("/overview/live?kept=1", headers=HX).text.startswith('<div class="live-chain"')
    broker.answers["audit.list"] = broker_client.BrokerError("timeout", "x")
    clock.now += 60
    assert "<b>Live figures:</b>" in client.get("/overview/live", headers=HX).text
    broker.calls.clear()
    again = client.get("/overview/live?kept=1", headers=HX)
    assert broker.verbs_called() == ["audit.list"] and "live-chain" not in again.text
    assert client.get("/overview/live?kept=only", headers=HX).status_code == 204
    client.get("/overview")
    assert "/overview/live?kept" not in client.get("/overview").text and 'class="ov-alert quiet live">' in client.get("/overview").text


def test_an_ended_session_on_the_kept_pages_refresh_goes_to_the_login_and_drops_what_was_kept(client, app, broker):
    """Bug class: the login page swapped into the Overview's main area by its refresh (htmx follows a redirect), or the kept read surviving the end of the session and drawn to the next request with the old cookie."""
    client.get("/overview")
    client.get("/overview/live", headers=HX)
    session_id = client.cookies.get("__Host-sdp_session")
    session = app.sessions.get(session_id)
    assert session.overview is not None and session.live is not None
    broker.answers["db.status"] = broker_client.BrokerError("session_ended", "x")
    ended = client.get("/overview?fresh=1", headers=HX)
    assert ended.status_code == 204 and ended.headers["hx-redirect"] == "/login?why=ended"
    assert app.sessions.get(session_id) is None and len(app.sessions) == 0
    assert client.get("/overview").status_code == 303


def test_a_busy_bound_leaves_the_kept_page_as_it_is(make_app, make_client, broker):
    """Bug class: the kept page's refresh answered with the busy page, which htmx would put in place of the Overview's main area."""
    from starlette.testclient import TestClient

    app = make_app(page_workers=1)
    cookie = session_cookie(log_in(make_client(app)))
    broker.gate = threading.Event()
    broker.gate_kinds = {"call"}
    broker.entered = 0
    results = []
    with TestClient(app, base_url="https://localhost:8443", client=("172.30.0.1", 50000), follow_redirects=False) as shared:
        slow = threading.Thread(target=lambda: results.append(shared.get("/overview", headers=with_cookie(cookie)).status_code))
        slow.start()
        deadline = time.monotonic() + 10
        while broker.entered < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        try:
            refresh = shared.get("/overview?fresh=1", headers={**with_cookie(cookie), **HX})
            page = shared.get("/overview?fresh=1", headers=with_cookie(cookie))
        finally:
            broker.gate.set()
            slow.join(10)
    assert refresh.status_code == 204 and refresh.text == ""
    assert page.status_code == 503 and webapp.BUSY in page.text
    assert results == [200]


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
    assert overview.size_figure(source_size(total_bytes=1_400_000_000, complete=False)) == {"text": "≥ 1.4 GB", "title": "at least: a folder of the source could not be read whole"}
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
    part = client.get("/overview/live", headers=HX)
    steps, text = live_row(part.text, overview.cell_key("demo"))
    assert part.status_code == 200 and "<big" not in part.text
    assert text == f"demo Custom submissions ✓ parse … lingua Size not read: {overview.SHAPE_SENTENCE} 2 profiles" and "parse" in steps


def test_the_overview_legend_says_what_the_states_and_figures_are(client):
    """Bug class: graphs whose icons and figures nobody can read: what each state is, what a figure counts against, what the size beside a name is."""
    legend = re.search(r'<div class="legend2">(.*?)</div>', client.get("/overview/live", headers=HX).text, re.S)[1]
    text = flat(legend)
    for words_ in ("✓ done", "▶ running", "✕ failed", "… waiting: fewer files than the steps before", "○ not run", "N/M: a step's files against those of the steps before", "≥ before a size: a folder not read whole"):
        assert words_ in text, words_
