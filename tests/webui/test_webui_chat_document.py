"""Tests for a chat's document in the Chat window (`webui.chat` `document_parts`, `document_model`, `job_query`, the document's routes; `webui.assistant` `document`, `document_restore`; `_chat_document.html`), through the whole application with the stand-in broker, scheduler and runner. Everything of the document, its questions, its figures' records and its versions comes from the sandbox and is hostile. Every special character in this file is written as an escape."""

from __future__ import annotations

import html
import json
import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from test_webui_pages import inline_code
from webui_helpers import CHAT_ID, a_change, a_document, a_job, an_event, form_token, log_in, main_html, refuse

from social_data_pipeline.webui import assistant, chat, words

HX = {"hx-request": "true"}
PAGE = f"/chat/{CHAT_ID}"
PART = f"{PAGE}/document"
JOB = "sr_1234abcd"
HOSTILE = "<img src=x onerror=alert(1)>\u202e<script>x</script>"
PNG = b"\x89PNG\r\n\x1a\n" + b"x" * 20
TWO_FIGURES = "\n".join([
    "{{question 0}}", "", "{{question 4}}", "{{figure volume: Comments per month}}", "- Rose to **262 M**.", "",
    "{{question 9}}", f"{{{{figure top {JOB}: The largest}}}}", "- One.", "{{question 77}}", "plain {{question 0}} text",
])
SQL = "SELECT dataset\nFROM reddit.comments"


def a_record(*queries, more=0):
    return json.dumps({"queries": [{"server": server, "query": query, "seconds": 6.2, "rows": 108, "at": 1795000000.5} for server, query in queries], "more": more}).encode()


def text_of(part):
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", part)).split())


def figures(page):
    """{the name of each figure: its card's HTML}."""
    return {part.split('"', 1)[0]: re.split(r"</?section|<div class=\"prose|<div class=\"plot fig", part)[0] for part in page.split(' data-figure="')[1:] if 'class="row fig-head"' in part}


@pytest.fixture
def app(make_app, scripted):
    return make_app(assistant=assistant.Assistant(scripted.path))


@pytest.fixture
def client(app, make_client):
    made = make_client(app)
    assert log_in(made).status_code == 303
    return made


@pytest.fixture
def shown(scripted):
    """A chat whose document has two figures, the second one's query in the queue."""
    scripted.document = a_document(TWO_FIGURES, {0: "Plot the volume", 4: "only since 2015", 9: "which are\nthe largest?"}, [a_change(3, restored=1), a_change(2, added=["top"], updated=["volume"], text=True), a_change(1, added=["volume"], text=True)])
    scripted.files = {"volume.png": PNG, "volume.csv": b"a\n", "volume.vl.json": b"{}", "volume.py": b"x", "volume.query.json": a_record(("starrocks", SQL), ("mongo", {"find": {"a": 1}}), more=3), "top.vl.json": b"{}", "top.py": b"x"}
    scripted.events = [an_event("user", text="Plot the volume"), an_event("document", n=1, **a_change(1, added=["volume"], text=True)), an_event("document", n=2, **a_change(2, text=True)), an_event("document", n=3, **a_change(3, updated=["volume"], restored=1))]
    return scripted


def test_the_document_shows_questions_numbered_figures_and_their_queries(client, shown):
    """Bug class: a mark drawn as text or a text as a mark, a question not verbatim or in the wrong group, figures numbered or paired with files wrongly (`.query.json` taken for data), a recorded query lost, the page's ids doubled by the two columns."""
    page = main_html(client.get(PAGE).text)
    asks = re.findall(r'<p class="ask( more)?">(.*?)</p>', page, re.DOTALL)
    assert [(more, text_of(said)) for more, said in asks] == [("", "Plot the volume"), (" more", "only since 2015"), ("", "which are the largest?"), ("", "Question not found")]
    assert page.count("<section") - 1 == 3 and "plain {{question 0}} text" in page and "<li>Rose to <strong>262 M</strong>.</li>" in page
    cards = figures(page)
    volume, top = cards["volume"], cards["top"]
    assert "Figure 1. Comments per month" in volume and "Figure 2. The largest" in top
    assert re.findall(r'class="btn sm" href="[^"]*">([^<]+)<', volume) == ["PNG", "Data (CSV)", "Spec (JSON)", "Code", "Table view"]
    assert re.findall(r'class="btn sm" href="[^"]*">([^<]+)<', top) == ["Spec (JSON)", "Code"]
    assert f'data-vl-spec="{PAGE}/spec/volume.vl.json"' in volume and f'src="{PAGE}/image/volume.png?v=3"' in volume
    assert SQL in volume and "StarRocks \u00b7 6.2 s \u00b7 2026-11-18 11:06 UTC" in volume and html.escape('{\n  "find": {\n    "a": 1\n  }\n}', quote=True).replace("&#x27;", "&#39;").replace("&quot;", "&#34;") in volume and "and 3 more" in volume
    assert f'hx-get="{PAGE}/query/{JOB}" hx-trigger="toggle once"' in top
    versions = re.search(r'<div class="vers-list">(.*?)</details>', page, re.DOTALL).group(1)
    assert text_of(versions) == "3 Version 1 restored shown 2 Figure 2 added, Figure 1 updated Restore 1 Figure 1 added Restore"
    refs = [text_of(ref) for ref in re.findall(r'<a class="docref".*?</a>', page)]
    assert refs == ["\u25a4 volume added", "\u25a4 Document updated", "\u25a4 Version 1 restored"]
    ids = re.findall(r'\bid="([^"]+)"', page)
    assert len(ids) == len(set(ids)) and page.index('class="doc-scroll"') < page.index('class="convo pane"') < page.index('id="chat-send"') < page.index('id="pane-details"') < page.index('id="chat-title"')


def test_a_queued_figures_query_is_the_assistants_own_job_only(make_app, make_client, scripted, door):
    """Bug class: another submitter's statement shown in a chat because the sandbox named its job id."""
    from social_data_pipeline.webui import scheduler
    from webui_helpers import good_lstat

    made = make_client(make_app(assistant=assistant.Assistant(scripted.path), scheduler=scheduler.Scheduler("/run/sdp-jobs/door.sock", "/nowhere", connect=door.connect, lstat=good_lstat, uid=lambda: 1000)))
    log_in(made)
    door.jobs[JOB] = ["history", a_job(JOB, backend="starrocks", sql=SQL + HOSTILE, submitted_by="assistant", status="done", started_at=1795000000.0, finished_at=1795000071.0)]
    part = made.get(f"{PAGE}/query/{JOB}", headers=HX).text
    assert "StarRocks \u00b7 finished \u00b7 1 min 11 s" in part and SQL in part and f'<a href="/queue/{JOB}">{JOB}</a>' in part and "<img" not in part
    door.jobs[JOB][1]["submitted_by"] = "someone"
    part = made.get(f"{PAGE}/query/{JOB}", headers=HX).text
    assert text_of(part) == chat.JOB_NOT_FOUND


def test_hostile_text_of_a_document_is_text(client, shown):
    """Bug class: the document, a title, a question or a query of the sandbox reaching the page as markup, an attribute or an invisible character."""
    shown.document = a_document(f"{{{{question 0}}}}\n{{{{figure volume: {HOSTILE}}}}}\n# {HOSTILE}\n{HOSTILE}\n{{{{figure ../a: x}}}}\n{{{{figure a\"b: x}}}}", {0: HOSTILE}, [a_change(1, added=["volume"])])
    shown.chats[0]["title"] = "<script>x</script>\u202e"
    shown.files["volume.query.json"] = a_record(("starrocks", HOSTILE), ("mongo", {HOSTILE: HOSTILE}))
    page = client.get(PAGE).text
    assert "<img src=x" not in page and "<script>x" not in page and "\u202e" not in page and inline_code(page) == []
    article = re.search(r'<article class="doc".*?</article>', page, re.DOTALL).group(0)
    assert "<h1>&lt;script&gt;x&lt;/script&gt;" in article and article.count("&lt;img src=x onerror=alert(1)&gt;") == 7 and "{{figure ../a: x}}" in article and list(figures(article)) == ["volume"]


@pytest.mark.parametrize("record", [b"{", b"[" * 100000, b'{"queries": [], "more": -1}', b'{"queries": [{"server": "x", "query": 7, "seconds": 1, "rows": 1, "at": 1}], "more": 0}', b"x" * (256 * 1024 + 1), b'{"queries": [{"server": "mongo", "query": ' + b'{"a":' * 60 + b"[" + b"0," * 60000 + b"0]" + b"}" * 60 + b', "seconds": 1, "rows": 1, "at": 1}], "more": 0}'])
def test_a_figure_with_missing_or_broken_files_leaves_the_page_standing(client, shown, record):
    """Bug class: one figure's missing file or odd record failing the whole document, or growing past the page's bounds."""
    shown.document = a_document("{{figure volume: A}}\n{{figure gone: B}}\n{{figure bare}}\n- end", {}, [a_change(1)])
    shown.files = {"volume.png": PNG, "volume.py": b"x", "volume.query.json": record, "bare.py": b"x"}
    answer = client.get(PAGE)
    cards = {name: text_of(card.split(">", 1)[1]) for name, card in figures(main_html(answer.text)).items()}
    assert answer.status_code == 200 and "<li>end</li>" in answer.text
    assert cards == {"volume": "Figure 1. A PNG Code Query could not be read: see Code.", "gone": "Figure 2. B Files not found. Query not recorded.", "bare": "Figure 3 No image or chart to show. Code Query not recorded: see Code."}


def test_an_older_sandbox_or_a_wrong_answer_shows_the_chat_without_a_document(client, shown):
    """Bug class: the whole chat lost, or a wrong answer half shown, because its document could not be read; a long document drawn past the page's bounds."""
    good = shown.document
    shown.document = None
    page = client.get(PAGE).text
    assert 'aria-label="This chat"' in page and 'aria-label="Conversation"' in page and "with-doc" not in page and PART not in page
    wrong = [{}, {**good, "text": 7}, {**good, "text": "x" * 65537}, {**good, "version": 2}, {**good, "questions": [{"n": 1}]}, {**good, "extra": 1}, {**good, "versions": [{**good["versions"][0], "added": ["../x"]}] + good["versions"][1:]}]
    for answer in [*wrong, refuse("internal")]:
        shown.answers["chat.document"] = answer
        page = client.get(PAGE).text
        assert chat.DOCUMENT_UNREAD in page and "with-doc" not in page and 'id="chat-send"' in page, answer
    shown.answers.clear()
    # The same long question named over and over is cut, not multiplied.
    shown.document = a_document("{{question 0}}\n" * 4000, {0: "q" * 32000}, [a_change(1, text=True)])
    page = client.get(PAGE).text
    assert chat.DOCUMENT_CUT in page and len(page) < 2 * chat.DOCUMENT_TEXT_MAX


def test_the_document_part_answers_only_what_changed(client, shown):
    """Bug class: a document replaced (and the reader disturbed) after every turn, a change that never arrives, or a page that keeps the layout of a chat without a document once there is one."""
    page = client.get(PAGE).text
    assert f'id="chat-document" hx-get="{PART}?version=3" hx-trigger="sdp-turn-ended from:body"' in page
    same = client.get(f"{PART}?version=3", headers=HX)
    assert same.status_code == 204 and "hx-refresh" not in same.headers
    changed = client.get(f"{PART}?version=2", headers=HX)
    assert changed.status_code == 200 and changed.text.lstrip().startswith('<article class="doc" id="chat-document"') and "Figure 2. The largest" in changed.text and "id=\"chat-send\"" not in changed.text
    assert client.get(PART, headers=HX).headers["hx-refresh"] == "true"
    shown.answers["chat.document"] = refuse("internal")
    failed = client.get(f"{PART}?version=2", headers=HX)
    assert text_of(failed.text) == chat.DOCUMENT_STALE and failed.headers["hx-retarget"] == "#chat-document-line"
    shown.answers.clear()
    shown.document = a_document(None)
    page = client.get(PAGE).text
    assert f'hx-get="{PART}" hx-trigger="sdp-turn-ended from:body" hx-swap="none"' in page and "with-doc" not in page
    assert client.get(PART, headers=HX).status_code == 204 and "hx-refresh" not in client.get(PART, headers=HX).headers
    assert client.get(f"{PART}?version=3", headers=HX).headers["hx-refresh"] == "true"


def test_restore_posts_once_and_is_refused_while_a_turn_runs(client, shown):
    """Bug class: a restore sent twice, sent for something that is no version, or an answer that hides why it was refused."""
    token = form_token(client)

    def restore(**fields):
        return client.post(f"{PART}/restore", data={"form_token": token, **fields}, headers={"origin": client.headers.get("origin") or str(client.base_url).rstrip("/")})

    done = restore(version="1")
    assert done.status_code == 303 and done.headers["location"] == PAGE
    assert [request for request in shown.requests if request["op"] == "chat.document_restore"] == [{"op": "chat.document_restore", "chat": CHAT_ID, "version": 1}]
    for odd in ({"version": "x"}, {}, {"version": "1", "more": "1"}):
        assert restore(**odd).status_code == 400
    assert shown.ops().count("chat.document_restore") == 1
    shown.running = True
    refused = restore(version="1")
    assert refused.status_code == 409 and words.CHAT_CODE_SENTENCES["busy"] in html.unescape(refused.text)
