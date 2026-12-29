"""Tests for the settings box of the top bar, the themes, and the Chat window's right column "This chat" (`webui.chat` `turn_totals`, `totals_rows`, `totals_model`, `GET /chat/<id>/totals`; `_settings.html`, `_chat_model.html`, `_chat_totals.html`, `chat.html`), through the whole application with the stand-in broker and the scripted runner. What the page's script does (Enter, Shift+Enter, an input method's Enter, the box, the columns) cannot run here: `tests/e2e/manual/check_chat_ui_browser.py` checks it in a real browser.

The contracts pinned here, each test naming the bug class it catches:

- the turn totals add up only what the backend reported: an end of another shape, a missing, odd or huge duration or cost (a hostile runner can write anything) is "not reported" or "not counted", never an error and never a wrong sum;
- the totals part reads the whole chat from its start (pages of the runner, a bound on the events read), asks the broker first, and is not drawn when the events could not be read;
- the markup: the gear is a button with `aria-expanded` that controls a `role="dialog"` box, hidden by the attribute and not by an inline style; the right column's two buttons control it by id; the sandbox is one line that opens on its facts; `theme.js` runs before the page is drawn.

Every special character in this file is written as an escape.
"""

from __future__ import annotations

import html
from html.parser import HTMLParser
import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from test_webui_pages import inline_code
from webui_helpers import CHAT_ID, ORIGIN, an_event, form_token, log_in, main_html, refuse

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.webui import assistant, chat, queue, words

HX = {"hx-request": "true"}
HELLO = {"version": 1, "backend": "claude-code", "databases": ["starrocks", "mongo"], "queue": True}


@pytest.fixture
def app(make_app, scripted):
    return make_app(assistant=assistant.Assistant(scripted.path))


@pytest.fixture
def client(app, make_client):
    made = make_client(app)
    assert log_in(made).status_code == 303
    return made


def end(n=0, is_error=False, cost_usd=0.5, duration_ms=1500, turns=2, **extra):
    return an_event("end", n=n, is_error=is_error, cost_usd=cost_usd, duration_ms=duration_ms, turns=turns, **extra)


def text_of(part):
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", part)).split())


# ── the sums ──


def test_the_totals_add_up_only_what_the_backend_reported():
    """Bug class: a hostile or odd end of a turn (a NaN, a flag, a negative or a 400-digit number, a string, a missing or extra field) raising in the sum, poisoning it (NaN), or counted as a turn when it is not an end the page can read."""
    events = [
        end(0, cost_usd=0.25, duration_ms=1000),
        end(1, is_error=True, cost_usd=1, duration_ms=2500),
        # Ends the page reads whose cost or duration it cannot use: a turn, its value "not reported".
        end(2, cost_usd=None, duration_ms=None, turns=None),
        end(3, cost_usd=float("nan"), duration_ms=10 ** 13),
        end(4, cost_usd=float("inf"), duration_ms=2 ** 62),
        end(5, cost_usd=-1.0, duration_ms=None),
        end(6, cost_usd=10 ** 400, duration_ms=0),
        end(7, cost_usd=chat.COST_MAX * 2, duration_ms=500),
        # Not ends the page can read: none of them is a turn.
        end(8, is_error="yes"), end(9, cost_usd=True), end(10, cost_usd="0.5"), end(11, extra="x"), end(12, duration_ms="1"),
        end(13, duration_ms=-5), end(14, duration_ms=True), end(15, duration_ms=1.5), end(16, duration_ms=10 ** 400), end(17, turns=-1),
        {"n": 18, "t": None, "type": "end"}, an_event("end", n=19), {"type": "end"},
        # Other events and values: left alone.
        an_event("text", n=20, text="cost_usd 99"), "end", None, 7, [end(21)],
    ]
    totals = chat.turn_totals(events)
    assert totals == {"turns": 8, "errors": 1, "ms": 4000, "ms_missing": 4, "cost": 1.25, "cost_missing": 6, "unread": 13, "titles": 0, "titles_unread": 0}
    assert chat.turn_totals([end(22, cost_usd=0.5, duration_ms=500)], totals) is totals and totals["turns"] == 9 and totals["cost"] == 1.75


@pytest.mark.parametrize(("ms", "text"), [(0, "0.0 s"), (8400, "8.4 s"), (59_949, "59.9 s"), (60_000, "1 min 0 s"), (72_500, "1 min 12 s"), (3_599_999, "59 min 59 s"), (3_600_000, "1 h 00 min"), (2000 * 10 ** 12, "555,555,555 h 33 min")])
def test_a_duration_is_said_in_seconds_minutes_or_hours(ms, text):
    """Bug class: a long chat's time shown as thousands of seconds, or the largest sum the bounds allow (2,000 turns of the longest duration) raising."""
    assert chat.duration_text(ms) == text


def test_the_rows_say_what_was_not_reported():
    """Bug class: a cost of 0.0000 USD shown for a backend that reports none (an OpenAI-compatible endpoint), or a partial sum shown as the whole."""
    assert chat.totals_rows(chat.turn_totals([])) == []
    rows = chat.totals_rows(chat.turn_totals([end(0, cost_usd=None, duration_ms=None)] * 2))
    assert rows == [("Turns", "2"), ("Time", "not reported"), ("Cost", "not reported by the backend")]
    rows = chat.totals_rows(chat.turn_totals([end(0, is_error=True, cost_usd=0.12, duration_ms=61_000), end(1, cost_usd=None, duration_ms=1000)]))
    assert rows == [("Turns", "2, 1 ended with an error"), ("Time", "1 min 2 s"), ("Cost", "0.1200 USD (not reported for 1 turn)")]


# ── the part ──


def totals(client):
    return client.get(f"/chat/{CHAT_ID}/totals", headers=HX)


def test_the_totals_part_adds_up_the_whole_chat_from_its_start(client, scripted):
    """Bug class: totals of the first page of events only (a long chat's later turns left out), or of the view's own start (`?from=N`), or reading a chat without bound."""
    scripted.events = [end(index, cost_usd=0.01, duration_ms=1000) if index % 10 == 9 else an_event("text", n=index, text="x") for index in range(450)]
    part = totals(client)
    assert part.status_code == 200 and inline_code(part.text) == []
    assert [(request["offset"], request["limit"]) for request in scripted.requests if request.get("op") == "chat.events"] == [(0, 200), (200, 200), (400, 200), (450, 200)]
    text = text_of(part.text)
    assert "Turns 45 Time 45.0 s Cost 0.4500 USD" in text and chat.TOTALS_SEARCHED not in text
    assert f'hx-trigger="{chat.TOTALS_AGAIN}"' in part.text and 'hx-trigger="load' not in part.text
    scripted.events = [end(index, cost_usd=None) for index in range(2300)]
    scripted.requests.clear()
    text = text_of(totals(client).text)
    assert "Turns 2,000" in text and "Cost not reported by the backend" in text and chat.TOTALS_SEARCHED in text
    assert sum(request["limit"] for request in scripted.requests if request.get("op") == "chat.events") == chat.TOTALS_EVENTS_MAX
    scripted.events = [an_event("user", n=0, text="q"), end(1, is_error="<b>x</b>")]
    text = text_of(totals(client).text)
    assert chat.TOTALS_NONE in text and "1 end of a turn could not be read and is not counted." in text and "<b>" not in text


def test_the_totals_part_reads_on_past_a_page_the_runner_cut_by_size(client, scripted):
    """Bug class: a page shorter than asked taken as the end of the chat, when the runner also cuts a page by its size, so the turns after it are left out."""
    scripted.events = [end(index, cost_usd=0.01, duration_ms=1000) for index in range(7)]
    scripted.answers["chat.events"] = lambda request: {"events": scripted.events[request["offset"]:request["offset"] + 3], "next": min(request["offset"] + 3, len(scripted.events)), "running": False}
    text = text_of(totals(client).text)
    assert "Turns 7 Time 7.0 s Cost 0.0700 USD" in text
    assert [request["offset"] for request in scripted.requests if request.get("op") == "chat.events"] == [0, 3, 6, 7]


def test_the_totals_part_asks_the_broker_first_and_confines_a_failure(client, scripted, broker, clock):
    """Bug class: the chat's events read for a session the broker has ended or could not confirm; a runner failure breaking the column; the route answering HEAD."""
    scripted.answers["chat.events"] = {"ok": False, "error": {"code": "not_found", "message": "<b>x</b>"}}
    part = totals(client).text
    assert words.CHAT_CODE_SENTENCES["not_found"] in html.unescape(part) and "<b>x" not in part
    del scripted.answers["chat.events"]
    scripted.requests.clear()
    clock.now += queue.SESSION_CHECK_SECONDS + 1
    broker.answers["audit.list"] = broker_client.BrokerUnreachable(broker_client.NO_SOCKET)
    assert words.REASON_SENTENCES[broker_client.NO_SOCKET] in html.unescape(totals(client).text)
    broker.answers["audit.list"] = broker_client.BrokerError("session_ended", "x")
    ended = totals(client)
    assert ended.status_code == 204 and ended.headers["hx-redirect"] == "/login?why=ended"
    assert scripted.requests == []
    assert client.head(f"/chat/{CHAT_ID}/totals").status_code == 405
    assert client.get("/chat/c_0123/totals").status_code == 404


def test_the_page_draws_the_totals_lazily_and_not_when_the_events_failed(client, scripted):
    """Bug class: the totals read while the page renders (a long chat would slow every page), or a placeholder that asks for totals the same failing read cannot give."""
    scripted.events = [end(0)]
    page = client.get(f"/chat/{CHAT_ID}").text
    assert f'hx-get="/chat/{CHAT_ID}/totals" hx-trigger="{chat.TOTALS_ASK}"' in page
    assert [request["offset"] for request in scripted.requests if request.get("op") == "chat.events"] == [0]
    scripted.answers["chat.events"] = {"ok": False, "error": {"code": "internal", "message": "x"}}
    page = client.get(f"/chat/{CHAT_ID}").text
    assert "/totals" not in page and "The turn totals are not known" in text_of(main_html(page))


# ── the markup ──


def test_the_settings_box_is_a_dialog_controlled_by_the_gear_on_every_page(client):
    """Bug class: a settings box hidden by an inline style (blocked by the policy, so always shown), a gear that is not a button or does not say whether the box is open, or a model choice other than the ones the new-chat form understands."""
    for route in ("/overview", "/queue", "/chat", f"/chat/{CHAT_ID}"):
        page = client.get(route).text
        assert inline_code(page) == [], route
        gear = re.search(r'<button type="button" class="btn ghost sm gear" id="settings-button" aria-expanded="false" aria-controls="settings-box" aria-haspopup="dialog" aria-label="Settings"', page)
        box = re.search(r'<div class="settings-box" id="settings-box" role="dialog" aria-label="Settings" hidden>(.*?)\n  </div>', page, re.DOTALL)
        assert gear and box and page.index("settings-button") < page.index('<span class="pill">operator</span>'), route
    selects = dict(re.findall(r'data-setting="([^"]+)">(.*?)</select>', box.group(1), re.DOTALL))
    assert re.findall(r'<option value="([^"]*)"', selects["sdp.theme"]) == ["dark", "nord", "dracula", "gruvbox-dark", "light", "solarized-light", "catppuccin-latte", "nord-light", "system"]
    assert re.findall(r'<option value="([^"]*)"', selects["sdp.defaultModel"]) == ["", "opus", "sonnet", "haiku"]


def test_the_theme_is_drawn_before_the_page_and_light_is_a_palette_of_the_kit(client, app, make_client):
    """Bug class: the theme set by the deferred script only (the page flashes dark, then turns light), a light palette that leaves dark form controls, or a theme offered in the settings box without a palette in the sheet (it silently draws dark)."""
    login = make_client(app).get("/login").text
    for page in (login, client.get("/overview").text):
        head = page[:page.index("</head>")]
        assert re.search(r'<script src="/static/theme\.js\?v=[0-9a-f]{12}"></script>', head) and head.index("/static/theme.js") < head.index("/static/app.css")
    served = client.get("/static/theme.js")
    assert served.status_code == 200 and "sdp.theme" in served.text and "sdp.chatPanel" in served.text
    sheet = client.get("/static/app.css").text
    light = re.search(r':root\[data-theme="light"\] \{(.*?)\}', sheet, re.DOTALL).group(1)
    assert "color-scheme: light;" in light and "--page:" in light and "--ink:" in light
    box = client.get("/overview").text
    options = re.findall(r'<option value="([^"]*)"', re.search(r'data-setting="sdp.theme">(.*?)</select>', box, re.DOTALL).group(1))
    for value in options:
        if value not in ("dark", "system"):
            block = re.search(r':root\[data-theme="' + re.escape(value) + r'"\] \{(.*?)\}', sheet, re.DOTALL)
            assert block and "color-scheme:" in block.group(1), value


def test_the_right_column_is_this_chat_with_its_controls(client, scripted):
    """Bug class: a column that cannot be hidden or shown again (the controls missing, not buttons, or pointing at another id), a sandbox card that takes the column again instead of one line, the backend shown by its internal name, or the box without its keys."""
    scripted.answers["hello"] = HELLO
    page = client.get(f"/chat/{CHAT_ID}").text
    aside = re.search(r'<aside class="rightp" id="chat-panel" aria-label="This chat">(.*?)</aside>', page, re.DOTALL).group(1)
    buttons = re.findall(r'<button type="button" class="([^"]+)" data-chat-panel="(open|close)" aria-expanded="true" aria-controls="chat-panel"', page)
    assert buttons == [("btn sm panel-handle", "open"), ("btn ghost sm right", "close")]
    assert "<h4>This chat</h4>" in aside and "<dt>Backend</dt><dd>Claude Code</dd>" in aside
    summary = re.search(r'<details class="card sandbox">\s*<summary class="row">(.*?)</summary>(.*?)</details>', aside, re.DOTALL)
    assert text_of(summary.group(1)) == "Claude Code \u00b7 sandbox up \u00b7 read-only access to 2 databases"
    assert [text_of(term) for term in re.findall(r"<dt>(.*?)</dt>", summary.group(2))] == ["Can reach", "Cannot", "Reads", "Writes to"]
    assert aside.index("chat-totals") < aside.index("details") < aside.index("<h4>Files</h4>") < aside.index("<h4>Queries in the queue</h4>")
    assert 'placeholder="Ask about the data, or ask for a plot\u2026 (Enter to send, Shift+Enter for a new line)"' in page
    scripted.answers["hello"] = {**HELLO, "backend": "openai-compatible", "databases": ["mongo"]}
    page = client.get("/chat").text
    assert '<aside class="rightp" id="chat-panel" aria-label="Sandbox">' in page and "OpenAI-compatible \u00b7 sandbox up \u00b7 read-only access to 1 database<" in page
    assert "/totals" not in page and "<dt>Backend</dt>" not in page


def test_the_answer_box_names_the_chats_model_once_as_the_picker_or_as_text(client, scripted):
    """Bug class: a second field named `model` in the send form (the guard refuses a repeated name, so every question would be refused), a repeated id, the model shown twice (as text beside the picker, or in the right column too), the picker choosing another model than the chat's, or a model shown when the sandbox did not answer."""
    scripted.answers["hello"] = {**HELLO, "models": ["opus", "sonnet", "haiku"], "model_default": None}
    scripted.chats[0]["model"] = "sonnet"
    page = client.get(f"/chat/{CHAT_ID}").text
    aside = re.search(r'<aside class="rightp" id="chat-panel"[^>]*>(.*?)</aside>', page, re.DOTALL).group(1)
    box = page.split('<div class="composer">')[1].split("</form>")[0]
    assert "<dt>Backend</dt><dd>Claude Code</dd>" in aside and "Model</" not in aside and "sonnet" not in aside
    assert page.count('id="chat-model"') == 1 and page.count('class="mdl"') == 1 and 'form="chat-send"' not in page
    assert '<option value="sonnet" selected>sonnet</option>' in box
    scripted.chats[0]["model"] = None
    assert '<option value="" selected>backend default</option>' in client.get(f"/chat/{CHAT_ID}").text
    scripted.answers["hello"] = {**HELLO, "backend": "openai-compatible", "models": ["vendor/m-1"], "model_default": "vendor/m-1"}
    page = client.get(f"/chat/{CHAT_ID}").text
    box = page.split('<div class="composer">')[1].split("</form>")[0]
    assert "<dt>Backend</dt><dd>OpenAI-compatible</dd>" in page and page.count("vendor/m-1") == 1 and ">vendor/m-1</span>" in box and 'id="chat-model"' not in page
    scripted.answers["hello"] = refuse("internal")
    assert 'class="mdl"' not in client.get(f"/chat/{CHAT_ID}").text
    assert 'class="mdl"' not in client.get("/chat").text


# ── the layout without a conversation header (PLAN_CHAT_LAYOUT) ──

VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"}


class Elements(HTMLParser):
    """Every start tag of a page with its attributes and the chain of elements it sits in (outermost first)."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.open, self.found = [], []

    def handle_starttag(self, tag, attrs):
        here = (tag, dict(attrs))
        self.found.append((here, list(self.open)))
        if tag not in VOID:
            self.open.append(here)

    def handle_endtag(self, tag):
        for index in range(len(self.open) - 1, -1, -1):
            if self.open[index][0] == tag:
                del self.open[index:]
                break


def elements(page):
    parser = Elements()
    parser.feed(page)
    return parser.found


def has_class(element, name):
    return name in element[1].get("class", "").split()


def inside(chain, tag, name):
    return any(element[0] == tag and has_class(element, name) for element in chain)


def test_no_page_of_the_chat_window_has_a_conversation_header(client, scripted):
    """Bug class: the header the maintainer had removed (title, picker, Export, file count above the conversation) drawn again on either page."""
    scripted.answers["hello"] = {**HELLO, "models": ["opus", "sonnet", "haiku"], "model_default": None}
    for path in ("/chat", f"/chat/{CHAT_ID}"):
        page = client.get(path).text
        assert 'class="chead"' not in page and "chat-name" not in page


def title_field(page):
    """The title's input (its attributes) and the chain of elements it sits in."""
    found = [(element, chain) for element, chain in elements(page) if element[1].get("id") == "chat-title"]
    assert len(found) == 1
    return found[0]


def test_the_title_opens_this_chat_escaped(client, scripted):
    """Bug class: the chat's title lost with the header, drawn below other lines of the column, or a hostile title becoming markup."""
    scripted.answers["hello"] = HELLO
    scripted.chats[0]["title"] = "a <i>b</i> & \"c\""
    page = client.get(f"/chat/{CHAT_ID}").text
    aside = re.search(r'<aside class="rightp" id="chat-panel"[^>]*>(.*?)</aside>', page, re.DOTALL).group(1)
    body = aside.split("</div>", 1)[1]
    first = re.search(r"<(\w+)[^>]*>", re.sub(r'^\s*<div class="col">', "", body))
    assert first.group(1) == "form" and 'class="chat-title-form"' in first.group(0)
    field, _chain = title_field(page)
    assert field[1]["value"] == "a <i>b</i> & \"c\"" and field[1]["data-saved"] == field[1]["value"] and "<i>b" not in page
    assert body.index('id="chat-title"') < body.index("<dt>Backend</dt>")
    scripted.chats[0]["title"] = ""
    field, _chain = title_field(client.get(f"/chat/{CHAT_ID}").text)
    assert field[1]["value"] == "" and field[1]["placeholder"] == "(no question yet)"


def test_the_title_field_is_in_this_chat_in_a_form_of_its_own(client, scripted):
    """Bug class: the title's field put inside the send form (Enter in it would send the question, or post a second field), a form nested in another (the parser drops the inner one), or a second field that posts `model` with the question."""
    scripted.answers["hello"] = {**HELLO, "models": ["opus", "sonnet", "haiku"], "model_default": None}
    page = client.get(f"/chat/{CHAT_ID}").text
    field, chain = title_field(page)
    assert inside(chain, "aside", "rightp")
    forms = [outer for outer in chain if outer[0] == "form"]
    assert len(forms) == 1 and forms[0][1] == {"class": "chat-title-form", "method": "post", "action": f"/chat/{CHAT_ID}/title"}
    assert field[0] == "input" and {key: field[1].get(key) for key in ("type", "name", "maxlength", "required", "autocomplete", "aria-label")} == {"type": "text", "name": "title", "maxlength": "80", "required": None, "autocomplete": "off", "aria-label": "The chat's title"}
    assert "required" in field[1] and field[1].get("form") is None
    found = elements(page)
    for element, outer in found:
        if element[0] == "form":
            assert not any(above[0] == "form" for above in outer), element
    title_form = [(element, outer) for element, outer in found if any(above[0] == "form" and has_class(above, "chat-title-form") for above in outer)]
    assert sorted(element[1].get("name") for element, outer in title_form if element[1].get("name")) == ["form_token", "title"]
    assert [element[1].get("type") for element, outer in title_form if element[0] == "button"] == ["submit"]
    sent = [element for element, outer in found if element[1].get("name") == "model" and (element[1].get("form") == "chat-send" or any(above[0] == "form" and above[1].get("id") == "chat-send" for above in outer))]
    assert len(sent) == 1


def renames(scripted):
    return [request for request in scripted.requests if request["op"] == "chat.rename"]


def post_title(client, title):
    return client.post(f"/chat/{CHAT_ID}/title", data={"form_token": form_token(client), "title": title}, headers={"origin": ORIGIN})


@pytest.mark.parametrize("typed, sent", [("  a new\r\n\ttitle  ", "a new title"), (" " + "x" * 80 + "\n", "x" * 80), ("a " * 39 + "bc", "a " * 39 + "bc")])
def test_a_title_is_sent_collapsed_and_leads_back_to_the_chat(client, scripted, typed, sent):
    """Bug class: a title sent with its line breaks or blanks (the runner stores what it gets), one the runner would take refused here, or an answer a reload would post again."""
    answer = post_title(client, typed)
    assert answer.status_code == 303 and answer.headers["location"] == f"/chat/{CHAT_ID}"
    assert renames(scripted) == [{"op": "chat.rename", "chat": CHAT_ID, "title": sent}]


def refusal_line(page):
    found = re.search(r'<p class="title-line[^"]*"[^>]*id="chat-title-line"[^>]*>(.*?)</p>', page, re.DOTALL)
    return text_of(found.group(1)) if found else None


@pytest.mark.parametrize("typed", ["", "   ", "\n\t", "x" * 81, "a " * 40 + "bc"])
def test_an_empty_or_too_long_title_is_refused_here_and_kept_in_the_field(client, scripted, typed):
    """Bug class: a title the runner refuses sent anyway (a wasted call, or an empty title stored by an older runner), the refusal shown nowhere near the field, or what was typed lost."""
    answer = post_title(client, typed)
    assert answer.status_code == 400 and renames(scripted) == []
    assert refusal_line(answer.text) == chat.TITLE_REFUSED
    field, chain = title_field(answer.text)
    assert field[1]["value"] == typed and field[1]["data-saved"] == "made-up question" and field[1]["aria-describedby"] == "chat-title-line"
    assert inside(chain, "aside", "rightp") and chat.TITLE_REFUSED not in text_of(re.search(r'<section class="mid".*?</section>', answer.text, re.DOTALL).group(0))


@pytest.mark.parametrize("code, sentence", [("bad_title", "bad_title"), ("bad_request", "rename_unknown"), ("not_found", "not_found"), ("busy", "busy")])
def test_a_refused_rename_says_why_under_the_field(client, scripted, code, sentence):
    """Bug class: the runner's refusal shown as a vague fallback, an older sandbox that does not know the request shown as a version mismatch without the command that fixes it, or the typed title lost."""
    scripted.answers["chat.rename"] = refuse(code)
    answer = post_title(client, "a <b>title</b>")
    assert answer.status_code in (404, 409)
    assert len(renames(scripted)) == 1
    assert refusal_line(answer.text) == words.CHAT_CODE_SENTENCES[sentence]
    assert title_field(answer.text)[0][1]["value"] == "a <b>title</b>" and "<b>title" not in answer.text
    if code == "bad_request":
        assert "python sdp.py chat rebuild" in words.CHAT_CODE_SENTENCES[sentence]


@pytest.mark.parametrize("reply", [{"title": "t", "more": 1}, {}, {"title": 5}, {"title": None}, {"title": "x" * 81}, {"titles": "t"}, ["t"], "t"])
def test_a_rename_reply_of_another_shape_is_not_understood(client, scripted, reply):
    """Bug class: a hostile runner's reply to a rename taken as a success, or any of it used."""
    scripted.answers["chat.rename"] = reply
    answer = post_title(client, "t")
    assert answer.status_code == 503 and refusal_line(answer.text) == words.CHAT_CODE_SENTENCES["not_understood"]
    with pytest.raises(assistant.NotUnderstood):
        assistant.Assistant(scripted.path).rename(CHAT_ID, "t")


@pytest.mark.parametrize("title", ["", " \n ", "x" * 81, "x\ud800", 5, None])
def test_the_client_bounds_a_title_before_it_is_sent(scripted, title):
    """Bug class: a caller of `assistant.rename` sending a title the runner refuses (or one that cannot be framed)."""
    with pytest.raises(ValueError):
        assistant.Assistant(scripted.path).rename(CHAT_ID, title)
    assert scripted.requests == []
    assert assistant.Assistant(scripted.path).rename(CHAT_ID, "  fine\n title ") == "fine title"
    assert renames(scripted) == [{"op": "chat.rename", "chat": CHAT_ID, "title": "fine title"}]


def test_a_form_with_another_field_is_refused_and_sends_nothing(client, scripted):
    answer = client.post(f"/chat/{CHAT_ID}/title", data={"form_token": form_token(client), "title": "t", "model": "opus"}, headers={"origin": ORIGIN})
    assert answer.status_code == 400 and renames(scripted) == []
    answer = client.post(f"/chat/{CHAT_ID}/title", data={"form_token": form_token(client)}, headers={"origin": ORIGIN})
    assert answer.status_code == 400 and renames(scripted) == []


def test_the_picker_is_in_the_answer_box_and_the_one_model_field_of_the_send_form(client, scripted):
    """Bug class: the picker drawn outside the answer box, a second field that posts `model` with the question (the guard refuses a repeated name), or the picker outside the send form (the question would go without its model)."""
    scripted.answers["hello"] = {**HELLO, "models": ["opus", "sonnet", "haiku"], "model_default": None}
    page = client.get(f"/chat/{CHAT_ID}").text
    found = elements(page)
    picker = [chain for element, chain in found if element[1].get("id") == "chat-model"]
    assert len(picker) == 1 and inside(picker[0], "div", "composer")
    sent = [element for element, chain in found if element[1].get("name") == "model" and (element[1].get("form") == "chat-send" or any(outer[0] == "form" and outer[1].get("id") == "chat-send" for outer in chain))]
    assert len(sent) == 1 and sent[0][0] == "select"


def test_the_answer_box_follows_the_conversation_in_its_scroller(client, scripted):
    """Bug class: the answer box pinned under the conversation again (outside the scroller), placed before the events, or the stop button moved into the send form."""
    scripted.events = [an_event("user", n=0, text="q"), end(1)]
    for path in (f"/chat/{CHAT_ID}", "/chat"):
        found = elements(client.get(path).text)
        order = [(element, chain) for element, chain in found if has_class(element, "chat") or has_class(element, "composer") or element[1].get("id") in ("chat-send", "chat-controls")]
        assert [element[1].get("id") or element[1]["class"] for element, chain in order][:2] == ["chat", "composer"]
        for element, chain in order:
            assert inside(chain, "div", "convo") and inside(chain, "section", "mid"), element
        if path != "/chat":
            assert [element[1].get("id") for element, chain in order][2:] == ["chat-send", "chat-controls"]
            controls = order[3][1]
            assert not any(outer[0] == "form" for outer in controls)


def test_the_end_of_a_turn_names_no_cost_while_the_totals_do(client, scripted):
    """Bug class: the per-turn cost the maintainer had removed shown again after each answer, or the cost lost from the totals with it."""
    scripted.events = [an_event("user", n=0, text="q"), end(1, cost_usd=0.25, duration_ms=8400, turns=3)]
    text = text_of(main_html(client.get(f"/chat/{CHAT_ID}").text))
    assert "The turn ended after 8.4 s, 3 model turns." in text and "USD" not in text
    assert "Cost 0.2500 USD" in text_of(totals(client).text)


def test_both_side_columns_have_a_resize_edge_and_the_left_one_a_hide_and_show_pair(client, scripted):
    """Bug class: a column edge that is not a focusable, labelled vertical separator pointing at an existing column (the keyboard and screen readers lose the resize), or a left column that can be hidden but not shown again (a control missing, not a button, or controlling another id)."""
    scripted.answers["hello"] = HELLO
    for path in ("/chat", f"/chat/{CHAT_ID}"):
        found = elements(client.get(path).text)
        ids = {element[1]["id"] for element, chain in found if element[1].get("id")}
        edges = [element[1] for element, chain in found if element[0] == "div" and has_class(element, "col-edge")]
        assert len(edges) == 2, path
        for edge in edges:
            assert edge.get("role") == "separator" and edge.get("aria-orientation") == "vertical" and edge.get("tabindex") == "0"
            assert edge.get("aria-label") and edge.get("aria-controls") in ids
        assert sorted(edge["aria-controls"] for edge in edges) == sorted(["chat-left", "chat-panel"])
        left = [element for element, chain in found if element[0] == "aside" and has_class(element, "left")]
        assert len(left) == 1 and left[0][1].get("id") == "chat-left"
        pair = {element[1].get("data-chat-left"): element for element, chain in found if element[0] == "button" and element[1].get("data-chat-left")}
        assert set(pair) == {"open", "close"}
        for element in pair.values():
            assert element[1].get("aria-controls") == "chat-left" and element[1].get("aria-expanded") == "true" and element[1].get("type") == "button"
        assert has_class(pair["open"], "panel-handle")
        hide = [chain for element, chain in found if element[1].get("data-chat-left") == "close"][0]
        assert inside(hide, "aside", "left")
