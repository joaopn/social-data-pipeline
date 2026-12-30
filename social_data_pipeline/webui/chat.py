"""The Chat window: the operator asks questions about the data and an assistant in the chat's sandbox answers, through the chat's runner (`assistant.Assistant`).

Every route first asks the broker whether the session still lives (`queue.broker_checked`: `audit.list` with a limit of 1, its yes believed 5 seconds for a page or a part, never for a change, a download or an image), in a worker of the window's bound (`Limits.chat_workers`, four places; "busy" when full), and the runner only then, in the same worker; pages are rendered in a worker too. Everything the runner sends is hostile: each answer is checked whole by `assistant`, each event by `event_model` (an event of another type or shape is one line saying so, nothing of it shown), every text goes through `statements.visible` and the template's escaping, the assistant's text through `prose` (data, never markup), a file's name becomes a link only when it follows the runner's rule (`assistant.is_file_name`: a path under the chat's folder of at most three folders and the file, its parts joined by `/`, each of letters, digits, spaces, dots, dashes and underscores and none `.` or `..`), and nothing of an answer reaches a header or a script.

Both pages are the mock-up's three columns (`chat.html`): on the left the chats, newest first (title, a dot while a turn runs), a button for a new chat (with the browser's default model, filled by `app.js` from the models `hello` offers) and the data in reach (per database the sources the assistant can query, one per line with its size on disk, `GET /chat/reach`: kept in the browser by `app.js` and read again only by its refresh icon; a part asked once the page has loaded while the browser keeps none; whether the assistant can submit to the query queue, from `hello`); in the middle the open chat's conversation (neighbouring tool calls and results folded into one line by `app.js`) with the answer box after its last event (they scroll together: the box is seen once scrolled to the bottom), which opens the agent settings beside Send; on the right "This chat" (it can be hidden, and the conversation then takes its width): the chat's title (a field of its own form, edited in place: `POST /chat/<id>/title`), its backend (`_chat_model_line.html`), its turn totals (a lazy part) and the Export link, the sandbox as one line that opens on the facts of what it can and cannot reach (`hello`), the open chat's files and its queries. A chat with a document is laid out otherwise: the document in the middle (`_chat_document.html`), the conversation with its answer box in the right column under the tab "Chat", and what "This chat" holds under the tab "Details". A failure of `hello` is shown in the side columns only.

- `GET /chat`: the three columns with no chat open (`chat.list`, `hello`). `POST /chat/new` makes one (`chat.new`, with the form's `model` when it is not empty) and leads to it.
- `GET /chat/reach`: the left column's data in reach (`reach.read_reach`), on a bound of its own (`Limits.chat_reach_workers`; a full bound answers 204 and the block on screen stays): the broker asked first (an ended session gets `HX-Redirect`), then `hello`, `db.status`, `source.list`, `source.status` per source and `source.size` per source with data in reach, bounded as the Overview's live figures. The broker's reads are the kept figures where there are any (`kept.Reader`); `?fresh=1` reads them again, and one that fails keeps its older figure, with a line saying so. The answer says when its figures were read and marks a failure of the whole block, for `app.js`.
- `GET /chat/<id>` (an id of the runner's form, else not found; a chat that is listed becomes the login's last chat, `WebSession.last_chat`, to which the top bar's Chat tab leads, and one the runner does not list, or a successful `POST /chat/<id>/delete`, clears it): the chats (the list `chat.list` gave when the chat was looked up: the runner is not asked twice), the first 200 events rendered here, a box to send a question, a stop button while a turn runs, the chat's files (`chat.files`: names are paths, a file of a subfolder shown as `scripts/vol.py`; a line says how many names the runner left out by its rule and how many files of subfolders by their type) with their download links, the sandbox (`hello`), the way to delete it. `GET /chat/<id>?from=N` starts the view at the event N. `GET /chat/<id>/events?offset=N&from=F` is the htmx part that appends the events from N on and carries the next request: every 2 seconds while a turn runs, at once after an answer that brought events, none once the turn has ended and nothing more came (`HX-Redirect` to the login for a session that ended); a part whose events hold a generated title (`title`, drawn as nothing in the conversation) also replaces, out of band, the chat list's label of the chat and the element from which `app.js` fills the title's field (`last_title`: only while the field has no focus and holds its saved title); a view appends at most 2,000 events, then offers to continue from there. A page of events is at most 512 KiB of text (`assistant`) and its model at most `Limits.chat_units_max` units (runs of text, blocks and items): an event beyond them is a line with a link to a view that starts at it, the first event of a page is always shown (cut when it alone is too long), and the model is built and rendered in the worker that asked.
- `POST /chat/<id>/send` (`text`, 1 to 32,000 characters once its line ends are `\\n`; a refused text is shown again in the box with its sentence; `model` from the agent settings, "" for the back end's default, sent to the runner as it is, which keeps it for the chat), `POST /chat/<id>/stop`, `POST /chat/<id>/title` (`title`, the title's field of "This chat": its whitespace collapsed to single spaces, 1 to 80 characters, else refused before the runner is asked; `chat.rename`; a refused title is shown again in the field with its sentence under it), `GET /chat/<id>/delete` (a page that changes nothing) and `POST /chat/<id>/delete`; each change leads back with a redirect to a GET.
- `GET /chat/<id>/table/<name>` (a name of the runner's rule ending in `.csv`): the first 256 KiB of the file (one `chat.file` piece, the broker asked first and never believed from before) as a table in the frame: decoded as UTF-8 with errors replaced, parsed by `csv` (strict), at most 500 rows under the header row and 50 columns, the cells within the page's units (`Limits.chat_units_max`), every cell through `statements.visible` and the template's escaping; a file that is not CSV (a NUL, a quote that does not close where the file was read whole, a field over `csv`'s limit) is one sentence.
- `GET /chat/<id>/queries`: the right column's "Queries in the queue", a part the page asks once it has loaded and every 60 seconds after (`queries_model`), on a bound of its own (`Limits.chat_query_workers`; a full bound answers 204 and the part stays as it is). The broker is asked first (`queue.broker_session_error`, a short time limit: an ended session gets `HX-Redirect`, a broker that does not answer is the part's one line and nothing else is asked); then the chat's own events (at most 2,000, read from the start, the runner's pages) give the job ids written in the texts of its tool calls and their results, newest first, at most 20; then the scheduler's `queue.job` for each, with a short time limit and a total one. Only a job whose record says it was submitted by the assistant is listed; an unknown id or another submitter's job is left out without a word, a failure of one job is its row.
- The chat's document (`chat.document`): the Markdown file the assistant keeps for the chat, whose marks name questions and figures (`document_parts`, `document_model`): the questions verbatim from the chat's log, each figure with its number, chart, files and query (`<name>.query.json`, read as one piece of at most 256 KiB, or the queue's record of its job), the text between them through `prose`. A sandbox from before it answers `bad_request`, and the chat is shown as one without a document. `GET /chat/<id>/document?version=N`: the document again once it has another version than the one shown (204 while it has not), asked by the page whenever a turn has ended; a page without a document asks without `version` and is loaded again (`HX-Refresh`) once there is one. `POST /chat/<id>/document/restore` (`version`): an earlier version put back as a new one (`chat.document_restore`; the runner refuses it while a turn runs). `GET /chat/<id>/query/<job id>`: the query of a figure whose data came from the queue (`queue.job`, on the bound of the queries; only a job the assistant submitted), asked when the figure's Query is opened. An event `document` of the conversation is a line per figure added or updated, which `app.js` turns into a link to the figure with its number.
- `GET /chat/<id>/totals`: the right column's turn totals of the chat (`totals_model`): the number of turns that ended, their time and their cost as the backend reported them, added up from the chat's "end" events read from the start (at most 2,000; a field that is missing or odd counts as not reported, never as an error), the Cost including the generated title's cost (a `title` event's, not a turn) with a note saying so. A part the page asks once it has loaded and again whenever `app.js` sees a new end of a turn come into the conversation, on a bound of its own (`Limits.chat_query_workers` places; a full one answers the placeholder, which asks again five seconds later); the broker is asked first, as for the queries.
- `GET /chat/<id>/export`: the whole chat as one JSON document, an attachment `chat-<id>.json` under `Content-Security-Policy: sandbox` (`chat_export`): the chat's entry of `chat.list` and `hello`'s back end, every event from the start, the back end's own transcript (`chat.transcript`), bounded by `Limits.chat_export_events`, `chat_export_bytes` and `chat_export_seconds`, a `stopped` sentence when a bound or a failure ended it. The broker is asked every time (never believed from before) in a worker of the window's bound, then the document is written in workers while it is sent, on one of the downloads' places.
- `<name>` in the file routes below is a path of the runner's rule, each part quoted and `/` between them (the routes take the rest of the address, which Starlette has decoded, `%2F` included, and check it whole: an encoded `..` or an empty part is not found and nothing is sent). `GET /chat/<id>/file/<name>`: the file streamed from `chat.file` pieces as an attachment (`application/octet-stream`, the last part of the name reduced as `results.download_name` does, `Content-Security-Policy: sandbox` besides the guard's headers), its length the size the first piece gave, every later piece checked against it (a file that changes size ends the answer without sending more than announced), at most 1 GiB, two at a time, every piece but the last a whole piece, within 30 minutes. `GET /chat/<id>/image/<name>`: the whole file (at most 8 MiB, read within 30 seconds) served inline only when its first bytes are a PNG or JPEG signature, with the type of that signature, never of the name; anything else is not found. `GET /chat/<id>/spec/<name>` (a name ending in `.vl.json`): the whole file (at most 2 MiB, on the images' bound and time limit) checked by `vlspec` and sent as `application/json` written by Python, or its refusal's reason with 422; the plot card draws it with Vega-Lite (`static/plots.js`), the image of its stem staying as the fallback. The web UI opens no file for either: the bytes come only through the socket.

Every route answers GET or POST only (a HEAD is 405); every POST passes the guard's origin and form-token rule. Standard library, anyio, FastAPI, Starlette and this package only.
"""

import collections
import csv
import html
import io
import json
import logging
import os
import re
import threading
import time
import urllib.parse

import anyio
from fastapi import Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse
from starlette.responses import Response

from social_data_pipeline.control import client
from social_data_pipeline.webui import actions, assistant, chat_export, kept, prose, queue, reach, results, statements, vlspec, words
from social_data_pipeline.webui.calls import BUSY_GATE, Gate, call_broker
from social_data_pipeline.webui.scheduler import SchedulerUnavailable

log = logging.getLogger("social_data_pipeline.webui")

CHAT_PAGES = (("chat:list", "Chats", "/chat"),)
# Whether the assistant can submit to the query queue, as `hello` says (the queue's line under "Data in reach").
QUEUE_ON = "Queue · long queries, after approval"
QUEUE_OFF = "Queue · not attached"
# The names the page gives the databases `hello` lists; any other name is shown as it is.
DATABASE_NAMES = {"postgres": "PostgreSQL", "mongo": "MongoDB", "starrocks": "StarRocks"}
# The names of the scheduler's back ends, as a job's record says them.
BACKEND_DATABASES = {"postgres": "PostgreSQL", "mongodb": "MongoDB", "starrocks": "StarRocks"}
# A tool name of the form `mcp__<server>__<tool>` (a tool of an MCP server, as Claude Code names it), shown as "<server> · <tool>".
MCP_TOOL = re.compile(r"mcp__([A-Za-z0-9.-][A-Za-z0-9_.-]*?)__([A-Za-z0-9_.-]+)")
# The glyph of a file of the chat by its name's ending (the mock-up's), any other file the last one.
FILE_GLYPHS = (((".png", ".jpg", ".jpeg", ".svg"), "▨"), ((".csv", ".parquet", ".json", ".jsonl", ".tsv", ".xlsx"), "▦"))
OTHER_GLYPH = "◧"
EVENTS_PAGE = 200
POLL = "load delay:2s"
NOW = "load"
RETRY = "load delay:5s"
OFFSET_PATTERN = r"[0-9]{1,7}"
EVENT_TEXT_MAX = 64 * 1024
TOOL_NAME = re.compile(r"[A-Za-z0-9_.-]{1,80}")
IMAGE_SUFFIXES = (".png", ".jpg", ".jpeg")
SIGNATURES = ((b"\x89PNG\r\n\x1a\n", "image/png"), (b"\xff\xd8\xff", "image/jpeg"))
SANDBOX_POLICY = "sandbox"
NOT_FOUND = "Not found.\n"
BUSY = "The web UI is busy with other requests to the chat: try again in a moment."
DOWNLOADS_BUSY = "The web UI already sends two of the chat's files: try again when one has ended."
EXPORTS_BUSY = "The web UI already sends two of the chat's files or exports: try again when one has ended."
TOO_LARGE = "The file is larger than 1 GiB, the most the web UI sends: copy it from the chat's work folder on this machine (.sdp/chat/work)."
TEXT_REFUSED = "The question was not sent: it must be 1 to 32,000 characters. It is kept in the box."
TITLE_REFUSED = "The title was not saved: it must be 1 to 80 characters on one line. The old title is kept."
FORM_REFUSED = "The request was not taken: a field of the form was refused. Nothing was sent to the chat."
NOT_UNDERSTOOD_EVENT = "An event this page does not understand (nothing of it is shown)."
TOO_LONG_EVENT = "This event is too long to show together with the ones above (a page of events shows at most 100,000 pieces of text and blocks)."
FOLLOWING_EVENT = "One more event follows here: continue from the event above to see it."
SHOWN_CUT = "This event is cut here: it is too long to show whole."
# The field holding an event's text, which is cut when the event alone is too long to show.
TEXT_FIELDS = {"user": "text", "text": "text", "tool": "input", "tool_result": "text", "error": "message"}
# The most events one view of a chat appends; then it offers to continue from there in a fresh view.
VIEW_EVENTS_MAX = 2000
COST_MAX = 10 ** 9
# The plot card's buttons (`file_buttons`): the label of an image's own download by its ending, and the files of the chat's list with the same stem as the image whose ending (lower-cased) is one of these.
IMAGE_LABELS = {".png": "PNG", ".jpg": "JPEG", ".jpeg": "JPEG"}
DATA_ENDINGS = ((".csv", "Data (CSV)"), (".tsv", "Data (TSV)"), (".parquet", "Data (Parquet)"), (".json", "Data (JSON)"))
CODE_ENDING = ".py"
# A chart spec of Vega-Lite (`vlspec`), drawn in the plot card by `static/plots.js` from `GET /chat/<id>/spec/<name>`.
SPEC_ENDING = ".vl.json"
SPEC_LABEL = "Spec (JSON)"
# The queries a figure's script ran, as the sandbox records them beside its other files: an ending of its own, never the data's.
RECORD_ENDING = ".query.json"
TABLE_ENDING = ".csv"
# The table view: the bytes read (one piece), the rows under the header row and the columns shown.
TABLE_BYTES = 256 * 1024
TABLE_ROWS_MAX = 500
TABLE_COLUMNS_MAX = 50
TABLE_NOT_CSV = "This file cannot be shown as a table: it is not CSV text. Download it instead."
TABLE_EMPTY = "The file is empty."
# The right column's queries: a job id of the scheduler's form inside a text, not part of a longer word.
JOB_ID_IN_TEXT = re.compile(rf"(?<![A-Za-z0-9_])(?:{actions.JOB_ID_PATTERN})(?![A-Za-z0-9_])")
QUERIES_MAX = 20
QUERY_EVENTS_MAX = 2000
# The time limit of each call of the part, and of the whole part (looked at before each call).
QUERY_SECONDS = 5
QUERIES_SECONDS = 30
QUERIES_POLL = "every 60s"
QUERIES_NONE = "No query of this chat is in the queue."
QUERIES_NO_QUEUE = "The query queue is not set up for the web UI."
QUERIES_DETACHED = "The query queue is not attached to the chat's sandbox."
QUERIES_SEARCHED = "Only the first 2,000 events of this chat were searched for queries."
QUERIES_LATE = "Not every query was looked up in time."
QUERY_NOT_READ = "could not be read"
# A job's dot and words by its phase, and in the history by its record's status.
QUERY_PHASES = {"pending": ("warn", "waiting for approval"), "approved": ("run", "approved, waiting to start"), "running": ("run", "running")}
QUERY_ENDS = {"done": ("ok", "finished"), "failed": ("bad", "failed"), "rejected": ("bad", "rejected"), "cancelled": ("bad", "cancelled")}
QUERY_ENDED = ("", "ended")
# The right column's turn totals (`turn_totals`, `totals_model`): the chat's events read from the start, at most TOTALS_EVENTS_MAX in pages of EVENTS_PAGE within TOTALS_SECONDS; one turn's duration counts up to DURATION_MS_MAX.
TOTALS_EVENTS_MAX = 2000
TOTALS_SECONDS = 20
DURATION_MS_MAX = 10 ** 12
# The part's trigger: asked once the page has loaded, again whenever a new end of a turn came into the conversation (app.js), and five seconds later when its bound was full.
TOTALS_ASK = "load, sdp-turn-ended from:body"
TOTALS_AGAIN = "sdp-turn-ended from:body"
TOTALS_RETRY = "load delay:5s, sdp-turn-ended from:body"
TOTALS_NONE = "No turn of this chat has ended yet."
TOTALS_SEARCHED = "Added up from the first 2,000 events of this chat."
TOTALS_LATE = "Not every event could be read in time: these are the totals of the events read."
# The names the page gives the back ends `hello` names; any other name is shown as it is.
BACKEND_NAMES = {"agents": "Chat", "claude-code": "Claude Code", "openai-compatible": "OpenAI-compatible"}
EVENT_FIELDS = {
    "user": {"text"}, "text": {"text"}, "tool": {"name", "input"}, "tool_result": {"text", "is_error"},
    "file": {"name", "size"}, "end": {"is_error", "cost_usd", "duration_ms", "turns"}, "error": {"message"},
    "title": {"text", "cost_usd"}, "document": {"version", "added", "updated", "text", "restored"},
}
# A generated title's event (`title {text, cost_usd}`): its text as `chat.rename` takes one, its cost null or a number from 0 to the runner's bound (`runner.TITLE_COST_MAX`).
TITLE_COST_MAX = 1000
TITLE_COST_NOTE = " (includes the title)"
# The chat's document (`document_parts`, `document_model`). Its marks: a line that is, once trimmed, exactly one of these; every other line is text. A question's mark without a number is one the runner could not place.
QUESTION_MARK = re.compile(r"\{\{question(?: (?P<n>[0-9]{1,7})|: .*)?\}\}")
FIGURE_MARK = re.compile(rf"\{{\{{figure (?P<name>[A-Za-z0-9._/-]+)(?: (?P<job>{actions.JOB_ID_PATTERN}))?(?:: (?P<title>.*))?\}}\}}")
FIGURES_MAX = 100
# The most characters of questions and queries one document draws: a mark can name the same long question many times.
DOCUMENT_TEXT_MAX = 1024 * 1024
RECORD_BYTES = 256 * 1024
RECORD_QUERIES_MAX = 20
RECORD_SECONDS_MAX = 10 ** 9
# The time limit of reading the figures' records for one drawing of the document, looked at before each.
RECORDS_SECONDS = 10
DOCUMENT_CUT = "The document is cut here: it is too long to show whole."
DOCUMENT_UNREAD = "The document could not be read. Reload the page to try again."
DOCUMENT_STALE = "The document could not be read again. Reload the page."
FIGURE_FILES_UNREAD = "The chat's files could not be read."
FIGURE_FILES_MISSING = "Files not found."
FIGURE_CHART_MISSING = "No image or chart to show."
QUERY_NOT_RECORDED = "Query not recorded"
QUERY_NOT_SHOWN = "Query could not be read"
JOB_NOT_FOUND = "The queue holds no such query of the chat's assistant."
JOB_NOT_READ = "The query could not be read from the queue."
JOB_TOO_LONG = "The query is too long to show here: open it in the Queue."


def _not_found():
    return PlainTextResponse(NOT_FOUND, status_code=404)


def _text(value, most=EVENT_TEXT_MAX):
    if not assistant.is_text(value, most):
        raise ValueError("not text")
    return value


def _optional_whole(value):
    if value is not None and not assistant.is_whole(value):
        raise ValueError("not a count")
    return value


def file_href(chat_id, name, route="file"):
    """The address of a file of a chat whose name follows the runner's rule (checked by the caller): each part of its path quoted, `/` between them."""
    return f"/chat/{chat_id}/{route}/" + "/".join(urllib.parse.quote(part, safe="") for part in name.split("/"))


def stems_of(names):
    """{stem: {lower-cased ending: name}} of the names of a chat's files as `chat.files` listed them (each already of the runner's rule), the first name in sorted order kept for each ending: what the plot card's buttons are made from."""
    index = {}
    for name in sorted(names):
        stem, ending = split_name(name)
        index.setdefault(stem, {}).setdefault(ending, name)
    return index


def split_name(name):
    """(stem, lower-cased ending) of a file's name; a chart spec's ending is the whole `.vl.json`, a query record's the whole `.query.json`."""
    for whole in (SPEC_ENDING, RECORD_ENDING):
        if name.lower().endswith(whole):
            return name[:-len(whole)], whole
    stem, ending = os.path.splitext(name)
    return stem, ending.lower()


def spec_href(chat_id, name, stems):
    """The address of the chart spec a file's card draws, or None. An image's card draws the `.vl.json` of its stem when the chat's list holds one; a `.vl.json`'s own card draws it only when the list holds no image of its stem (that image's card draws it), or when the list could not be read."""
    stem, ending = split_name(name)
    same = (stems or {}).get(stem, {})
    if ending in IMAGE_LABELS:
        return file_href(chat_id, same[SPEC_ENDING], "spec") if SPEC_ENDING in same else None
    if ending == SPEC_ENDING and not any(found in same for found in IMAGE_LABELS):
        return file_href(chat_id, name, "spec")
    return None


def file_buttons(chat_id, name, stems):
    """The buttons of a file's card, [{"label", "href"}], for a name of the runner's rule. An image: its own download ("PNG"), then the files of `stems` (the chat's list, `stems_of`; None when it could not be read) with the same stem: the data ("Data (CSV)", by its ending), the chart's spec ("Spec (JSON)", `.vl.json`), the code ("Code", `.py`) and "Table view" of the `.csv`. A chart spec: "Spec (JSON)". Any other file: "Download", and "Table view" when it is a `.csv` itself. No other name becomes a link."""
    stem, ending = split_name(name)
    if ending == SPEC_ENDING:
        return [{"label": SPEC_LABEL, "href": file_href(chat_id, name)}]
    if ending not in IMAGE_LABELS:
        buttons = [{"label": "Download", "href": file_href(chat_id, name)}]
        if ending == TABLE_ENDING:
            buttons.append({"label": "Table view", "href": file_href(chat_id, name, "table")})
        return buttons
    return [{"label": IMAGE_LABELS[ending], "href": file_href(chat_id, name)}] + stem_buttons(chat_id, (stems or {}).get(stem, {}))


def stem_buttons(chat_id, same):
    """The buttons of the files of one stem besides its image, from `same` ({ending: name}, of `stems_of`): the data, the chart's spec, the code and the table view."""
    buttons = [{"label": label, "href": file_href(chat_id, same[found])} for found, label in DATA_ENDINGS if found in same]
    if SPEC_ENDING in same:
        buttons.append({"label": SPEC_LABEL, "href": file_href(chat_id, same[SPEC_ENDING])})
    if CODE_ENDING in same:
        buttons.append({"label": "Code", "href": file_href(chat_id, same[CODE_ENDING])})
    if TABLE_ENDING in same:
        buttons.append({"label": "Table view", "href": file_href(chat_id, same[TABLE_ENDING], "table")})
    return buttons


def event_model(event, chat_id, stems=None):
    """What the page shows of one event of the runner: a dict with `kind` (the event's type, or `unknown` for any event of another type or shape, of which nothing is shown). `stems` (`stems_of` the chat's files, or None) gives a file's card its buttons."""
    try:
        kind = event.get("type") if isinstance(event, dict) else None
        if not isinstance(kind, str) or kind not in EVENT_FIELDS or set(event) != EVENT_FIELDS[kind] | {"n", "t", "type"}:
            raise ValueError("not an event")
        if not assistant.is_whole(event["n"], 0, assistant.OFFSET_MAX) or not (event["t"] is None or assistant.is_time(event["t"])):
            raise ValueError("not an event")
        if kind == "user":
            return {"kind": kind, "parts": statements.visible(_text(event["text"]))[0]}
        if kind == "text":
            found, was_cut = prose.blocks(_text(event["text"]))
            return {"kind": kind, "blocks": found, "cut": was_cut}
        if kind == "tool":
            name = _text(event["name"], 200)
            shown = name if TOOL_NAME.fullmatch(name) else None
            server = MCP_TOOL.fullmatch(shown) if shown else None
            return {"kind": kind, "name": shown, "server": server.group(1) if server else None, "tool": server.group(2) if server else None, "input": statements.visible(_text(event["input"]))[0]}
        if kind == "tool_result":
            if not isinstance(event["is_error"], bool):
                raise ValueError("not a flag")
            return {"kind": kind, "parts": statements.visible(_text(event["text"]))[0], "is_error": event["is_error"]}
        if kind == "file":
            name = _text(event["name"], 1024)
            if not assistant.is_whole(event["size"]):
                raise ValueError("not a size")
            usable = assistant.is_file_name(name)
            return {"kind": kind, "name": statements.visible(name)[0], "size": queue.size_text(event["size"]), "href": file_href(chat_id, name) if usable else None, "image": file_href(chat_id, name, "image") if usable and name.lower().endswith(IMAGE_SUFFIXES) else None, "buttons": file_buttons(chat_id, name, stems) if usable else [], "spec": spec_href(chat_id, name, stems) if usable else None}
        if kind == "title":
            # Drawn as nothing in the conversation: the chat list and the title's field show it (`last_title`), the turn totals add up its cost.
            text, cost = event["text"], event["cost_usd"]
            if not (isinstance(text, str) and 1 <= len(text) <= assistant.TITLE_MAX and assistant.is_text(text, assistant.TITLE_MAX)) or not (cost is None or assistant.is_number(cost, 0, TITLE_COST_MAX)):
                raise ValueError("not a title")
            return {"kind": kind}
        if kind == "document":
            if not assistant.is_change(event):
                raise ValueError("not a change of the document")
            if event["restored"] is not None:
                return {"kind": kind, "figures": [], "line": f"Version {event['restored']} restored"}
            figures = [{"name": name, "done": done} for done in ("added", "updated") for name in event[done]]
            return {"kind": kind, "figures": figures, "line": None if figures else "Document updated"}
        if kind == "end":
            cost, duration, turns = event["cost_usd"], _optional_whole(event["duration_ms"]), _optional_whole(event["turns"])
            # The cost is checked for its shape (an end of another shape is not understood) but not shown here: the turn totals of the right column add it up.
            if not isinstance(event["is_error"], bool) or (cost is not None and (isinstance(cost, bool) or not isinstance(cost, (int, float)))):
                raise ValueError("not an end")
            return {"kind": kind, "is_error": event["is_error"], "seconds": f"{duration / 1000:.1f}" if duration is not None and duration < 10 ** 12 else None, "turns": turns if turns is not None and turns < 10 ** 6 else None}
        return {"kind": kind, "parts": statements.visible(_text(event["message"]))[0]}
    except Exception:
        # Any failure in modelling one event (a number no float holds included) is that event's line, never an error of the page.
        return {"kind": "unknown", "line": NOT_UNDERSTOOD_EVENT}


def count_units(value):
    """The units of one page's budget a model holds: every run of `statements.visible` (a pair of a flag and a text), every block, item and other object or list, walked without recursion."""
    count, todo = 0, [value]
    while todo:
        item = todo.pop()
        if isinstance(item, tuple) and len(item) == 2 and isinstance(item[0], bool) and isinstance(item[1], str):
            count += 1
        elif isinstance(item, dict):
            count += 1
            todo.extend(item.values())
        elif isinstance(item, (list, tuple)):
            count += 1
            todo.extend(item)
    return count


def fitted(event, chat_id, units_max, stems=None):
    """(the model of one event and its units) within `units_max`: an event whose model alone is larger is modelled again from the first half of its text, and again, until it fits, and is marked as cut, so that every event can be shown in a page of its own."""
    model = event_model(event, chat_id, stems)
    units = count_units(model)
    field = TEXT_FIELDS.get(model["kind"])
    if units <= units_max or field is None:
        return model, units
    length = len(event[field])
    while units > units_max and length:
        length //= 2
        model = event_model({**event, field: event[field][:length]}, chat_id, stems)
        units = count_units(model)
    model["shown_cut"] = SHOWN_CUT
    return model, units


def events_model(events, chat_id, units_max, offset, stems=None):
    """(the models of one page of events from `offset` on, the units they hold), at most `units_max` (`count_units`). The first event of a page is always shown, cut when it alone is too long (`fitted`); once the next event would pass the budget, it is the line TOO_LONG_EVENT with a link to a view that starts at it (`/chat/<id>?from=<its offset>`, made from `offset` and its place on the page only), and every later event of the page the line FOLLOWING_EVENT."""
    models, used, full = [], 0, False
    for index, event in enumerate(events):
        if not full:
            model, units = fitted(event, chat_id, units_max, stems) if not models else (event_model(event, chat_id, stems), None)
            units = count_units(model) if units is None else units
            if not models or used + units <= units_max:
                models.append(model)
                used += units
                continue
            full = True
            models.append({"kind": "skipped", "line": TOO_LONG_EVENT, "href": f"/chat/{chat_id}?from={offset + index}"})
            continue
        models.append({"kind": "skipped", "line": FOLLOWING_EVENT, "href": None})
    return models, used


def last_title(events):
    """The last generated title among `events` (raw) that `event_model` reads, as the page draws it, or None: {"parts": its runs of `statements.visible` for the chat list's label, "shown": `statements.shown_text` of it for the title's field, as the page's `title_saved`}."""
    found = None
    for event in events:
        if isinstance(event, dict) and event.get("type") == "title" and event_model(event, None)["kind"] == "title":
            found = event["text"]
    return None if found is None else {"parts": statements.visible(found)[0], "shown": statements.shown_text(found)}


def _ask(function):
    """One call of the runner, in the calling worker: ("ok", result) or ("error", the error). An exception of any other kind is an answer this page does not understand."""
    try:
        return "ok", function()
    except client.BrokerError as error:
        return "error", error
    except Exception as error:
        log.error("a call of the chat's runner failed (%s)", type(error).__name__)
        return "error", assistant.NotUnderstood()


def _status_of(error):
    code = getattr(error, "code", None)
    if code == "not_found":
        return 404
    return 503 if code in ("unreachable", "not_understood", "unavailable", "internal") else 409


def glyph_of(name):
    """The glyph shown before a file of the chat, by its name's ending."""
    lowered = name.lower()
    return next((glyph for endings, glyph in FILE_GLYPHS if lowered.endswith(endings)), OTHER_GLYPH)


def chat_rows(chats, current=None):
    """The chat list of the left column from the entries of `chat.list`: its id (checked by `assistant`, unique; the label's element id `chat-label-<id>`, which an events part replaces out of band when a generated title came), the address, the title's runs, whether a turn runs and whether it is the open chat `current`."""
    return [{"id": chat["id"], "href": f"/chat/{chat['id']}", "title": statements.visible(chat["title"])[0], "running": chat["running"], "on": chat["id"] == current} for chat in chats]


def hello_model(hello):
    """What the side columns show of an answer of `hello`: the back end, the names of the databases the chat reads, whether the queue is attached and its line, the models a chat may be given and whether one is chosen (`choosable`: the back end has a default of its own besides the list, as Claude Code has; an OpenAI-compatible back end has one model, shown and not chosen)."""
    models = list(hello.get("models", []))
    default = hello.get("model_default")
    return {"backend": hello["backend"], "backend_name": BACKEND_NAMES.get(hello["backend"], hello["backend"]), "databases": [DATABASE_NAMES.get(name, name) for name in hello["databases"]], "queue": hello["queue"], "queue_line": QUEUE_ON if hello["queue"] else QUEUE_OFF, "models": models, "model_default": default, "choosable": hello["backend"] == "agents" or (bool(models) and default is None)}


def model_field(form):
    """The model a form posted (`model`): absent (`assistant.KEEP`), "" for the back end's default (None), or a name of the runner's model rule; any other value is None from `ok`. Returns (ok, value)."""
    if "model" not in form:
        return True, assistant.KEEP
    value = form["model"]
    if value == "":
        return True, None
    return assistant.is_model(value), value


def events_href(chat_id, offset, start):
    return f"/chat/{chat_id}/events?offset={offset}&from={start}"


def next_of(chat_id, start, offset, events, running):
    """`{"trigger", "next_href", "continue_href"}` after a page of events up to `offset` of a view that started at `start`: the next request (every 2 seconds while a turn runs, at once after events came), none once the turn has ended and nothing more came, and none but a link to continue in a fresh view once the view has shown VIEW_EVENTS_MAX events."""
    if offset - start >= VIEW_EVENTS_MAX:
        return {"trigger": None, "next_href": None, "continue_href": f"/chat/{chat_id}?from={offset}"}
    trigger = POLL if running else NOW if events else None
    return {"trigger": trigger, "next_href": events_href(chat_id, offset, start) if trigger else None, "continue_href": None}


def whole_in_bounds(text, high=assistant.OFFSET_MAX):
    """The number a query value writes (ASCII digits only), or None."""
    if not isinstance(text, str) or not re.fullmatch(OFFSET_PATTERN, text) or int(text) > high:
        return None
    return int(text)


def table_model(data, size, end, units_max):
    """What the table view shows of the first bytes `data` of a file of `size` bytes (`end`: they are all of it): {"header", "body": rows of cells, each the runs of `statements.visible`; "notes": what was left out; "line": the sentence instead of a table, or None}. The bytes are cut after their last line break when the file goes on, decoded as UTF-8 with errors replaced and parsed by `csv` (strict); a NUL, a parse error (but at the cut, after rows were read) or a field over `csv`'s limit is TABLE_NOT_CSV. At most TABLE_ROWS_MAX rows under the header row, TABLE_COLUMNS_MAX columns, and the rows whose cells fit in `units_max` (`count_units`; the first row always)."""
    model = {"header": [], "body": [], "notes": [], "line": None}
    cut = not end or len(data) < size
    if cut:
        last = data.rfind(b"\n")
        data = data[:last + 1] if last >= 0 else data
    text = data.decode("utf-8", errors="replace")
    if "\x00" in text:
        model["line"] = TABLE_NOT_CSV
        return model
    rows, used, more, wide = [], 0, False, False
    try:
        for row in csv.reader(io.StringIO(text, newline=""), strict=True):
            if len(rows) > TABLE_ROWS_MAX:
                more = True
                break
            wide = wide or len(row) > TABLE_COLUMNS_MAX
            cells = [statements.visible(cell)[0] for cell in row[:TABLE_COLUMNS_MAX]]
            units = count_units(cells)
            if rows and used + units > units_max:
                more = True
                break
            rows.append(cells)
            used += units
    except csv.Error:
        if not (cut and rows):
            model["line"] = TABLE_NOT_CSV
            return model
    if not rows:
        model["line"] = TABLE_EMPTY
        return model
    model["header"], model["body"] = rows[0], rows[1:]
    if cut:
        model["notes"].append(f"The file is {queue.size_text(size)}: only its first {queue.size_text(len(data))} are read here.")
    if more:
        model["notes"].append(f"The first {len(rows) - 1:,} rows under the header are shown.")
    if wide:
        model["notes"].append(f"The first {TABLE_COLUMNS_MAX} columns are shown: some rows have more.")
    return model


def document_parts(text):
    """The document's text as an ordered list of its parts: ("question", its number, or None for a mark the runner could not place), ("figure", {"name", "job", "title"}) and ("text", the lines between two marks, never blank alone). A figure's mark whose name is not one of the runner's rule is text."""
    parts, lines = [], []

    def close():
        if any(line.strip() for line in lines):
            parts.append(("text", "\n".join(lines)))
        lines.clear()

    for line in text.split("\n"):
        question = QUESTION_MARK.fullmatch(line.strip())
        figure = None if question else FIGURE_MARK.fullmatch(line.strip())
        if question:
            close()
            parts.append(("question", int(question["n"]) if question["n"] else None))
        elif figure and assistant.is_figure_name(figure["name"]):
            close()
            parts.append(("figure", {"name": figure["name"], "job": figure["job"], "title": (figure["title"] or "").strip()}))
        else:
            lines.append(line)
    close()
    return parts


def query_text(query):
    """A query as text: SQL as it is, a MongoDB query as indented JSON; ValueError for anything else, or for JSON that gets longer than a record may be."""
    if isinstance(query, str):
        return query
    if not isinstance(query, (dict, list)):
        raise ValueError("not a query")
    pieces, size = [], 0
    for piece in json.JSONEncoder(indent=2, ensure_ascii=False).iterencode(query):
        size += len(piece)
        if size > RECORD_BYTES:
            raise ValueError("too long")
        pieces.append(piece)
    return "".join(pieces)


def query_about(server, seconds, at, state=None):
    """The line over a query: where it ran, how long it took and when, each left out when not known."""
    parts = [server, state, duration_text(seconds * 1000) if seconds is not None else None, f"{queue.when(at)[:16]} UTC" if at is not None else None]
    return " · ".join(part for part in parts if part)


def query_record(data):
    """What the page shows of a `<name>.query.json` (its whole bytes): {"queries": [{"about", "parts"}], "more": how many more ran, "size": the characters of the queries}. Raises ValueError (or RecursionError, for JSON nested too deep) for anything but the shape the sandbox writes."""
    found = json.loads(data.decode("utf-8"))
    if not isinstance(found, dict) or set(found) != {"queries", "more"} or not assistant.is_whole(found["more"]) or not isinstance(found["queries"], list) or len(found["queries"]) > RECORD_QUERIES_MAX:
        raise ValueError("not a record")
    queries, size = [], 0
    for query in found["queries"]:
        if not isinstance(query, dict) or set(query) != {"server", "query", "seconds", "rows", "at"}:
            raise ValueError("not a query")
        server = query["server"]
        if not isinstance(server, str) or not assistant.NAME.fullmatch(server) or not assistant.is_number(query["seconds"], 0, RECORD_SECONDS_MAX) or not assistant.is_whole(query["rows"]) or not assistant.is_number(query["at"], 0, assistant.TIME_BOUND):
            raise ValueError("not a query")
        text = query_text(query["query"])
        size += len(text)
        if size > RECORD_BYTES:
            raise ValueError("too long")
        queries.append({"about": query_about(DATABASE_NAMES.get(server, server), query["seconds"], query["at"]), "parts": statements.visible(text)[0]})
    return {"queries": queries, "more": found["more"], "size": size}


def query_records(runner, chat_id, parts, stems, clock, units_max):
    """{a figure's name: its `query_record`, or None when it could not be read} for the document's figures whose `<name>.query.json` is among the chat's files, each one piece of the runner; a figure whose query is in the queue has none. The time RECORDS_SECONDS is looked at before each; all together are kept within one document's bounds (`units_max`, DOCUMENT_TEXT_MAX), one past them counting as unread."""
    deadline, records = clock() + RECORDS_SECONDS, {}
    units, room = units_max, DOCUMENT_TEXT_MAX
    for kind, figure in parts:
        if kind != "figure" or figure["job"] or figure["name"] in records or RECORD_ENDING not in (stems or {}).get(figure["name"], {}) or len(records) >= FIGURES_MAX:
            continue
        records[figure["name"]] = None
        if clock() > deadline:
            continue
        answer, value = _ask(lambda name=stems[figure["name"]][RECORD_ENDING]: runner.piece(chat_id, name, 0, RECORD_BYTES))
        if answer == "ok" and value[2]:
            try:
                record = query_record(value[0])
            except (ValueError, RecursionError):
                continue
            weight = count_units(record)
            if weight <= units and record["size"] <= room:
                records[figure["name"]] = record
                units, room = units - weight, room - record["size"]
    return records


def figure_model(number, figure, chat_id, stems, records, version):
    """What the document shows of one figure: its number and title, its image and chart spec, the buttons of its files, a line when they are missing, and its query: {"job", "href": the part that reads it from the queue}, a `query_record`, or {"line"}. The image's address carries the document's version, so that a browser takes a replaced image at once."""
    name = figure["name"]
    same = (stems or {}).get(name, {})
    image = next((same[ending] for ending in IMAGE_LABELS if ending in same), None)
    chart = image or same.get(SPEC_ENDING)
    line = FIGURE_FILES_UNREAD if stems is None else FIGURE_FILES_MISSING if not same else FIGURE_CHART_MISSING if chart is None else None
    buttons = file_buttons(chat_id, image, stems) if image else stem_buttons(chat_id, same)
    if ".svg" in same:
        buttons.append({"label": "SVG", "href": file_href(chat_id, same[".svg"])})
    if figure["job"]:
        query = {"job": figure["job"], "href": f"/chat/{chat_id}/query/{figure['job']}"}
    elif records.get(name) and records[name]["queries"]:
        query = records[name]
    else:
        query = {"line": (QUERY_NOT_SHOWN if name in records and records[name] is None else QUERY_NOT_RECORDED) + (": see Code." if CODE_ENDING in same else ".")}
    return {
        "kind": "figure", "number": number, "name": name, "title": statements.visible(figure["title"])[0], "line": line, "buttons": buttons, "query": query,
        "image": f"{file_href(chat_id, image, 'image')}?v={version or 0}" if image else None, "spec": spec_href(chat_id, chart, stems) if chart else None,
    }


def figures_text(names, numbers):
    """The figures `names` in words, by their numbers in the document shown ("Figure 2", "Figures 1 and 2"), one that is no longer in it by its name; more than three only counted."""
    if len(names) > 3:
        return f"{len(names)} figures"
    if all(name in numbers for name in names):
        said = [str(number) for number in sorted(numbers[name] for name in names)]
        return ("Figure " if len(said) == 1 else "Figures ") + " and ".join(filter(None, [", ".join(said[:-1]), said[-1]]))
    return ", ".join(f"Figure {numbers[name]}" if name in numbers else name for name in names)


def change_text(change, numbers):
    """What a version of the document changed, in words."""
    if change["restored"] is not None:
        return f"Version {change['restored']} restored"
    said = [f"{figures_text(change[done], numbers)} {done}" for done in ("added", "updated") if change[done]]
    return ", ".join(said) or ("Text changed" if change["text"] else "Saved")


def document_model(document, parts, chat_id, stems, records, units_max):
    """What the page shows of a chat's document (`Assistant.document`) from its `parts` (`document_parts`), the chat's files (`stems_of`, None when they could not be read) and the figures' records (`query_records`): {"sections", "version", "versions", "line"}. A section begins with a group of neighbouring questions (each its runs, None for one that is not found) and holds the items after them: figures, numbered by their order in the document, and texts (the blocks of `prose`); a document that starts with neither has a first section without a question. At most `units_max` units (`count_units`), FIGURES_MAX figures and DOCUMENT_TEXT_MAX characters of questions and queries: what is past them is left out and `line` says so; a query too long for what is left is said to be unread, its figure stays."""
    sections, numbers, version = [], {}, document["version"]
    units, room, figures, full = units_max, DOCUMENT_TEXT_MAX, 0, False
    for kind, value in parts:
        if kind == "question":
            text = document["questions"].get(value)
            made, size = [None if text is None else statements.visible(text)[0]], len(text or "")
        elif kind == "figure":
            figures += 1
            made, size = [figure_model(figures, value, chat_id, stems, records, version)], 0
            if "queries" in made[0]["query"]:
                size = made[0]["query"]["size"]
                if size > room or count_units(made) > units:
                    made, size = [figure_model(figures, value, chat_id, stems, {value["name"]: None}, version)], 0
        else:
            made, size = [{"kind": "text", "block": block} for block in prose.blocks(value)[0]], 0
        for item in made:
            weight = count_units(item)
            if weight > units or size > room or figures > FIGURES_MAX:
                full = True
                break
            units, room = units - weight, room - size
            if not sections or (kind == "question" and sections[-1]["items"]):
                sections.append({"questions": [], "items": []})
            sections[-1]["questions" if kind == "question" else "items"].append(item)
            if kind == "figure":
                numbers.setdefault(value["name"], figures)
        if full:
            break
    versions = [{"version": change["version"], "said": change_text(change, numbers), "shown": change["version"] == version} for change in document["versions"]]
    return {"sections": sections, "version": version, "versions": versions, "line": DOCUMENT_CUT if full or document["cut"] else None}


def job_query(job_id, answer, units_max):
    """What a figure's Query shows of the answer of `queue.job` for `job_id` (`call_broker`'s pair): {"job", "href": its page in the Queue, "queries": one `{"about", "parts"}`, "more": 0}, or {"job", "href", "line"}. Only a job the assistant submitted is shown."""
    kind, value = answer
    model = {"job": job_id, "href": queue.job_href(job_id)}
    row = query_row(job_id, answer)
    if row is None:
        return {"job": None, "href": None, "line": JOB_NOT_FOUND}
    try:
        if kind == "error":
            raise ValueError("no answer")
        _phase, record, _digest = queue._job_reply(value, job_id)
        text, backend = record.get("sql"), record.get("backend")
        if backend == "mongodb" and isinstance(text, str):
            try:
                text = query_text(json.loads(text))
            except (ValueError, RecursionError):
                # Not JSON, or too long once indented: shown as it was submitted.
                pass
        text = query_text(text)
    except (ValueError, RecursionError):
        return {**model, "line": JOB_NOT_READ}
    parts = statements.visible(text)[0] if len(text) <= RECORD_BYTES else []
    if len(text) > RECORD_BYTES or count_units(parts) > units_max:
        return {**model, "line": JOB_TOO_LONG}
    started, finished = (moment if assistant.is_number(moment, 0, assistant.TIME_BOUND) else None for moment in (record.get("started_at"), record.get("finished_at")))
    seconds = finished - started if started is not None and finished is not None and finished >= started else None
    return {**model, "queries": [{"about": query_about(BACKEND_DATABASES.get(backend) if isinstance(backend, str) else None, seconds, finished, row["state"]), "parts": parts}], "more": 0}


def job_ids_in(events, kept=None):
    """The job ids of the scheduler's form written in the texts of the tool calls (`input`) and their results (`text`) among `events` (raw, unchecked), as an ordered dict whose last key is the newest, at most QUERIES_MAX kept (`kept`, when given, is added to)."""
    kept = collections.OrderedDict() if kept is None else kept
    for event in events:
        if not isinstance(event, dict):
            continue
        kind = event.get("type")
        text = event.get("input") if kind == "tool" else event.get("text") if kind == "tool_result" else None
        if not isinstance(text, str):
            continue
        for match in JOB_ID_IN_TEXT.finditer(text):
            job_id = match.group(0)
            kept.pop(job_id, None)
            kept[job_id] = None
            if len(kept) > QUERIES_MAX:
                kept.popitem(last=False)
    return kept


def query_row(job_id, answer):
    """One row of the right column's queries from the answer of `queue.job` for `job_id` (`call_broker`'s pair), or None for a job to leave out: unknown to the scheduler, or not submitted by the assistant. A failure is a row that says so."""
    kind, value = answer
    row = {"id": job_id, "href": queue.job_href(job_id), "dot": "", "state": QUERY_NOT_READ}
    if kind == "error":
        return None if getattr(value, "code", None) == "not_found" else row
    try:
        phase, record, _digest = queue._job_reply(value, job_id)
    except ValueError:
        return row
    if not queue.assistant_label(record):
        return None
    status = record.get("status")
    row["dot"], row["state"] = QUERY_PHASES[phase] if phase in QUERY_PHASES else QUERY_ENDS.get(status, QUERY_ENDED) if isinstance(status, str) else QUERY_ENDED
    return row


def queries_model(runner, scheduler, chat_id, clock):
    """The right column's queries of the chat `chat_id`, asked in the calling worker once the broker has confirmed the session: {"line": one sentence instead of rows, or None; "rows"; "notes"}. The scheduler not given to the web UI is a line before anything is asked; then the chat's events from the start (at most QUERY_EVENTS_MAX, pages of the runner) give the job ids (`job_ids_in`), newest first, and the scheduler's `queue.job` (QUERY_SECONDS each) the rows (`query_row`). A scheduler that cannot be asked at all is the line; the total time QUERIES_SECONDS is looked at before each call."""
    deadline = clock() + QUERIES_SECONDS
    model = {"line": None, "rows": [], "notes": []}
    if not scheduler.available:
        model["line"] = QUERIES_NO_QUEUE
        return model
    kept, offset = collections.OrderedDict(), 0
    while True:
        asked = min(EVENTS_PAGE, QUERY_EVENTS_MAX - offset)
        kind, value = _ask(lambda: runner.events(chat_id, offset, asked))
        if kind == "error":
            model["line"] = words.chat_sentence(value)
            return model
        events, offset, _running = value
        job_ids_in(events, kept)
        if not events:
            break
        if offset >= QUERY_EVENTS_MAX:
            model["notes"].append(QUERIES_SEARCHED)
            break
        if clock() > deadline:
            model["notes"].append(QUERIES_LATE)
            break
    if not kept:
        model["line"] = QUERIES_NONE
        return model
    for job_id in reversed(kept):
        if clock() > deadline:
            model["notes"].append(QUERIES_LATE)
            break
        answer = call_broker(lambda: scheduler, lambda made, job_id=job_id: made.call("queue.job", {"job_id": job_id}, timeout=QUERY_SECONDS))
        if answer[0] == "error" and (isinstance(answer[1], SchedulerUnavailable) or getattr(answer[1], "code", None) == "unreachable"):
            model["line"] = QUERIES_NO_QUEUE if getattr(answer[1], "reason", None) == "no_settings" else f"The scheduler did not answer: {words.door_sentence(answer[1])}"
            model["rows"] = []
            return model
        row = query_row(job_id, answer)
        if row is not None:
            model["rows"].append(row)
    if not model["rows"] and not model["notes"]:
        model["line"] = QUERIES_NONE
    return model


def turn_totals(events, totals=None):
    """The turn totals of `events` (raw, unchecked; added to `totals` when given): {"turns": ends of a turn, "errors": those that ended with an error, "ms": their durations added up, "ms_missing": turns without a duration the page can use, "cost": their costs added up, the generated title's included, "cost_missing": turns without a cost, "unread": events of the type "end" that are not of its shape, "titles": title events whose cost was added, "titles_unread": events of the type "title" that are not of its shape}. An end counts only as `event_model` reads it; a duration counts only when whole and at most DURATION_MS_MAX, a cost only when a finite number from 0 to COST_MAX, so a NaN, a flag, a huge or a negative number is "not reported" and never an error. A title is no turn: its cost (when not null) is added, nothing else."""
    totals = {"turns": 0, "errors": 0, "ms": 0, "ms_missing": 0, "cost": 0.0, "cost_missing": 0, "unread": 0, "titles": 0, "titles_unread": 0} if totals is None else totals
    for event in events:
        if isinstance(event, dict) and event.get("type") == "title":
            if event_model(event, None)["kind"] != "title":
                totals["titles_unread"] += 1
            elif event["cost_usd"] is not None:
                totals["cost"] += event["cost_usd"]
                totals["titles"] += 1
            continue
        if not isinstance(event, dict) or event.get("type") != "end":
            continue
        if event_model(event, None)["kind"] != "end":
            totals["unread"] += 1
            continue
        totals["turns"] += 1
        totals["errors"] += event["is_error"] is True
        if assistant.is_whole(event["duration_ms"], 0, DURATION_MS_MAX):
            totals["ms"] += event["duration_ms"]
        else:
            totals["ms_missing"] += 1
        if assistant.is_number(event["cost_usd"], 0, COST_MAX):
            totals["cost"] += event["cost_usd"]
        else:
            totals["cost_missing"] += 1
    return totals


def duration_text(ms):
    """A duration of `ms` milliseconds in words: "8.4 s", "1 min 12 s", "3 h 05 min"."""
    seconds = ms / 1000
    if seconds < 60:
        return f"{seconds:.1f} s"
    whole = int(ms // 1000)
    if whole < 3600:
        return f"{whole // 60} min {whole % 60} s"
    return f"{whole // 3600:,} h {whole % 3600 // 60:02d} min"


def _missing(count):
    return f" (not reported for {count} turn{'' if count == 1 else 's'})" if count else ""


def totals_rows(totals):
    """The lines the right column shows of `turn_totals`: (label, text) pairs, or [] when no turn has ended. A title's cost added makes the Cost a sum even when no turn reported one, and the Cost then says it includes the title."""
    turns = totals["turns"]
    if not turns:
        return []
    errors = f", {totals['errors']} ended with an error" if totals["errors"] else ""
    timed = turns - totals["ms_missing"]
    costed = turns - totals["cost_missing"] + totals["titles"]
    return [
        ("Turns", f"{turns:,}{errors}"),
        ("Time", (duration_text(totals["ms"]) + _missing(totals["ms_missing"])) if timed else "not reported"),
        ("Cost", (f"{totals['cost']:.4f} USD" + _missing(totals["cost_missing"]) + (TITLE_COST_NOTE if totals["titles"] else "")) if costed else "not reported by the backend"),
    ]


def totals_model(runner, chat_id, clock):
    """The right column's turn totals of the chat `chat_id`, asked in the calling worker once the broker has confirmed the session: {"line": one sentence instead of the totals, or None; "rows": `totals_rows`; "notes"}. The chat's events are read from the start in pages of the runner, at most TOTALS_EVENTS_MAX, the total time TOTALS_SECONDS looked at before each page; a failure of the runner is the line."""
    deadline = clock() + TOTALS_SECONDS
    model = {"line": None, "rows": [], "notes": []}
    totals, offset = None, 0
    while True:
        asked = min(EVENTS_PAGE, TOTALS_EVENTS_MAX - offset)
        kind, value = _ask(lambda: runner.events(chat_id, offset, asked))
        if kind == "error":
            model["line"] = words.chat_sentence(value)
            return model
        events, offset, _running = value
        totals = turn_totals(events, totals)
        if not events:
            break
        if offset >= TOTALS_EVENTS_MAX:
            model["notes"].append(TOTALS_SEARCHED)
            break
        if clock() > deadline:
            model["notes"].append(TOTALS_LATE)
            break
    model["rows"] = totals_rows(totals)
    if not model["rows"]:
        model["line"] = TOTALS_NONE
    if totals["unread"]:
        model["notes"].append(f"{totals['unread']:,} end{'' if totals['unread'] == 1 else 's'} of a turn could not be read and {'is' if totals['unread'] == 1 else 'are'} not counted.")
    if totals["titles_unread"]:
        model["notes"].append(f"{totals['titles_unread']:,} title event{' could not be read and its' if totals['titles_unread'] == 1 else 's could not be read and their'} cost is not counted.")
    return model


class ChatFileStream(Response):
    """The answer that streams a chat's file from the runner's pieces: an attachment of type `application/octet-stream` named by the last part of its path, reduced, `Content-Length` the size the first piece gave. `fetch(offset)` (run in a worker) returns the next piece as `(data, size, end)` or raises; a piece whose size is not the one announced, a piece shorter than a whole piece before the end, the time limit passed on `clock` (`deadline`), or any error ends the answer at once, never past what was announced. `release()` is called when the answer ends, however it ends."""

    media_type = "application/octet-stream"

    def __init__(self, first, size, name, fetch, release, clock, deadline):
        super().__init__(content=None, status_code=200, headers={"content-disposition": f'attachment; filename="{results.download_name(name.rsplit("/", 1)[-1])}"', "content-length": str(size), "content-security-policy": SANDBOX_POLICY}, media_type=self.media_type)
        self.first, self.size, self.fetch, self.release, self.clock, self.deadline = first[:size], size, fetch, release, clock, deadline

    async def __call__(self, scope, receive, send):
        try:
            async with anyio.create_task_group() as group:

                async def watch():
                    while True:
                        if (await receive())["type"] == "http.disconnect":
                            group.cancel_scope.cancel()
                            return

                group.start_soon(watch)
                await send({"type": "http.response.start", "status": self.status_code, "headers": self.raw_headers})
                sent, data = 0, self.first
                while True:
                    data = data[:self.size - sent]
                    sent += len(data)
                    await send({"type": "http.response.body", "body": data, "more_body": sent < self.size})
                    if sent >= self.size:
                        break
                    if self.clock() > self.deadline:
                        raise OSError("the download took longer than its limit")
                    data, size, end = await anyio.to_thread.run_sync(self.fetch, sent)
                    if size != self.size or not data or (len(data) < assistant.PIECE_BYTES and sent + len(data) < self.size):
                        raise OSError("the file changed while it was sent, or a piece was short")
                group.cancel_scope.cancel()
        finally:
            self.release()


def install(api, ctx):
    """Add the Chat window's routes to `api`."""
    runner = ctx.assistant
    scheduler = ctx.scheduler
    gate = ctx.chat_gate
    limits = ctx.limits
    downloads = threading.BoundedSemaphore(limits.chat_download_workers)
    queries = Gate(limits.chat_query_workers)
    reach_gate = Gate(limits.chat_reach_workers)

    def frame(template, session, status=200, **context):
        return ctx.frame(template, "chat:list", session, status, **context)

    def refused(session, line, status, back):
        return frame("refused.html", session, status, title="Not done", line=line, field=None, back=back)

    async def checked_run(request, work, cached=True, page=None):
        """(session, the result of `work(session)` in a worker of the window's bound after the broker's yes, made into the answer by `page(session, result)` in that same worker when given, so that a page's model is built and rendered within the bound) or (None, the answer to give instead: the login, a busy or a refused page)."""
        session_id, session = ctx.current(request)
        if session is None:
            return None, ctx.to_login(request, clear_cookie=bool(session_id))

        def run():
            made = queue.broker_checked(ctx, session, work, cached)
            return made if page is None or queue.is_refused(made) else page(session, made)

        made = await gate.run(run)
        if made is BUSY_GATE:
            return None, frame("busy.html", session, 503, title="Chat", line=BUSY)
        if queue.is_refused(made):
            ending = queue.ended_session(ctx, request, session_id, made.error)
            return None, ending or frame("busy.html", session, 503, title="Chat", line=words.sentence(made.error))
        return session, made

    def shown(template, title, status=None):
        """The `page` of `checked_run` that renders `template` from a model (its `_status`, unless `status` is given)."""
        def page(session, model):
            code = model.pop("_status", 200)
            return frame(template, session, code if status is None else status, title=title, **model)

        return page

    # ── the chats ──

    def page_model(chat_id=None, **values):
        """Every field `chat.html` reads, for no chat open (`chat_id` None) or for one."""
        model = {"chat_id": chat_id, "chat_model": None, "failure": None, "hello": None, "hello_failure": None, "chats": None, "start": 0, "draft": "", "line": None, "text_max": assistant.TEXT_MAX, "events": [], "events_failure": None, "trigger": None, "next_href": None, "continue_href": None, "running": False, "files": None, "files_failure": None, "left_out": 0, "unlisted": 0, "more": False, "chat_title": None, "title_saved": "", "title_draft": None, "title_line": None, "queries_detached": QUERIES_DETACHED, "totals_trigger": TOTALS_ASK, "document": None, "document_asked": False, "document_line": None}
        model.update(values)
        return model

    def ask_hello(model):
        """Ask `hello` and put its answer, or the sentence of its failure, in `model` (the side columns only); returns the error or None."""
        kind, hello = _ask(runner.hello)
        if kind == "ok":
            model["hello"] = hello_model(hello)
            return None
        model["hello_failure"] = words.chat_sentence(hello)
        return hello

    def list_work(session):
        model = page_model()
        error = ask_hello(model)
        if error is not None and getattr(error, "code", None) == "unreachable":
            # The runner cannot be reached: the list is not asked for (the same wait again), the page says why in its middle.
            model["failure"] = model["hello_failure"]
            return model
        kind, chats = _ask(runner.chats)
        if kind == "error":
            model["failure"] = words.chat_sentence(chats)
            return model
        model["chats"] = chat_rows(chats)
        return model

    @api.get("/chat")
    async def chats_page(request: Request):
        return (await checked_run(request, list_work, page=shown("chat.html", "Chat")))[1]

    @api.get("/chat/reach")
    async def reach_part(request: Request):
        """The left column's "Data in reach" (`reach.read_reach`), a part the page asks once it has loaded when the browser keeps none, on a bound of its own (`Limits.chat_reach_workers`; a full bound answers 204 and the block on screen stays). `?fresh=1` (the refresh icon) reads the kept figures again."""
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        def ask_broker(verb, fields):
            return call_broker(lambda: ctx.broker(token=session.token, timeout=reach.CALL_SECONDS), lambda made: actions.call(made, verb, fields))

        ask = kept.Reader(session.kept, ask_broker, fresh=kept.wants_fresh(request), ends=kept.code_ends, marked_too=("source.size",))

        def work():
            made = reach.read_reach(lambda: queue.broker_session_error(ctx, session, timeout=reach.CALL_SECONDS), lambda: _ask(lambda: runner.hello(timeout=reach.CALL_SECONDS)), ask)
            session.kept.save()
            if isinstance(made, reach.ReachSessionEnded):
                return made
            return ctx.render("_chat_reach.html", reach=made, read_at=min(ask.times, default=time.time()), refresh_failed=ask.failed)

        made = await reach_gate.run(work)
        if made is BUSY_GATE:
            return Response(status_code=204)
        if isinstance(made, reach.ReachSessionEnded):
            return queue.ended_session(ctx, request, session_id, made.error)
        return made

    @api.post("/chat/new")
    async def new_chat(request: Request):
        form = request.scope.get("sdp.form") or {}
        ok, model = model_field(form)
        if set(form) - {"model"} or not ok:
            return _form_refused(request)
        session, made = await checked_run(request, lambda _session: _ask(lambda: runner.new(None if model is assistant.KEEP else model)), cached=False)
        if session is None:
            return made
        kind, value = made
        if kind == "error":
            return refused(session, words.chat_sentence(value), _status_of(value), ("/chat", "Back to the chats"))
        return RedirectResponse(f"/chat/{value}", status_code=303)

    def _form_refused(request):
        _session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request)
        return refused(session, FORM_REFUSED, 400, ("/chat", "Back to the chats"))

    # ── one chat ──

    def find(chat_id):
        """("ok", the chat's entry of `chat.list`, the list) or ("error", the error; `not_found` when it is not listed, the list or None when it could not be read)."""
        kind, chats = _ask(runner.chats)
        if kind == "error":
            return kind, chats, None
        found = next((chat for chat in chats if chat["id"] == chat_id), None)
        return ("ok", found, chats) if found is not None else ("error", client.BrokerError("not_found", "not listed"), chats)

    def drawn_document(chat_id, document, stems):
        """The model of a chat's document that `runner.document` gave, its figures' records read here."""
        parts = document_parts(document["text"])
        return document_model(document, parts, chat_id, stems, query_records(runner, chat_id, parts, stems, ctx.clock, limits.chat_units_max), limits.chat_units_max)

    def conversation_work(chat_id, draft="", line=None, start=0, title_draft=None, title_line=None, draft_model=assistant.KEEP):
        def work(session):
            model = page_model(chat_id, start=start, draft=draft, line=line, title_draft=title_draft, title_line=title_line)
            kind, chat, chats = find(chat_id)
            if chats is not None:
                model["chats"] = chat_rows(chats, chat_id)
            if kind == "error":
                if getattr(chat, "code", None) == "not_found" and session.last_chat == chat_id:
                    # The top bar's Chat tab no longer leads to a chat that is gone.
                    session.last_chat = None
                model.update(failure=words.chat_sentence(chat), _status=_status_of(chat))
                if getattr(chat, "code", None) == "unreachable":
                    # The runner cannot be reached: `hello` is not asked (the same wait again).
                    model["hello_failure"] = model["failure"]
                else:
                    ask_hello(model)
                return model
            # The top bar's Chat tab reopens this chat (`chat_id` passed `assistant.is_chat_id` in the route).
            session.last_chat = chat_id
            model["chat_title"] = statements.visible(chat["title"])[0] if chat["title"] else None
            # The title's field holds the title as the runner gave it, its invisible and direction characters written as their escapes (`statements.shown_text`: an attribute shows no markup, so they could not be marked), or what was typed when a save was refused, the same way.
            model["title_saved"] = statements.shown_text(chat["title"])
            if title_draft is not None:
                model["title_draft"] = statements.shown_text(title_draft)
            model["chat_model"] = chat["model"] if draft_model is assistant.KEEP else draft_model
            model["draft_choice"] = draft_model is not assistant.KEEP
            # The files first: the plot cards' buttons are made from their names.
            stems = None
            kind, value = _ask(lambda: runner.files(chat_id))
            if kind == "error":
                model["files_failure"] = words.chat_sentence(value)
            else:
                files, model["left_out"], model["unlisted"], model["more"] = value
                stems = stems_of(entry["name"] for entry in files)
                model["files"] = [{"name": statements.visible(entry["name"])[0], "size": queue.size_text(entry["size"]), "href": file_href(chat_id, entry["name"]), "table": file_href(chat_id, entry["name"], "table") if entry["name"].lower().endswith(TABLE_ENDING) else None, "glyph": glyph_of(entry["name"])} for entry in files]
            kind, value = _ask(lambda: runner.events(chat_id, start, EVENTS_PAGE))
            if kind == "error":
                model["events_failure"] = words.chat_sentence(value)
                model["running"] = chat["running"]
            else:
                events, offset, running = value
                model.update(events=events_model(events, chat_id, limits.chat_units_max, start, stems)[0], running=running, **next_of(chat_id, start, offset, events, running))
            kind, value = _ask(lambda: runner.document(chat_id))
            if kind == "error":
                model.update(document_asked=True, document_line=DOCUMENT_UNREAD)
            elif value is not None:
                model.update(document_asked=True, document=drawn_document(chat_id, value, stems) if value["text"] is not None else None)
            ask_hello(model)
            return model

        return work

    async def conversation(request, chat_id, draft="", line=None, status=None, cached=True, start=0, title_draft=None, title_line=None, draft_model=assistant.KEEP):
        return (await checked_run(request, conversation_work(chat_id, draft, line, start, title_draft, title_line, draft_model), cached, page=shown("chat.html", "Chat", status)))[1]

    @api.get("/chat/{chat_id}")
    async def chat_page(request: Request, chat_id: str):
        start_text = request.query_params.get("from")
        start = 0 if start_text is None else whole_in_bounds(start_text)
        if not assistant.is_chat_id(chat_id) or start is None:
            return _not_found()
        return await conversation(request, chat_id, start=start)

    @api.get("/chat/{chat_id}/events")
    async def events_part(request: Request, chat_id: str):
        offset = whole_in_bounds(request.query_params.get("offset"))
        start = whole_in_bounds(request.query_params.get("from", "0"))
        if not assistant.is_chat_id(chat_id) or offset is None or start is None or start > offset:
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        part = {"events": [], "line": None, "trigger": None, "next_href": None, "continue_href": None, "running": None, "chat_id": chat_id, "form_token": session.form_token, "title": None}
        left = VIEW_EVENTS_MAX - (offset - start)

        def work(_session):
            """The part, modelled and rendered in the worker that asked: the events of a page and their runs are bounded there."""
            if left <= 0:
                part.update(next_of(chat_id, start, offset, [], False))
                return ctx.render("_chat_events.html", **part)
            kind, value = _ask(lambda: runner.events(chat_id, offset, min(EVENTS_PAGE, left)))
            if kind == "error":
                part["line"] = words.chat_sentence(value)
            else:
                events, next_offset, running = value
                stems = None
                if any(isinstance(event, dict) and event.get("type") == "file" for event in events):
                    # A file came: the chat's list is asked once, for its card's buttons.
                    listed = _ask(lambda: runner.files(chat_id))
                    stems = stems_of(entry["name"] for entry in listed[1][0]) if listed[0] == "ok" else None
                part.update(events=events_model(events, chat_id, limits.chat_units_max, offset, stems)[0], running=running, title=last_title(events), **next_of(chat_id, start, next_offset, events, running))
            return ctx.render("_chat_events.html", **part)

        made = await gate.run(lambda: queue.broker_checked(ctx, session, work))
        if made is BUSY_GATE or queue.is_refused(made):
            ending = queue.ended_session(ctx, request, session_id, made.error) if made is not BUSY_GATE else None
            if ending is not None:
                return ending
            part.update(line=BUSY if made is BUSY_GATE else words.sentence(made.error), trigger=RETRY, next_href=events_href(chat_id, offset, start))
            return ctx.render("_chat_events.html", **part)
        return made

    @api.get("/chat/{chat_id}/document")
    async def document_part(request: Request, chat_id: str):
        """The chat's document, asked by the page whenever a turn has ended. `?version=N` is the version the page shows (0 for a document without one): nothing (204) while it is still the newest, else the document, which takes the place of the one shown. A page that shows no document asks without `version`. When the chat has got its first document, or has none any more, the answer makes the browser load the page again (`HX-Refresh`), whose layout is another. A document that cannot be read again leaves the one shown, with a line over it saying so."""
        shown_text = request.query_params.get("version")
        version = None if shown_text is None else whole_in_bounds(shown_text)
        if not assistant.is_chat_id(chat_id) or (shown_text is not None and version is None):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        def stale(line=DOCUMENT_STALE):
            if version is None:
                return Response(status_code=204)
            return HTMLResponse(html.escape(line), headers={"HX-Retarget": "#chat-document-line", "HX-Reswap": "innerHTML"})

        def work(_session):
            kind, value = _ask(lambda: runner.document(chat_id))
            if kind == "error":
                return stale()
            there = value is not None and value["text"] is not None
            if there != (version is not None):
                return Response(status_code=204, headers={"HX-Refresh": "true"})
            if not there or version == (value["version"] or 0):
                return Response(status_code=204)
            kind, chat, _chats = find(chat_id)
            if kind == "error":
                return stale()
            listed = _ask(lambda: runner.files(chat_id))
            stems = stems_of(entry["name"] for entry in listed[1][0]) if listed[0] == "ok" else None
            return ctx.render("_chat_document.html", chat_id=chat_id, form_token=session.form_token, chat_title=statements.visible(chat["title"])[0], document=drawn_document(chat_id, value, stems))

        made = await gate.run(lambda: queue.broker_checked(ctx, session, work))
        if made is BUSY_GATE:
            return stale()
        if queue.is_refused(made):
            return queue.ended_session(ctx, request, session_id, made.error) or stale(words.sentence(made.error))
        return made

    @api.post("/chat/{chat_id}/document/restore")
    async def restore_document(request: Request, chat_id: str):
        """Put back an earlier version of the document, as a new version: nothing is lost, so no page asks first. The runner refuses it while a turn runs."""
        form = request.scope.get("sdp.form", {})
        if not assistant.is_chat_id(chat_id):
            return _not_found()
        version = whole_in_bounds(form["version"]) if set(form) == {"version"} else None
        if version is None:
            return _form_refused(request)
        return await sent(request, chat_id, lambda: runner.document_restore(chat_id, version), f"/chat/{chat_id}")

    @api.get("/chat/{chat_id}/query/{job_id}")
    async def job_query_part(request: Request, chat_id: str, job_id: str):
        """The query of a figure whose data came from the queue, asked when the figure's Query is opened: the scheduler's record of the job, on the bound and time limit of the right column's queries."""
        if not assistant.is_chat_id(chat_id) or not actions.is_job_id(job_id):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        def work():
            error = queue.broker_session_error(ctx, session, timeout=QUERY_SECONDS)
            if error is not None:
                return error
            answer = call_broker(lambda: scheduler, lambda made: made.call("queue.job", {"job_id": job_id}, timeout=QUERY_SECONDS))
            return ctx.render("_chat_query.html", query=job_query(job_id, answer, limits.chat_units_max))

        made = await queries.run(work)
        if made is BUSY_GATE:
            return ctx.render("_chat_query.html", query={"job": None, "href": None, "line": BUSY})
        if isinstance(made, client.BrokerError):
            ending = queue.ended_session(ctx, request, session_id, made)
            return ending or ctx.render("_chat_query.html", query={"job": None, "href": None, "line": words.sentence(made)})
        return made

    @api.post("/chat/{chat_id}/send")
    async def send(request: Request, chat_id: str):
        form = request.scope.get("sdp.form", {})
        if not assistant.is_chat_id(chat_id):
            return _not_found()
        ok, model = model_field(form)
        if set(form) - {"model"} != {"text"} or not ok:
            return _form_refused(request)
        text = form["text"].replace("\r\n", "\n").replace("\r", "\n")
        if not 1 <= len(text) <= assistant.TEXT_MAX:
            return await conversation(request, chat_id, text, TEXT_REFUSED, 400, cached=False, draft_model=model)
        session, made = await checked_run(request, lambda _session: _ask(lambda: runner.send(chat_id, text, model)), cached=False)
        if session is None:
            return made
        kind, value = made
        if kind == "error":
            return await conversation(request, chat_id, text, words.chat_sentence(value), _status_of(value), draft_model=model)
        return RedirectResponse(f"/chat/{chat_id}", status_code=303)

    @api.post("/chat/{chat_id}/title")
    async def rename(request: Request, chat_id: str):
        """The title's form of "This chat": the title collapsed and bounded here first (a refused one is shown again in the field with its sentence, and the runner hears nothing), then `chat.rename` after the broker's yes; a refusal of the runner is shown the same way, a success leads back to the chat."""
        form = request.scope.get("sdp.form", {})
        if not assistant.is_chat_id(chat_id):
            return _not_found()
        if set(form) != {"title"}:
            return _form_refused(request)
        typed = form["title"]
        title = assistant.collapsed_title(typed)
        if title is None:
            return await conversation(request, chat_id, status=400, cached=False, title_draft=typed, title_line=TITLE_REFUSED)
        session, made = await checked_run(request, lambda _session: _ask(lambda: runner.rename(chat_id, title)), cached=False)
        if session is None:
            return made
        kind, value = made
        if kind == "error":
            return await conversation(request, chat_id, status=_status_of(value), title_draft=typed, title_line=words.chat_sentence(value))
        return RedirectResponse(f"/chat/{chat_id}", status_code=303)

    async def change(request, chat_id, function, done, succeeded=None):
        """Send one change of a chat and lead to `done`; `succeeded(session)` runs once the runner took it."""
        if not assistant.is_chat_id(chat_id):
            return _not_found()
        if request.scope.get("sdp.form"):
            return _form_refused(request)
        return await sent(request, chat_id, function, done, succeeded)

    async def sent(request, chat_id, function, done, succeeded=None):
        """The change of `change`, its form already read."""
        session, made = await checked_run(request, lambda _session: _ask(function), cached=False)
        if session is None:
            return made
        kind, value = made
        if kind == "error":
            return refused(session, words.chat_sentence(value), _status_of(value), (f"/chat/{chat_id}", "Back to the chat"))
        if succeeded is not None:
            succeeded(session)
        return RedirectResponse(done, status_code=303)

    @api.post("/chat/{chat_id}/stop")
    async def stop(request: Request, chat_id: str):
        return await change(request, chat_id, lambda: runner.stop(chat_id), f"/chat/{chat_id}")

    @api.post("/chat/{chat_id}/delete")
    async def delete(request: Request, chat_id: str):
        def forget(session):
            if session.last_chat == chat_id:
                session.last_chat = None

        return await change(request, chat_id, lambda: runner.delete(chat_id), "/chat", forget)

    @api.get("/chat/{chat_id}/delete")
    async def delete_page(request: Request, chat_id: str):
        if not assistant.is_chat_id(chat_id):
            return _not_found()

        def work(_session):
            kind, chat, _chats = find(chat_id)
            if kind == "error":
                return {"chat_id": chat_id, "failure": words.chat_sentence(chat), "chat_title": None, "running": False, "_status": _status_of(chat)}
            return {"chat_id": chat_id, "failure": None, "chat_title": statements.visible(chat["title"])[0] if chat["title"] else None, "running": chat["running"]}

        return (await checked_run(request, work, page=shown("chat_delete.html", "Delete this chat")))[1]

    @api.get("/chat/{chat_id}/queries")
    async def queries_part(request: Request, chat_id: str):
        """The right column's queries (`queries_model`), on a bound of its own: a full one answers 204 and the part stays as it is."""
        if not assistant.is_chat_id(chat_id):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        def work():
            error = queue.broker_session_error(ctx, session, timeout=QUERY_SECONDS)
            if error is not None:
                return error
            return ctx.render("_chat_queries.html", chat_id=chat_id, queries=queries_model(runner, scheduler, chat_id, ctx.clock), poll=QUERIES_POLL)

        made = await queries.run(work)
        if made is BUSY_GATE:
            return Response(status_code=204)
        if isinstance(made, client.BrokerError):
            ending = queue.ended_session(ctx, request, session_id, made)
            return ending or ctx.render("_chat_queries.html", chat_id=chat_id, queries={"line": words.sentence(made), "rows": [], "notes": []}, poll=QUERIES_POLL)
        return made

    totals_gate = Gate(limits.chat_query_workers)

    @api.get("/chat/{chat_id}/totals")
    async def totals_part(request: Request, chat_id: str):
        """The right column's turn totals (`totals_model`), on a bound of its own: a full one answers the placeholder, which asks again five seconds later."""
        if not assistant.is_chat_id(chat_id):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        def work():
            error = queue.broker_session_error(ctx, session, timeout=QUERY_SECONDS)
            if error is not None:
                return error
            return ctx.render("_chat_totals.html", chat_id=chat_id, totals=totals_model(runner, chat_id, ctx.clock), trigger=TOTALS_AGAIN)

        made = await totals_gate.run(work)
        if made is BUSY_GATE:
            return ctx.render("_chat_totals.html", chat_id=chat_id, totals=None, trigger=TOTALS_RETRY)
        if isinstance(made, client.BrokerError):
            ending = queue.ended_session(ctx, request, session_id, made)
            return ending or ctx.render("_chat_totals.html", chat_id=chat_id, totals={"line": words.sentence(made), "rows": [], "notes": []}, trigger=TOTALS_AGAIN)
        return made

    # ── files ──

    def _name_ok(chat_id, name):
        return assistant.is_chat_id(chat_id) and assistant.is_file_name(name)

    @api.get("/chat/{chat_id}/table/{name:path}")
    async def table_page(request: Request, chat_id: str, name: str):
        if not _name_ok(chat_id, name) or not name.lower().endswith(TABLE_ENDING):
            return _not_found()

        def work(_session):
            model = {"chat_id": chat_id, "file_name": statements.visible(name)[0], "href": file_href(chat_id, name), "size": None, "failure": None, "header": [], "body": [], "notes": [], "line": None}
            kind, value = _ask(lambda: runner.piece(chat_id, name, 0, TABLE_BYTES))
            if kind == "error":
                code = getattr(value, "code", None)
                model.update(failure=words.chat_sentence(value), _status=404 if code in ("no_such_file", "not_found") else _status_of(value))
                return model
            data, size, end = value
            model["size"] = queue.size_text(size)
            model.update(table_model(data, size, end, limits.chat_units_max))
            return model

        # Like a download, the broker is asked every time: a file's content is never shown on an earlier answer.
        return (await checked_run(request, work, cached=False, page=shown("chat_table.html", "Table view")))[1]

    @api.get("/chat/{chat_id}/file/{name:path}")
    async def download(request: Request, chat_id: str, name: str):
        if not _name_ok(chat_id, name):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        if not downloads.acquire(blocking=False):
            return PlainTextResponse(DOWNLOADS_BUSY + "\n", status_code=503)
        handed_over = False
        try:
            # A download always asks the broker first: no belief of an earlier answer. Its calls are bounded by the downloads' own places.
            made = await anyio.to_thread.run_sync(lambda: queue.broker_checked(ctx, session, lambda _session: _ask(lambda: runner.piece(chat_id, name, 0)), cached=False))
            if queue.is_refused(made):
                ending = queue.ended_session(ctx, request, session_id, made.error)
                return ending or PlainTextResponse(words.sentence(made.error) + "\n", status_code=503)
            kind, value = made
            if kind == "error":
                return _not_found() if getattr(value, "code", None) in ("no_such_file", "not_found") else PlainTextResponse(words.chat_sentence(value) + "\n", status_code=_status_of(value))
            data, size, _end = value
            if size > limits.chat_download_bytes:
                return PlainTextResponse(TOO_LARGE + "\n", status_code=413)
            if len(data) < assistant.PIECE_BYTES and len(data) < size:
                return PlainTextResponse(words.CHAT_CODE_SENTENCES["not_understood"] + "\n", status_code=503)

            def fetch(offset):
                return runner.piece(chat_id, name, offset)

            stream = ChatFileStream(data, size, name, fetch, downloads.release, ctx.clock, ctx.clock() + limits.chat_download_seconds)
            handed_over = True
            return stream
        finally:
            if not handed_over:
                downloads.release()

    @api.get("/chat/{chat_id}/export")
    async def export(request: Request, chat_id: str):
        if not assistant.is_chat_id(chat_id):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        if not downloads.acquire(blocking=False):
            return PlainTextResponse(EXPORTS_BUSY + "\n", status_code=503)
        handed_over = False
        try:
            def work(_session):
                kind, chat, _chats = find(chat_id)
                if kind == "error":
                    return kind, chat
                kind, hello = _ask(runner.hello)
                return "ok", chat_export.meta_of(chat, hello if kind == "ok" else None)

            # Like a download, the broker is asked every time: no belief of an earlier answer.
            made = await gate.run(lambda: queue.broker_checked(ctx, session, work, cached=False))
            if made is BUSY_GATE:
                return PlainTextResponse(BUSY + "\n", status_code=503)
            if queue.is_refused(made):
                ending = queue.ended_session(ctx, request, session_id, made.error)
                return ending or PlainTextResponse(words.sentence(made.error) + "\n", status_code=503)
            kind, value = made
            if kind == "error":
                return _not_found() if getattr(value, "code", None) == "not_found" else PlainTextResponse(words.chat_sentence(value) + "\n", status_code=_status_of(value))
            pieces = chat_export.chunks(runner, chat_id, value, ask=_ask, clock=ctx.clock, deadline=ctx.clock() + limits.chat_export_seconds, seconds=limits.chat_export_seconds, events_max=limits.chat_export_events, bytes_max=limits.chat_export_bytes, now=time.time)
            stream = chat_export.ExportStream(chat_id, pieces, downloads.release)
            handed_over = True
            return stream
        finally:
            if not handed_over:
                downloads.release()

    @api.get("/chat/{chat_id}/image/{name:path}")
    async def image(request: Request, chat_id: str, name: str):
        if not _name_ok(chat_id, name):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        def whole(_session):
            """(the image's type, its bytes), or None: a file that is not a PNG or JPEG by its first bytes, larger than the limit, that changed while it was read, that came in a piece shorter than a whole piece before its end, or that took longer than its time limit."""
            deadline = ctx.clock() + limits.chat_image_seconds
            kind, value = _ask(lambda: runner.piece(chat_id, name, 0))
            if kind == "error":
                return None
            data, size, end = value
            media = next((media for signature, media in SIGNATURES if data.startswith(signature)), None)
            if media is None or size > limits.chat_image_bytes:
                return None
            parts, held = [data], len(data)
            while held < size and not end:
                if len(parts[-1]) < assistant.PIECE_BYTES or ctx.clock() > deadline:
                    return None
                kind, value = _ask(lambda: runner.piece(chat_id, name, held))
                if kind == "error" or value[1] != size or not value[0]:
                    return None
                parts.append(value[0])
                held += len(value[0])
                end = value[2]
            return (media, b"".join(parts)) if held == size else None

        made = await ctx.chat_images.run(lambda: queue.broker_checked(ctx, session, whole, cached=False), wait_seconds=limits.chat_image_wait_seconds)
        if made is BUSY_GATE:
            return PlainTextResponse(BUSY + "\n", status_code=503)
        if queue.is_refused(made):
            ending = queue.ended_session(ctx, request, session_id, made.error)
            return ending or PlainTextResponse(words.sentence(made.error) + "\n", status_code=503)
        if made is None:
            return _not_found()
        return Response(content=made[1], media_type=made[0], headers={"content-security-policy": SANDBOX_POLICY})

    @api.get("/chat/{chat_id}/spec/{name:path}")
    async def spec(request: Request, chat_id: str, name: str):
        """A chart spec of the chat (`<name>.vl.json`) for `static/plots.js`: read whole through `chat.file` (at most `vlspec.BYTES_MAX`, within the images' time limit, on the images' bound, the broker asked first and never believed from before), checked by `vlspec.check` and sent as the JSON Python writes of it; a refused spec is 422 with the reason (text), a file that cannot be read whole is not found."""
        if not _name_ok(chat_id, name) or not name.lower().endswith(SPEC_ENDING):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        def whole(_session):
            """(the checked JSON text, None), (None, the reason it is refused), or None: a file that could not be read, that changed while it was read, came in a piece shorter than a whole piece before its end, or took longer than the time limit."""
            deadline = ctx.clock() + limits.chat_image_seconds
            kind, value = _ask(lambda: runner.piece(chat_id, name, 0))
            if kind == "error":
                return None
            data, size, end = value
            if size > vlspec.BYTES_MAX:
                return None, vlspec.TOO_LARGE
            parts, held = [data], len(data)
            while held < size and not end:
                if len(parts[-1]) < assistant.PIECE_BYTES or ctx.clock() > deadline:
                    return None
                kind, value = _ask(lambda: runner.piece(chat_id, name, held))
                if kind == "error" or value[1] != size or not value[0]:
                    return None
                parts.append(value[0])
                held += len(value[0])
                end = value[2]
            return vlspec.check(b"".join(parts)) if held == size else None

        made = await ctx.chat_images.run(lambda: queue.broker_checked(ctx, session, whole, cached=False), wait_seconds=limits.chat_image_wait_seconds)
        if made is BUSY_GATE:
            return PlainTextResponse(BUSY + "\n", status_code=503)
        if queue.is_refused(made):
            ending = queue.ended_session(ctx, request, session_id, made.error)
            return ending or PlainTextResponse(words.sentence(made.error) + "\n", status_code=503)
        if made is None:
            return _not_found()
        text, reason = made
        if text is None:
            return PlainTextResponse(reason, status_code=422)
        return Response(content=text, media_type="application/json", headers={"content-security-policy": SANDBOX_POLICY})
