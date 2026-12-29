"""The tabs Config files of the Management window: the configuration files under config/, one opened in a text box, an editable one saved with one click. A source's files are on its own page, every other file is on the System page.

Routes, each behind the checks of `guard` (host, origin, body, form token):

- The tabs, `/system?tab=config&file=<name>` and `/sources/<source>?tab=config&file=<file>` (the file's name in config/sources/<source>/), are asked and drawn by `management`: their reads are `read`, their model is `page_model`. The list of `config.list` on the left, each file a link to its `address` (on the System page grouped: the databases' files, the scheduler's file, any other editable one, the shipped defaults); with `file`, the text of `config.show` on the right, in a form that posts to `POST /config/save` for an editable file, in a read-only box for a shipped default. A name the table or the broker refuses is one line, never an error page.
- `GET /config`: a redirect to the tab that holds the file of `file`, the System page's without one.
- `POST /config/save`: `config.set` (a write action, no pending page: the maintainer's decision of 2026-12-14) with the posted `file` and `text` (`\\r\\n` made `\\n`); a text over `actions.CONFIG_TEXT_MAX_BYTES` is refused before anything is sent. Answers the editor part again (an htmx swap of `#config-editor`), with a line saying when the change takes effect, or the broker's reason and "Nothing was saved." with the text as posted.

Every broker call runs in a worker of the pages' bound; a full bound answers with the busy line, a session the broker ended (or a broker that cannot be reached) the usual way to the login page.
"""

import urllib.parse

from fastapi import Request
from fastapi.responses import RedirectResponse

from social_data_pipeline.webui import actions, words
from social_data_pipeline.webui.calls import BUSY_GATE, call_broker, session_ends, why
from social_data_pipeline.webui.overview import SHAPE_SENTENCE, ShapeError, text
from social_data_pipeline.webui.pages import _data

BUSY_SAVE = "The server is busy: nothing was saved. Save again in a moment."
NOT_LISTED = "This file is not in the list."
NOTHING_SAVED = "Nothing was saved."
TOO_LONG = "Longer than 32,000 bytes; nothing was saved."
TEXT_REFUSED = "The text holds a character that cannot be saved."
NOT_WRITTEN = "The file could not be written."
SHIPPED_YAML = "Shipped with SDP, read-only. Override its keys in a source's file."
SHIPPED = "Shipped with SDP, read-only."
# The start of the broker's message for a name its listing does not hold (`sdp.py` `_CONFIG_NOT_LISTED`).
NOT_LISTED_MESSAGE = "the file is not one of the configuration files"
REASON_MAX_CHARS = 300
SCHEDULER_FILE = "jobs/config.local.yaml"


def is_database_file(name):
    return name.startswith("db/") or name.endswith(".local.conf")


def source_file(name):
    """The source and the file of `name` when it is `sources/<source>/<file>` with a plain source name, which has a page of its own; else None."""
    if not actions.is_config_file(name):
        return None
    folder, _, rest = name.partition("/")
    source, _, file = rest.partition("/")
    return (source, file) if folder == "sources" and file and actions.is_plain_name(source) else None


def address(name):
    """The address of the tab that holds the file `name`, with the file open."""
    found = source_file(name)
    if found is None:
        return "/system?tab=config&file=" + urllib.parse.quote(name, safe="/")
    return f"/sources/{found[0]}?tab=config&file={urllib.parse.quote(found[1], safe='')}"


def saved_line(name):
    """The line of a saved file: when the change takes effect, by the file's kind."""
    if name.startswith("sources/"):
        return "Saved. Takes effect at the next run."
    if is_database_file(name):
        return "Saved. Takes effect when the database restarts."
    if name == SCHEDULER_FILE:
        return "Saved. Takes effect when the scheduler restarts."
    return "Saved."


def config_sources(name):
    """The sources whose figures a change of the file can change: its own for a source's file, none for any other."""
    parts = name.split("/")
    return parts[1:2] if parts[0] == "sources" else []


def reason(errors):
    """The broker's reason from the end of a command's error output (its last `Error: <message>` line) as a sentence, or None when there is none."""
    if not isinstance(errors, str):
        return None
    for line in reversed(errors.splitlines()):
        line = text(line).strip()
        if line.startswith("Error:"):
            message = line[len("Error:"):].strip()
            if not message:
                return None
            if message.startswith(NOT_LISTED_MESSAGE):
                return NOT_LISTED
            message = message[:REASON_MAX_CHARS]
            message = message[0].upper() + message[1:]
            return message if message.endswith(".") else message + "."
    return None


def list_model(kind, value, source=None):
    """The groups of the list from an answer of `config.list`: `groups`, [{"title", "files": [{"name", "label", "href"}]}] (the files of `source` in one group without a title; without a source, the files that are on no source's page: "Databases", "Query scheduler", "Other" for any other editable file, "Shipped defaults"; empty ones left out), and `failure` (the sentence of a failed read or of an answer of another shape)."""
    if kind != "ok":
        return {"groups": [], "failure": words.sentence(value)}
    try:
        files = _data(value).get("files")
        if not isinstance(files, list) or not all(isinstance(entry, dict) and isinstance(entry.get("name"), str) and isinstance(entry.get("editable"), bool) for entry in files):
            raise ShapeError()
    except (AttributeError, ShapeError):
        return {"groups": [], "failure": SHAPE_SENTENCE}
    own, databases, scheduler, other, shipped = [], [], [], [], []
    for entry in sorted(files, key=lambda entry: entry["name"]):
        name = entry["name"]
        if not actions.is_config_file(name):
            continue
        row = {"name": name, "label": name, "href": address(name)}
        found = source_file(name)
        if found is not None:
            if found[0] == source:
                own.append({**row, "label": found[1]})
        elif not entry["editable"]:
            shipped.append(row)
        elif is_database_file(name):
            databases.append(row)
        elif name == SCHEDULER_FILE:
            scheduler.append(row)
        else:
            other.append(row)
    groups = ((None, own),) if source is not None else (("Databases", databases), ("Query scheduler", scheduler), ("Other", other), ("Shipped defaults", shipped))
    return {"groups": [{"title": title, "files": rows} for title, rows in groups if rows], "failure": None}


def editor(name=None, editable=False, content="", line=None, message=None, refused=False):
    """The editor part's model: the file's `name` (None: none chosen), whether it is `editable`, its `content`, `line` (drawn instead of the file: a name refused, a failed read), `message` (the line above the box after a save) and whether it was a refusal; `note` is a shipped default's line, or when a save of the file takes effect."""
    note = None
    if name is not None:
        note = saved_line(name).removeprefix("Saved.").strip() if editable else SHIPPED_YAML if name.endswith(".yaml") else SHIPPED
    return {"name": name, "editable": editable, "content": content, "line": line, "message": message, "refused": refused, "note": note}


def show_model(name, kind, value):
    """The editor of `name` from an answer of `config.show`."""
    if kind != "ok":
        details = getattr(value, "details", None) or {}
        if getattr(value, "code", None) == "invalid_input":
            return editor(line=NOT_LISTED)
        if getattr(value, "code", None) == "failed":
            return editor(line=reason(details.get("errors")) or words.sentence(value))
        return editor(line=words.sentence(value))
    try:
        shown = _data(value)
        if not (isinstance(shown, dict) and shown.get("name") == name and isinstance(shown.get("editable"), bool) and isinstance(shown.get("text"), str)):
            raise ShapeError()
    except ShapeError:
        return editor(line=SHAPE_SENTENCE)
    return editor(name, shown["editable"], shown["text"])


def read(ask, chosen):
    """The answers a tab is drawn from: `list` (`config.list`) and, for a `chosen` file (its name relative to config/) the table takes, `show` (`config.show`)."""
    answers = {"list": ask("config.list")}
    if chosen is not None and actions.is_config_file(chosen) and not (answers["list"][0] == "error" and session_ends(answers["list"][1])):
        answers["show"] = ask("config.show", {"file": chosen})
    return answers


def page_model(answers, chosen, source=None):
    """What the tab of `source` (None: the System page's) shows of the answers of `read`: `files` (`list_model`), `editor` and the `chosen` file, None when it cannot be shown."""
    model = editor() if chosen is None else show_model(chosen, *answers["show"]) if "show" in answers else editor(line=NOT_LISTED)
    return {"files": list_model(*answers["list"], source), "chosen": model["name"], "editor": model}


def install(api, ctx):
    """Add the routes of the tabs to `api`."""

    def ask(session, verb, fields):
        return call_broker(lambda: ctx.broker(token=session.token, timeout=ctx.limits.read_seconds), lambda made: actions.call(made, verb, fields))

    @api.get("/config")
    async def config_page(request: Request):
        """The way of old links to the tab that holds the file: a source's page for a source's file, else the System page, with the query (the file) kept."""
        name = request.query_params.get("file")
        if source_file(name) is not None:
            return RedirectResponse(address(name), status_code=303)
        query = [("tab", "config"), *((key, value) for key, value in request.query_params.multi_items() if key != "tab")]
        return RedirectResponse("/system?" + urllib.parse.urlencode(query), status_code=303)

    @api.post("/config/save")
    async def config_save(request: Request):
        """Save an editable file with one click (`config.set`, a write action: no pending page); the editor part is answered again, with when the change takes effect, or with the text as posted and why nothing was saved."""
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        form = request.scope.get("sdp.form", {})
        name = form.get("file")
        name = name if isinstance(name, str) else ""
        content = str(form.get("text", "")).replace("\r\n", "\n")

        def again(message, refused=True):
            return ctx.render("_config_editor.html", editor=editor(name, True, content, message=message, refused=refused), form_token=session.form_token)

        if len(content.encode("utf-8", "surrogatepass")) > actions.CONFIG_TEXT_MAX_BYTES:
            return again(TOO_LONG)
        fields = {"file": name, "text": content}
        try:
            actions.check_fields(actions.TABLE["config.set"], fields)
        except actions.Refused as refused:
            return again(f"{NOT_LISTED if refused.field == 'file' else TEXT_REFUSED} {NOTHING_SAVED}")
        # The figures of a source come from its own files, never from a database's or the scheduler's.
        answer = await ctx.pages.run(lambda: session.kept.outdate_after(lambda: ask(session, "config.set", fields), config_sources(name)))
        if answer is BUSY_GATE:
            return again(BUSY_SAVE)
        kind, value = answer
        if kind == "error":
            if session_ends(value):
                ctx.sessions.forget(session_id)
                return ctx.to_login(request, why(value), clear_cookie=True)
            if getattr(value, "code", None) == "invalid_input" and getattr(value, "field", None) == "file":
                return again(f"{NOT_LISTED} {NOTHING_SAVED}")
            return again(f"{words.sentence(value)} {NOTHING_SAVED}")
        exit_code = value.get("exit_code") if isinstance(value, dict) else None
        if not isinstance(exit_code, int) or isinstance(exit_code, bool):
            return again(SHAPE_SENTENCE)
        if exit_code != 0:
            return again(f"{reason(value.get('errors')) or NOT_WRITTEN} {NOTHING_SAVED}")
        return again(saved_line(name), refused=False)
