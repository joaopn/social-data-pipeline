"""Claude Code's one-click install: the Chat window's notice when the chat's back end is Claude Code and none is installed, and the install itself, from that notice or from the settings box's "This deployment".

- `GET /chat/claude-code`: the Chat window's notice, a part `chat.html` asks once it has loaded when `hello` says the back end is `claude-code`. On a bound of its own (`Limits.chat_claude_workers`; a full bound answers 204 and the empty placeholder stays), each call with the short time limit of the data in reach (`reach.CALL_SECONDS`): the broker asked first whether it still knows the session (an ended session gets `HX-Redirect`), then the runner's `hello`, then `chat.settings`. Nothing is shown unless the back end is `claude-code` and `claude_code.installed` is empty; then the notice "Claude Code is not installed" (or why the installed copy cannot be used) with one button, **Install the latest Claude Code**. A failed read is the part's one line. While an install of this login runs, the part is the installing line at once, with no call.
- `POST /chat/claude-code/install` (`version`: `stable`, `latest` or an exact version, the table's `claude_code_version`; `place`: `chat` or `settings`, where the answer is drawn): one click, no pending page (the form token is checked by the guard). It starts `chat.claude_code` in a thread not tied to the request, through a client without a time limit (an install takes minutes), keeps its record in the login's session (`WebSession.claude_install`) and answers at once with the installing line, which asks `GET /chat/claude-code/install` every 2 seconds. One install runs at a time in this process: a click while one runs, from any login, starts nothing and follows the one that runs.
- `GET /chat/claude-code/install?place=…`: the login's install as it stands: installing (asked again in 2 seconds), "Claude Code <version> is installed", or why it failed. No broker call: it reads only the record kept in the session.

Standard library, FastAPI, Starlette and this package only.
"""

import re
import threading

from fastapi import Request
from fastapi.responses import HTMLResponse
from starlette.responses import Response

from social_data_pipeline.webui import actions, queue, reach, words
from social_data_pipeline.webui import pages as pages_data
from social_data_pipeline.webui.calls import BUSY_GATE, Gate, call_broker, session_ends
from social_data_pipeline.webui.cleaning import clean_log_text

PLACES = ("chat", "settings")
VERSION_REFUSED = "The version must be stable, latest or an exact version such as 2.1.328: nothing was installed."
NOT_CHECKED = "Whether Claude Code is installed could not be read"
# The CLI's error lines (`sdp.py` `do_chat_claude_code`: "  Error: <why>."), the last of which is the failure's sentence.
ERROR_LINE = re.compile(r"^\s*Error: (.+?)\s*$", re.MULTILINE)
SENTENCE_MAX_CHARS = 1000


class Install:
    """One install started by the web UI: the version asked for, and once `done` either the version installed (`installed`, None when it could not be read back) or why it failed (`line`). Written by the install's thread only, before `done` is set."""

    def __init__(self, version):
        self.version = version
        self.installed = None
        self.line = None
        self._done = threading.Event()

    @property
    def done(self):
        return self._done.is_set()

    def finish(self, installed=None, line=None):
        self.installed, self.line = installed, line
        self._done.set()


def failure_line(result):
    """The sentence of an install that ran and did not end with exit code 0 (`result`: the broker's `{"exit_code", "output", "errors"}`): the CLI's last error line, cleaned, else the exit code."""
    found = ERROR_LINE.findall(clean_log_text(result.get("output") or "") if isinstance(result.get("output"), str) else "")
    if found:
        why = found[-1].rstrip(".")[:SENTENCE_MAX_CHARS]
        return f"Claude Code was not installed: {why}."
    code = result.get("exit_code")
    return f"Claude Code was not installed: the install ended with exit code {code if isinstance(code, int) and not isinstance(code, bool) else 'unknown'}."


def install_model(record, place):
    """What `_claude_code_install.html` draws of a login's install record: installing, installed or failed; None without one."""
    if record is None:
        return None
    if not record.done:
        return {"state": "installing", "version": record.version, "place": place}
    if record.line is not None:
        return {"state": "failed", "line": record.line, "place": place}
    return {"state": "installed", "installed": record.installed, "version": record.version, "place": place}


def install(api, ctx):
    """Add the routes of Claude Code's install to `api` (before the Chat window's `/chat/<id>`)."""
    runner = ctx.assistant
    gate = Gate(ctx.limits.chat_claude_workers)
    # The install that runs now in this process, from any login (None, or a done record, when none runs).
    current = {"install": None}

    def part(model, form_token):
        return ctx.render("_claude_code_install.html", install=model, form_token=form_token)

    def nothing():
        return HTMLResponse("")

    def place_of(value):
        return value if value in PLACES else "chat"

    @api.get("/chat/claude-code")
    async def notice_part(request: Request):
        """The Chat window's notice: shown only for a `claude-code` back end with no Claude Code installed."""
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        record = session.claude_install
        if record is not None and not record.done:
            return part(install_model(record, "chat"), session.form_token)

        def ask(verb):
            return call_broker(lambda: ctx.broker(token=session.token, timeout=reach.CALL_SECONDS), lambda made: actions.call(made, verb, {}))

        def work():
            error = queue.broker_session_error(ctx, session, timeout=reach.CALL_SECONDS)
            if error is not None:
                return "error", error
            try:
                hello = runner.hello(timeout=reach.CALL_SECONDS)
            except Exception:
                # The side columns already say that the sandbox did not answer.
                return "nothing", None
            if hello.get("backend") != "claude-code":
                return "nothing", None
            kind, value = ask("chat.settings")
            if kind == "error" and session_ends(value):
                return "error", value
            return "read", pages_data.claude_code_model(kind, value)

        made = await gate.run(work)
        if made is BUSY_GATE:
            return Response(status_code=204)
        kind, value = made
        if kind == "error":
            ending = queue.ended_session(ctx, request, session_id, value)
            return ending or part({"state": "unread", "line": f"{NOT_CHECKED}: {words.sentence(value)}"}, session.form_token)
        if kind == "nothing":
            return nothing()
        if value["failure"] is not None:
            return part({"state": "unread", "line": f"{NOT_CHECKED}: {value['failure']}"}, session.form_token)
        if value["installed"] is not None:
            return nothing()
        failed = record.line if record is not None and record.done else None
        return part({"state": "notice", "problem": value["problem"], "line": failed, "place": "chat"}, session.form_token)

    @api.post("/chat/claude-code/install")
    async def start(request: Request):
        """One click: start `chat.claude_code` in a thread of its own (or follow the install that runs) and answer the installing line at once."""
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        form = request.scope.get("sdp.form") or {}
        place = place_of(form.get("place"))
        version = form.get("version", "latest")
        if set(form) - {"version", "place"} or not isinstance(version, str):
            return part({"state": "failed", "line": VERSION_REFUSED, "place": place}, session.form_token)
        version = version.strip()
        try:
            actions.check_fields(actions.TABLE["chat.claude_code"], {"version": version})
        except actions.Refused:
            return part({"state": "failed", "line": VERSION_REFUSED, "place": place}, session.form_token)
        # No await from here to the thread's start: two clicks cannot both find no install running.
        running = current["install"]
        if running is not None and not running.done:
            session.claude_install = running
            return part(install_model(running, place), session.form_token)
        record = Install(version)
        current["install"] = session.claude_install = record
        token = session.token

        def run():
            try:
                kind, value = call_broker(lambda: ctx.broker(token=token, timeout=None), lambda made: actions.call(made, "chat.claude_code", {"version": version}))
                if kind == "error":
                    record.finish(line=f"Claude Code was not installed: {words.sentence(value)}")
                elif not isinstance(value, dict):
                    record.finish(line=f"Claude Code was not installed: {pages_data.SHAPE_SENTENCE}")
                elif value.get("exit_code") != 0:
                    record.finish(line=failure_line(value))
                else:
                    kind, value = call_broker(lambda: ctx.broker(token=token, timeout=reach.CALL_SECONDS), lambda made: actions.call(made, "chat.settings", {}))
                    record.finish(installed=pages_data.claude_code_model(kind, value)["installed"])
            finally:
                if not record.done:
                    record.finish(line="Claude Code was not installed: the web UI could not use the answer.")

        threading.Thread(target=run, name="sdp-webui-claude-code", daemon=True).start()
        return part(install_model(record, place), session.form_token)

    @api.get("/chat/claude-code/install")
    async def progress(request: Request):
        """The login's install as it stands, from its record alone."""
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        model = install_model(session.claude_install, place_of(request.query_params.get("place")))
        if model is None:
            return nothing()
        return part(model, session.form_token)
