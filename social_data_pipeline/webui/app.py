"""The web UI's application: login, logout, the frame, the Overview, the Management pages of `management`, the Queue window of `queue` and the Chat window of `chat`, behind the `guard` layer.

`create_app(settings, broker=..., scheduler=...)` builds it; `from_environment()` is what the container runs (`python -m social_data_pipeline.webui.serve` builds it once and serves it on two ports). `broker(token=None, timeout=...)` returns a client of the broker (`control.client.Client` or a stand-in) with `hello()`, `login(password, channel=...)`, `logout()`, `call(verb, fields, step_up=...)`, `set_db_password(password, step_up)` and `clear_db_password()`; a read gets the time limit `Limits.read_seconds`, a confirmed action none. `scheduler` is the way to the query scheduler's control socket (`scheduler.Scheduler`; by default made from the settings' `queue_socket` and `results`), `assistant` the way to the chat's runner (`assistant.Assistant`; by default made from the settings' `chat_socket`). Every request to the broker but the login and the logout, and every request to the scheduler, goes through `actions.call`, which holds it to the web UI's table. The clock, the limits, the template and static folders are parameters too.

Routes, each behind the checks of `guard` (host, origin, body, form token):

- `GET /healthz`: `ok`, without a session.
- `GET /login`: the login page; with a live session, a redirect to the login's Chat window (`chat_address`). `?why=` picks one of the constant lines of `LOGIN_LINES`; any other value shows nothing.
- `POST /login`: the per-address limit (`limiter`: refused without asking the broker), then the broker's `login` with the channel `local` when the connection has both signs of the machine itself (it arrived on the local port, `config.LOCAL_PORT`, to which only 127.0.0.1 of the host is published, and its client address is the network's gateway, as which Docker's proxy shows a client on 127.0.0.1) and `remote` otherwise; on success a new session id in the cookie and the broker's token in memory only, and a redirect to the Chat window (`/chat`: a new login has opened no chat); the id the browser sent before is forgotten. Local logins share one key of the per-address limit; any other login is counted under its client address.
- `POST /logout`: the session forgotten, the broker's `logout` asked (under a bound of its own, waiting a few seconds for a place), the cookie cleared.
- `GET /`: a redirect to the login's Chat window, the address of the top bar's Chat tab (`chat_address`: the chat last opened in this login, else `/chat`); without a session, the login page.
- `GET /overview`: the Overview, from five read verbs (`overview.READ_VERBS`); a block whose read failed says why, and the others stay. A session the broker no longer knows (`unauthorized`, `session_ended`) or a broker that cannot be reached ends the session here too, and the browser is sent to the login page with a line saying why (an htmx request gets 204 with `HX-Redirect`). The Management window's figures are kept, one set for every login (`kept`): the page is drawn from the answers kept since they were last read, and only the check of the session (`queue.broker_session_error`) and `run.list` are asked on every view. The figures of the sources (`overview.SOURCE_READS`) are never asked by a page: it draws what is kept (`overview.kept_rows`) and starts the background reader (`reading`) when one is missing, out of date or older than a day. Its head says how old they are, or how far the reader is. `?fresh=1` (Refresh from disk) marks every figure out of date, starts the reader and leads back to `/overview`, so that a reload does not read them again.
- `GET /overview/figures`: what is kept of the sources, a part of the page that the Overview asks every 3 seconds while the background reader works: the cells of each source's row, the sources' dots and sizes in the left column, the total size and the stamp, whose last one asks no more. It asks the broker nothing but whether the session lives. Its own bound; without a free place, or without the broker's yes, the stamp alone, which asks again.
- `GET /overview/live`: the Overview's live figures (the queries that wait for approval, whether the GPU workers answer, the runs alive, and each source's row from what is kept), a part of the page that the Overview asks once it has loaded, so that a slow scheduler or worker never slows it: see `overview.read_live`. Its own bound (`Limits.live_workers`); a full bound answers 204, which leaves the page as it is. Its broker reads are kept as the page's are.
- `GET /overview/source?name=<source>`: one row of the Overview read again, by the row's refresh button: see `overview.read_row`. On the bound of the live figures.
- The Management pages (`/sources`, `/sources/<name>`, `/services` with its state part `/workers/state`, `/runs`, `/runs/<run id>`, `/system`), the actions (`POST /pending`, `/pending/<id>`, `POST /pending/<id>/confirm`, `/actions/<id>`) and the output view of a run (`/runs/<run id>/output`): see `management`.
- The tabs Config files of a source's page and of the System page (`/config` leads there, `POST /config/save`): the configuration files under config/, an editable one saved with one click: see `config_editor`.
- The Queue window (`/queue`, `/queue/running-rows`, `/queue/auto-accept`, `/queue/<job id>`, `/queue/<job id>/preview`, `/queue/<job id>/download/<part>`), whose actions go through the same pending, confirm and outcome routes: see `queue`.
- The Chat window (`/chat`, `/chat/new`, `/chat/reach`, `/chat/<id>`, its events part, send, stop, delete, its files and images): see `chat`. Its notice of Claude Code and the one-click install (`/chat/claude-code`, `/chat/claude-code/install`), which the settings box uses too: see `claude_install`.
- `GET /settings/deployment`: the settings box's section "This deployment" (the read-only query limit for chats, `chat.settings`, and its form, which goes through `POST /pending` like every action; Claude Code's install form, which posts to `POST /chat/claude-code/install` with one click), a part the box asks the first time it is opened.
- `GET /settings/prompt`, `POST /settings/prompt`: the floating box of the starting prompt of new chats (`chat.settings`), saved with one click (`chat.prompt`, a write action) or reset to the built-in prompt.
- `GET /status`: the top bar's live indicators (the broker, scheduler and sandbox pills, the number of queries waiting on the Queue window's tab), a part of the page that the frame asks once the page has loaded and every 30 seconds after, so that a slow or dead service never slows a page: see `status`.
- `/static/...`: the stylesheets (`app.css`, the mock-up's kit; `chat.css`, `queue.css`, `manage.css`), the scripts (`theme.js`, run before the page is drawn, and `app.js`) and, in the image, htmx. A browser keeps them for an hour (`guard`), so a template writes their addresses with `static(name)`, which adds a version made from the file's content (`static_versions`): after an update the page asks the new files at once.

Every broker call runs in a worker thread, never on the event loop, under a bound of its kind (pages; logins on the local port, one place; other logins, two places; logouts; the pieces of the output view; Docker's tails of the output view; confirmed actions and, apart, cancels, in threads of their own): a page or a login that finds its bound full is answered at once with a "busy" page instead of waiting, so a slow broker can stall neither the login page nor the health check, and logins from elsewhere cannot make a local login busy. A choice of an action that is taken, a confirmation that is not refused at once, a login and a logout are answered with a redirect to a GET, so a reload never sends them again. The password is read from the form, given to the broker and dropped; no template, log line or answer gets it, and the broker's token never leaves this process but towards the broker.
"""

import hashlib
import logging
import os
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import jinja2
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.webui import actions, chat, claude_install, config, config_editor, guard, indexes, kept, llm_setup, management, overview, queue, reading, setup_db, setup_source, setup_source_change, status, words
from social_data_pipeline.webui import pages as pages_data
from social_data_pipeline.webui.assistant import Assistant
from social_data_pipeline.webui.calls import BUSY_GATE, Gate, call_broker, session_ends, why
from social_data_pipeline.webui.limiter import LOCAL_KEY, LoginLimiter
from social_data_pipeline.webui.scheduler import Scheduler
from social_data_pipeline.webui.sessions import WebSessions
from social_data_pipeline.webui.work import SessionWork

PACKAGE = Path(__file__).resolve().parent
TEMPLATES_DIR = PACKAGE / "templates"
STATIC_DIR = PACKAGE / "static"
# The longest a read may take from the web UI's side: the broker gives a read 60 seconds. A state-changing call has no limit (see `management`).
BROKER_SECONDS = 75

COOKIE_ATTRIBUTES = "Path=/; Secure; HttpOnly; SameSite=Strict"

LOGIN_LINES = {
    "ended": "Your session has ended: log in again.",
    "logged_out": "You have logged out.",
    "logged_out_broker_busy": "You have logged out of the web UI. The broker could not be told in time: its session ends by itself within eight hours, and its token was only in the web UI's memory, which has dropped it.",
    **{f"unreachable_{reason}": words.REASON_SENTENCES[reason] for reason in broker_client.REASONS},
}
WRONG_PASSWORD = "The password is wrong."
LIMITED = "There were too many failed logins from this address: wait five minutes before the next attempt."
PROMPT_BUSY = "The starting prompt could not be asked now: close the box and open it again in a moment."
PROMPT_BUSY_SAVE = "The server is busy: nothing was saved. Save again in a moment."
BUSY = "The web UI is busy with other requests: try again in a moment."

# The pages under "Deployment" in the Management window's left column: (key, title, address).
DEPLOYMENT_PAGES = (
    ("services", "Services", "/services"),
    ("runs", "Runs", "/runs"),
    ("system", "System", "/system"),
)

log = logging.getLogger("social_data_pipeline.webui")


@dataclass(frozen=True)
class Limits:
    """The bounds of the application. The defaults are the ones it runs with; a test passes smaller ones."""

    body_max: int = guard.BODY_MAX_BYTES
    # 64 sessions of at most about 1.6 MiB each of outcomes, held lines and pending actions (see `work`): about 100 MiB against the container's 512 MiB.
    sessions_max: int = 64
    login_failures: int = 5
    login_window_seconds: float = 5 * 60
    addresses_max: int = 4096
    page_workers: int = 4
    # The top bar's indicators (`/status`) have a bound of their own: a hung scheduler or runner holds a place for up to three time limits, and must never take a page's place.
    status_workers: int = 2
    # The Overview's live figures (`/overview/live`) have a bound of their own too: one request waits for the scheduler and up to 20 s for the workers, a row's refresh for minutes, and neither must ever take a page's place. The part that follows the background reader and the left column's have one of the same size each.
    live_workers: int = 2
    # The state part of the Services page's GPU workers (`/workers/state`) too: its ping waits up to 10 s for a worker that does not answer.
    worker_state_workers: int = 2
    local_login_workers: int = 1
    remote_login_workers: int = 2
    logout_workers: int = 2
    logout_wait_seconds: float = 5
    body_seconds: float = guard.BODY_SECONDS
    # The time limit of a read's client; a state-changing call's client has none.
    read_seconds: float = BROKER_SECONDS
    # Confirmed actions: the threads that run them, how long the confirm waits for an answer that comes at once.
    action_workers: int = 2
    # A cancel has places of its own, so that it gets through while long actions (a database start, a reset) hold the others.
    cancel_workers: int = 2
    action_wait_seconds: float = 2
    pending_max: int = 16
    pending_seconds: float = 5 * 60
    outcomes_max: int = 32
    outcome_text_bytes: int = 16 * 1024
    # The output view: Docker's tails have a bound of their own; the pieces asked, the views per session, the text held and shown per view.
    tail_workers: int = 2
    # The pieces of the output views have a bound of their own, so that open views cannot make the pages busy.
    piece_workers: int = 4
    log_piece_bytes: int = 65536
    views_max: int = 8
    view_held_bytes: int = 64 * 1024
    view_shown_bytes: int = 4 * 1024 * 1024
    # The scheduler's control socket: the calls of the Queue window (its pages and its confirmed actions) have a bound of their own, and so do the downloads.
    door_workers: int = 4
    download_workers: int = 2
    # The chat's runner: the calls of the Chat window's pages and changes, the downloads of its files (and the most they send), its images (and how long one waits for a place).
    chat_workers: int = 4
    chat_download_workers: int = 2
    # The right column's queries of a chat (`/chat/<id>/queries`) have a bound of their own: one request reads up to ten pages of events and asks the scheduler up to 20 times.
    chat_query_workers: int = 2
    # The left column's data in reach (`/chat/reach`) has a bound of its own: one request asks the broker up to 53 times.
    chat_reach_workers: int = 2
    # The Chat window's notice of Claude Code (`/chat/claude-code`) has a bound of its own: one request asks the broker twice and the runner once.
    chat_claude_workers: int = 2
    chat_download_bytes: int = 1 << 30
    chat_image_bytes: int = 8 << 20
    chat_image_workers: int = 2
    chat_image_wait_seconds: float = 20
    # The most units (runs of text, blocks, items) one page of events is made into; how long a download and an image may take in all.
    chat_units_max: int = 100_000
    chat_download_seconds: float = 30 * 60
    # The export of a whole chat (`/chat/<id>/export`, on the downloads' places): the most events, bytes and time it takes.
    chat_export_events: int = 50_000
    chat_export_bytes: int = 64 << 20
    chat_export_seconds: float = 10 * 60
    chat_image_seconds: float = 30


def arrived_locally(scope, gateway):
    """Whether a request is from the machine itself: it came in on the local port (`config.LOCAL_PORT`, the container port to which only 127.0.0.1 of the host is published) and its client address is the network's gateway (`gateway`). One sign alone is not enough (see `config`)."""
    server = scope.get("server")
    client = scope.get("client")
    on_local_port = bool(server) and len(server) >= 2 and server[1] == config.LOCAL_PORT
    from_gateway = bool(client) and len(client) >= 1 and client[0] == gateway
    return on_local_port and from_gateway


@dataclass(frozen=True)
class Context:
    """What the routes of `management` share with the ones here: the rendering, the sessions, the bounds, the broker's client factory, the limits and the clock."""

    render: object
    frame: object
    asked_frame: object
    current: object
    to_login: object
    sessions: WebSessions
    pages: Gate
    pieces: Gate
    tails: Gate
    action_places: threading.BoundedSemaphore
    cancel_places: threading.BoundedSemaphore
    broker: object
    limits: Limits
    clock: object
    reading: object = None
    scheduler: object = None
    door: Gate = None
    downloads: threading.BoundedSemaphore = None
    assistant: object = None
    chat_gate: Gate = None
    chat_images: Gate = None


def static_versions(static_dir):
    """The version of each file under `static_dir`, by its path there: the start of the hash of its content."""
    root = Path(static_dir)
    return {path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()[:12] for path in root.rglob("*") if path.is_file()}


def create_app(settings, *, broker, scheduler=None, assistant=None, clock=time.monotonic, limits=Limits(), templates_dir=TEMPLATES_DIR, static_dir=STATIC_DIR):
    """The web UI as an ASGI application: the FastAPI routes inside the `guard` layer."""
    if scheduler is None:
        scheduler = Scheduler(settings.queue_socket, settings.results)
    if assistant is None:
        assistant = Assistant(settings.chat_socket)
    # One store for every login, and one reader of the sources' figures: a new login draws from what an earlier one read.
    figures = kept.Kept(settings.cache, overview.can_be_shown)
    reader = reading.Reading(figures, lambda token, verb, fields: call_broker(lambda: read_client(token), lambda made: actions.call(made, verb, fields)))
    sessions = WebSessions(clock, sessions_max=limits.sessions_max, new_work=lambda: SessionWork(pending_max=limits.pending_max, pending_seconds=limits.pending_seconds, outcomes_max=limits.outcomes_max, views_max=limits.views_max), new_kept=lambda: figures)
    limiter = LoginLimiter(clock, failures_max=limits.login_failures, window_seconds=limits.login_window_seconds, addresses_max=limits.addresses_max)
    pages = Gate(limits.page_workers)
    indicators = Gate(limits.status_workers)
    live = Gate(limits.live_workers)
    followers = Gate(limits.live_workers)
    local_logins = Gate(limits.local_login_workers)
    remote_logins = Gate(limits.remote_login_workers)
    logouts = Gate(limits.logout_workers)
    templates = jinja2.Environment(loader=jinja2.FileSystemLoader(str(templates_dir)), autoescape=True, undefined=jinja2.StrictUndefined)
    templates.filters["ago"] = kept.ago
    versions = static_versions(static_dir)

    def static_address(name):
        """The address of a static file with its version; without one when the file is not there (the vendor files outside the image)."""
        return f"/static/{name}" + (f"?v={versions[name]}" if name in versions else "")

    templates.globals["static"] = static_address

    api = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    api.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    @api.exception_handler(StarletteHTTPException)
    async def http_error(request, error):
        status = error.status_code if 400 <= error.status_code < 600 else 500
        return PlainTextResponse(guard.REFUSALS.get(status, "The request was refused.\n"), status_code=status)

    def render(name, status=200, headers=None, **context):
        return HTMLResponse(templates.get_template(name).render(**context), status_code=status, headers=headers)

    def chat_address(session):
        """The login's Chat window: the chat last opened in this login (`WebSession.last_chat`), else `/chat` (before one is opened or after it was deleted). The top bar's Chat tab, `GET /` and the login's redirects lead there."""
        return f"/chat/{session.last_chat}" if session.last_chat else "/chat"

    def frame(name, active, session, status=200, confirmed=True, **context):
        """A page in the frame: the Queue window's navigation when `active` is one of its pages (`queue:...`), the Chat window's for `chat:...`, otherwise the Management window's left column, drawn from the kept figures (`management.column`) with the row of `active`, or of the source `source_name` when the page is about one, marked. The column holds no kept figure when the broker has not confirmed the session: not `confirmed`, or a page that says the bound is full. The top bar's Chat tab leads to the chat last opened in this login (`/chat` before one is opened or after it was deleted)."""
        window = "queue" if active.startswith("queue:") else "chat" if active.startswith("chat:") else "management"
        pages = {"queue": queue.QUEUE_PAGES, "chat": chat.CHAT_PAGES}.get(window, DEPLOYMENT_PAGES)
        column = management.column(session.kept if confirmed and name != "busy.html" else kept.Kept(), context.get("source_name")) if window == "management" else None
        return render(name, status, active=active, window=window, pages=pages, column=column, form_token=session.form_token, chat_href=chat_address(session), **context)

    async def asked_frame(request, name, active, session, status=200, ends=session_ends, **page):
        """`frame` for a page whose route has asked the broker nothing: the broker is asked first, in a worker of the pages' bound, whether it still knows the session (`queue.broker_session_error`), since the left column is drawn from the kept figures. An error that ends the session (`ends`; a broker that cannot be reached too, unless the page says otherwise) is the way to the login page, as on `management`'s pages; a page drawn without the broker's answer holds no kept figure."""
        error = await pages.run(lambda: queue.broker_session_error(context, session))
        if error is BUSY_GATE:
            return frame("busy.html", active, session, 503, title="Busy", line=BUSY)
        if error is not None and ends(error):
            sessions.forget(request.scope.get("sdp.session_id"))
            return to_login(request, why(error), clear_cookie=True)
        return frame(name, active, session, status, confirmed=error is None or not session_ends(error), **page)

    def to_login(request, why=None, clear_cookie=False):
        """The way to the login page: a redirect, or for a request of htmx (`HX-Request`) an empty answer whose `HX-Redirect` makes the browser load the login page, so that the login page is never swapped into a part of a page."""
        location = "/login" + (f"?why={why}" if why else "")
        if request.headers.get("hx-request") == "true":
            response = Response(status_code=204, headers={"HX-Redirect": location})
        else:
            response = RedirectResponse(location, status_code=303)
        if clear_cookie:
            response.headers.append("set-cookie", f"{guard.COOKIE_NAME}=; {COOKIE_ATTRIBUTES}; Max-Age=0")
        return response

    def current(request):
        session_id = request.scope.get("sdp.session_id")
        session = sessions.get(session_id) if session_id else None
        return session_id, session

    def login_page(status=200, line=None):
        return render("login.html", status, line=line)

    def read_client(token=None):
        return broker(token=token, timeout=limits.read_seconds)

    @api.api_route("/healthz", methods=["GET", "HEAD"])
    async def healthz():
        return PlainTextResponse("ok")

    @api.api_route("/login", methods=["GET", "HEAD"])
    async def login_form(request: Request):
        _, session = current(request)
        if session is not None:
            return RedirectResponse(chat_address(session), status_code=303)
        why = request.query_params.get("why")
        return login_page(line=LOGIN_LINES.get(why) if isinstance(why, str) else None)

    @api.post("/login")
    async def login(request: Request):
        form = request.scope.get("sdp.form", {})
        password = form.pop("password", "")
        local = arrived_locally(request.scope, settings.gateway)
        attempt = limiter.begin(LOCAL_KEY if local else (request.client.host if request.client else None))
        if attempt is None:
            return login_page(429, LIMITED)
        channel = "local" if local else "remote"

        def ask(session):
            reply = session.login(password, channel=channel)
            number = reply.get("session") if isinstance(reply, dict) else None
            return session.token, number

        # The place in the limiter is given back on every way out (a busy bound, any answer, a request cancelled while it waits), and kept as a failure only for a wrong password.
        failed = False
        try:
            outcome = await (local_logins if local else remote_logins).run(lambda: call_broker(read_client, ask))
            password = None
            if outcome is BUSY_GATE:
                return login_page(503, BUSY)
            kind, value = outcome
            if kind == "error":
                failed = value.code == "unauthorized"
                if failed:
                    return login_page(403, WRONG_PASSWORD)
                return login_page(429 if value.code == "throttled" else 503, words.sentence(value))
        finally:
            limiter.end(attempt, failed=failed)
        token, number = value if isinstance(value, tuple) and len(value) == 2 else (None, None)
        if not isinstance(token, str) or not token:
            return login_page(503, words.code_sentence("bad_reply"))
        # The broker's number of the session names it to the scheduler (`web-<number>`); a reply without a usable one leaves the Queue's actions refused, nothing else.
        if not isinstance(number, int) or isinstance(number, bool) or not 0 <= number < 10 ** 12:
            number = None
        old_id = request.scope.get("sdp.session_id")
        if old_id:
            sessions.forget(old_id)
        session_id, session = sessions.create(token, number)
        response = RedirectResponse(chat_address(session), status_code=303)
        response.headers.append("set-cookie", f"{guard.COOKIE_NAME}={session_id}; {COOKIE_ATTRIBUTES}")
        return response

    @api.post("/logout")
    async def logout(request: Request):
        session_id, _ = current(request)
        session = sessions.forget(session_id) if session_id else None
        if session is not None:
            done = await logouts.run(lambda: call_broker(lambda: read_client(session.token), lambda client: client.logout()), wait_seconds=limits.logout_wait_seconds)
            if done is BUSY_GATE:
                log.warning("a logout could not be passed on to the broker: its bound stayed full")
                return to_login(request, "logged_out_broker_busy", clear_cookie=True)
        return to_login(request, "logged_out", clear_cookie=True)

    @api.api_route("/", methods=["GET", "HEAD"])
    async def home(request: Request):
        """The web UI opens on the Chat window: a redirect to the login's Chat address (`chat_address`), the login page without a session."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))
        return RedirectResponse(chat_address(session), status_code=303)

    def of_sources(listed, runs, failed=False):
        """What the Overview and its parts draw of the sources (`listed`, rows of `overview.sources_block`) from what is kept, with the block of the runs: `rows`, `total`, `running` and the head's `stamp`: `at` (when the oldest figure was read, or None), `failed` (`failed`, or a read of the background reader) and, while that reader works, how many sources it has `done` of `total`. The reader's state is taken first, so that a part that says it is done draws all it read."""
        state = reader.state()
        rows, total = overview.kept_rows(listed, figures.answer, runs)
        at = figures.oldest([row["name"] for row in listed if row["href"]])
        return {"rows": rows, "total": total, "running": overview.running_rows(runs, rows), "stamp": {**state, "at": at, "failed": failed or state["failed"]}}

    @api.api_route("/overview", methods=["GET", "HEAD"])
    async def overview_page(request: Request):
        """The Overview, drawn from the kept figures (`kept`); the sources' missing and old ones are read in the background (`reading`). `?fresh=1` marks every figure out of date, starts that reader and leads back here."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))
        fresh = kept.wants_fresh(request)
        ask = kept.Reader(session.kept, lambda verb, fields: call_broker(lambda: read_client(session.token), lambda made: actions.call(made, verb, fields)))

        def read_all():
            # One after the other in one worker: a page takes one place of the bound. A session that has ended stops the reads; the broker is asked first, since every figure can be a kept one.
            error = queue.broker_session_error(context, session)
            if error is not None and session_ends(error):
                return {"session": ("error", error)}
            answers = {}
            if fresh and request.method == "GET":
                session.kept.outdate()
            elif not fresh:
                for verb in overview.READ_VERBS:
                    answers[verb] = ask(verb, overview.READ_FIELDS.get(verb, {}))
                    if answers[verb][0] == "error" and session_ends(answers[verb][1]):
                        return answers
            # A HEAD (a prefetch, a proxy) starts nothing.
            if request.method == "GET":
                reader.go_on(session.token)
            return answers

        answers = await pages.run(read_all)
        if answers is BUSY_GATE:
            return frame("busy.html", "overview", session, 503, title="Overview", line=BUSY)
        for outcome, value in answers.values():
            if outcome == "error" and session_ends(value):
                sessions.forget(session_id)
                return to_login(request, why(value), clear_cookie=True)
        if fresh:
            return RedirectResponse("/overview", status_code=303)
        blocks = overview.build(answers)

        # The workers' state is that of the last ping: the live part brings the one of now.
        pinged = session.kept.answer("worker.list", ping=True)
        workers = overview.build_block("worker.list", pinged) if pinged else blocks["worker.list"]
        return frame(
            "overview.html", "overview", session, title="Overview", blocks=blocks, workers=workers if workers["ok"] else blocks["worker.list"],
            **of_sources(blocks["source.list"]["rows"] if blocks["source.list"]["ok"] else [], blocks["run.list"], ask.failed),
        )

    context = Context(
        render=render, frame=frame, asked_frame=asked_frame, current=current, to_login=to_login, sessions=sessions, pages=pages, pieces=Gate(limits.piece_workers), tails=Gate(limits.tail_workers),
        action_places=threading.BoundedSemaphore(limits.action_workers), cancel_places=threading.BoundedSemaphore(limits.cancel_workers), broker=broker, limits=limits, clock=clock,
        reading=reader, scheduler=scheduler, door=Gate(limits.door_workers), downloads=threading.BoundedSemaphore(limits.download_workers),
        assistant=assistant, chat_gate=Gate(limits.chat_workers), chat_images=Gate(limits.chat_image_workers),
    )
    @api.api_route("/status", methods=["GET", "HEAD"])
    async def status_part(request: Request):
        """The top bar's live indicators, a part of the page asked by htmx after the page has loaded (see `status`). A full bound answers 204, which leaves the grey placeholders as they are."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))
        made = await indicators.run(lambda: status.read(lambda: queue.broker_session_error(context, session, timeout=status.STATUS_SECONDS), scheduler, assistant))
        if made is BUSY_GATE:
            return Response(status_code=204)
        if isinstance(made, status.SessionEnded):
            sessions.forget(session_id)
            return to_login(request, why(made.error), clear_cookie=True)
        return render("_status.html", indicators=made)

    @api.get("/settings/deployment")
    async def deployment_settings(request: Request):
        """The settings box's section "This deployment" (`_settings_deployment.html`): the read-only query limit for chats, the switch of generated chat titles and the installed and tested Claude Code versions from one `chat.settings`, and the forms that change them: through the pending page for the limit (the management password asked there, a step-up action) and the switch (a write action, no password), with one click for the install (`claude_install`, no pending page); the login's install that runs or ended is drawn under its form. A part the box asks the first time it is opened, so that no page waits for it; a full bound answers the part with a line, a session the broker has ended the usual way to the login."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))
        answer = await indicators.run(lambda: call_broker(lambda: read_client(session.token), lambda made: actions.call(made, "chat.settings", {})))
        if answer is BUSY_GATE:
            model = {**pages_data.query_limit_model("ok", None), "failure": pages_data.QUERY_LIMIT_BUSY}
            titles = {**pages_data.auto_title_model("ok", None), "failure": pages_data.AUTO_TITLE_BUSY}
            claude = {**pages_data.claude_code_model("ok", None), "failure": pages_data.CLAUDE_CODE_BUSY}
        else:
            kind, value = answer
            if kind == "error" and session_ends(value):
                sessions.forget(session_id)
                return to_login(request, why(value), clear_cookie=True)
            model = pages_data.query_limit_model(kind, value)
            titles = pages_data.auto_title_model(kind, value)
            claude = pages_data.claude_code_model(kind, value)
        connections = None if answer is BUSY_GATE else pages_data.connections_model(*answer)
        return render("_settings_deployment.html", connections=connections, limit=model, titles=titles, claude=claude, install=claude_install.install_model(session.claude_install, "settings"), form_token=session.form_token)

    def prompt_model(kind, value):
        """The starting prompt's box (`_settings_prompt.html`) from an answer of `chat.settings`: `instructions` and `queue` (the saved part, else the built-in one), `problem` (why the saved prompt cannot be shown, cleaned; the built-in texts are shown then) and `failure` (the sentence of a failed read or of an answer of another shape: no form)."""
        model = {"instructions": None, "queue": None, "problem": None, "failure": None}
        if kind != "ok":
            model["failure"] = words.sentence(value)
            return model
        try:
            prompt = pages_data._data(value).get("prompt")
            builtin, saved, problem = prompt.get("builtin"), prompt.get("saved"), prompt.get("problem")
            shown = builtin if saved is None else saved
            if not all(isinstance(part.get(name), str) for part in (builtin, shown) for name in ("instructions", "queue")) or not (problem is None or isinstance(problem, str)):
                raise TypeError
        except (AttributeError, TypeError, pages_data.ShapeError):
            model["failure"] = pages_data.SHAPE_SENTENCE
            return model
        model.update(instructions=shown["instructions"], queue=shown["queue"], problem=None if problem is None else pages_data.text(problem[:pages_data.ERROR_TEXT_MAX_CHARS]))
        return model

    def read_prompt(session):
        return call_broker(lambda: read_client(session.token), lambda made: actions.call(made, "chat.settings", {}))

    @api.get("/settings/prompt")
    async def prompt_box(request: Request):
        """The starting prompt's floating box, asked by "Edit starting prompt…" of the settings box: the prompt new chats get, from `chat.settings`, in a form that posts to `POST /settings/prompt`. A full bound answers the box with a line, a session the broker has ended the usual way to the login."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))
        answer = await indicators.run(lambda: read_prompt(session))
        if answer is BUSY_GATE:
            return render("_settings_prompt.html", prompt={"failure": PROMPT_BUSY}, message=None, form_token=session.form_token)
        kind, value = answer
        if kind == "error" and session_ends(value):
            sessions.forget(session_id)
            return to_login(request, why(value), clear_cookie=True)
        return render("_settings_prompt.html", prompt=prompt_model(kind, value), message=None, form_token=session.form_token)

    @api.post("/settings/prompt")
    async def prompt_save(request: Request):
        """Save the starting prompt of new chats with one click (`chat.prompt`, a write action: no pending page), or with `reset=1` go back to the built-in one; the box is answered again, with the prompt read afterwards and a line saying what was done, or with the texts as posted and why nothing was saved."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))
        form = request.scope.get("sdp.form", {})
        reset = form.get("reset") == "1"
        posted = {name: str(form.get(name, "")).replace("\r\n", "\n") for name in ("instructions", "queue")}

        def again(message, prompt=None):
            return render("_settings_prompt.html", prompt=prompt or {**posted, "problem": None, "failure": None}, message=message, form_token=session.form_token)

        if not reset:
            for name, label in (("instructions", "Instructions"), ("queue", "The queue instructions")):
                if len(posted[name].encode("utf-8", "surrogatepass")) > actions.CHAT_PROMPT_MAX_BYTES:
                    return again(f"{label} is longer than 10,000 bytes; nothing was saved.")
        fields = {"reset": True} if reset else posted
        answer = await indicators.run(lambda: call_broker(lambda: read_client(session.token), lambda made: actions.call(made, "chat.prompt", fields)))
        if answer is BUSY_GATE:
            return again(PROMPT_BUSY_SAVE)
        kind, value = answer
        if kind == "error":
            if session_ends(value):
                sessions.forget(session_id)
                return to_login(request, why(value), clear_cookie=True)
            return again(words.sentence(value))
        message = "Reset. New chats get the built-in prompt." if reset else "Saved. New chats use it."
        read = await indicators.run(lambda: read_prompt(session))
        model = prompt_model(*read) if read is not BUSY_GATE else {"failure": PROMPT_BUSY}
        if model["failure"] is not None and not reset:
            model = None
        return again(message, model)

    @api.get("/overview/live")
    async def overview_live(request: Request):
        """The Overview's live figures, a part of the page asked by htmx once the page has loaded (see `overview.read_live`): the queue's line, which takes the place of its placeholder, and the GPU workers' states, the runs alive and the cells of each source's row, drawn from what is kept, out of band. `?quiet=1`: the page had nothing else that needs attention, so the part says so when the queue has nothing either. A full bound answers 204, which leaves the page as it is. The broker's reads are the kept ones where there are any (`kept`); when reading one again failed, the page's stamp says so, out of band. When the runs show a source's figures out of date, the background reader is started, and the stamp sent then makes the page follow it."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))

        def ask_broker(verb, fields, timeout=overview.LIVE_SECONDS):
            return call_broker(lambda: broker(token=session.token, timeout=timeout), lambda made: actions.call(made, verb, fields))

        ask = kept.Reader(session.kept, ask_broker, ends=kept.code_ends)
        quiet = request.query_params.get("quiet") == "1"

        def work():
            made = overview.read_live(lambda: queue.broker_session_error(context, session, timeout=overview.LIVE_SECONDS), scheduler, ask)
            if isinstance(made, overview.LiveSessionEnded) or made["listed"] is None:
                return made
            reader.go_on(session.token)
            # Drawn last: the workers can take seconds to answer, while the page follows the background reader.
            return {**made, **of_sources(made["listed"], made["runs"], ask.failed)}

        made = await live.run(work)
        if made is BUSY_GATE:
            return Response(status_code=204)
        if isinstance(made, overview.LiveSessionEnded):
            sessions.forget(session_id)
            return to_login(request, why(made.error), clear_cookie=True)
        return render("_overview_live.html", live=made, quiet=quiet, refresh_failed=ask.failed, form_token=session.form_token)

    @api.get("/overview/figures")
    async def overview_figures(request: Request):
        """What is kept of the sources, asked by the Overview's stamp while the background reader works (`_overview_figures.html`), with the last list of runs any page asked for."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))

        def work():
            error = queue.broker_session_error(context, session, timeout=overview.LIVE_SECONDS)
            if error is not None:
                return {"error": error}
            blocks = [overview.build_block(verb, answer) if answer else {"ok": False} for verb, answer in (("source.list", figures.answer("source.list")), ("run.list", figures.runs()))]
            return {**of_sources(blocks[0]["rows"] if blocks[0]["ok"] else [], blocks[1]), "column": management.column(figures, None)}

        made = await followers.run(work)
        if made is BUSY_GATE or "error" in made:
            if made is not BUSY_GATE and kept.code_ends(made["error"]):
                sessions.forget(session_id)
                return to_login(request, why(made["error"]), clear_cookie=True)
            return render("_overview_stamp.html", stamp={"reading": True, "total": None, "failed": False})
        return render("_overview_figures.html", form_token=session.form_token, **made)

    @api.get("/overview/source")
    async def overview_source(request: Request):
        """One source's row of the Overview read again (`?name=`, one of `source.list`'s; see `overview.read_row`), asked by htmx from the row's refresh button and answered out of band: the row's cells, the runs alive and the total size. When it failed, a full bound included, the page keeps its figures and its stamp says so."""
        session_id, session = current(request)
        if session is None:
            return to_login(request, clear_cookie=bool(session_id))

        def ask_broker(verb, fields):
            return call_broker(lambda: read_client(session.token), lambda made: actions.call(made, verb, fields))

        ask, fresh = kept.Reader(session.kept, ask_broker, ends=kept.code_ends), kept.Reader(session.kept, ask_broker, fresh=True, ends=kept.code_ends)
        name = request.query_params.get("name")

        def work():
            made = overview.read_row(lambda: queue.broker_session_error(context, session, timeout=overview.LIVE_SECONDS), name, ask, fresh, session.kept.answer)
            session.kept.save()
            return made

        made = await live.run(work)
        if made is BUSY_GATE or made is None:
            return render("_stamp_failed.html", refresh_failed=True)
        if isinstance(made, overview.LiveSessionEnded):
            sessions.forget(session_id)
            return to_login(request, why(made.error), clear_cookie=True)
        return render("_overview_source.html", made=made, refresh_failed=fresh.failed, form_token=session.form_token)

    # The Queue's routes first: `/queue/auto-accept` and `/queue/running-rows` before `/queue/<job id>`.
    hooks = queue.install(api, context)
    # Before the Management pages: `/databases/setup` would otherwise be read as a database's name.
    setup_db.install(api, context)
    management.install(api, context, hooks)
    llm_setup.install(api, context)
    setup_source.install(api, context)
    setup_source_change.install(api, context)
    indexes.install(api, context)
    config_editor.install(api, context)
    # Before the Chat window: `/chat/claude-code` would otherwise be read as a chat's id.
    claude_install.install(api, context)
    chat.install(api, context)

    guarded = guard.Guard(api, settings=settings, sessions=sessions, body_max=limits.body_max, body_seconds=limits.body_seconds, clock=clock)
    # For a test, which waits for the background reader (`reading.Reading.wait`).
    guarded.reading = reader
    return guarded


def from_environment():
    """The application the container runs, with the settings of its environment and a client of the broker's socket. Exits with one line when a setting is missing or malformed."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    try:
        settings = config.load_settings(os.environ)
    except config.ConfigError as error:
        raise SystemExit(f"Error: {error.message}") from None

    def broker(token=None, timeout=BROKER_SECONDS):
        # A read is given `Limits.read_seconds`; a state-changing call None, no time limit: it can last many minutes and must not be cut.
        return broker_client.Client(settings.socket_path, timeout=timeout, token=token)

    return create_app(settings, broker=broker, scheduler=Scheduler(settings.queue_socket, settings.results), assistant=Assistant(settings.chat_socket))
