"""The Management pages besides the Overview, the way an action travels from a form to its outcome, and the output view of a run; `install(api, context)` adds their routes to the application of `app.create_app`.

Pages, each read in one worker of the pages' bound, each block failing on its own; the Sources and Services pages and their parts are drawn from the kept figures (`kept`, one set for every login: read again on `?fresh=1`, after an action that changes them and after a run's end):

- `GET /sources` and `GET /sources/<name>` (a plain name, else not found): one source (of `source.list`), the one named or the first with a plain name: its ingestion state (`source.status`), the finished files per stage (`source.progress`), the runs (`run.list`, for the stages that run now), the error logs (`source.error_logs`, once per profile of the source among `postgres_ingest`, `postgres_ml`, `mongo_ingest`; one too large to send is answered with the terminal command to use instead), its settings (`source.settings`, from which `graph` builds its execution graph) and the files of its folders (`source.size`, with the Overview's short time limit: its size and its dumps folder's file count), shown as a head row (its figures and states, `source_stats`, and a menu: Reconfigure…, Edit the graph…, Add classifiers…, Create indexes…, Remove the source…) and five tabs (`?tab=`: Pipeline, Files & loads, Errors, Configuration, Config files; `pipeline`, the old name of the first, is the graph; every tab but Config files is rendered, the others hidden, so each read still fails in one place only). Config files (`config_editor`: the source's own files under config/) is read and rendered only when it is open. Pipeline: the graph's steps with their states drawn from those reads (`graph_model`), and beside it the panel of one step (`chosen_step`: the one of `?step=`, else one of the profile `?run=` names, else the first that needs attention): its details, and its one button, Run with the profile's inputs folded (`run_form`), Follow the run while it runs, or Download for the files of a Hugging Face source not downloaded. Files & loads: `files_matrix` and `loads_rows`. `GET /sources/_rail`: the sizes and dots of the sources in the window's left column (`column`, drawn with every page of the window from what is kept), the runs alive and their number, read after the page has loaded (`read_rail`).
- `GET /services`: the databases, set up or not, with their state (`db.status`) and the setup check's result (`db.verify`), the MCP servers and the query scheduler, and the GPU workers (`worker.list` without a ping, so nothing waits), one row each (`service_rows`) with the actions that apply to it; the inputs of an action (a start's admin password, a worker's fields, the session's database admin password) in side panels. A worker's row says "checking…" until `GET /workers/state` (a part asked once the page has loaded, on a bound of its own) pings the workers and answers each one's state: responding, with its SDP version, GPU image and the run in hand (a link when `run.list` lists it as a recorded run), or not responding and why; the row's Check asks the same address with `?name=<worker>`, which pings that worker alone, past the kept figures, and redraws its row. The outcome of `worker.add` shows the one line to run on the GPU machine with Copy, and Done back to this page. `GET /databases`, `GET /databases/<database>` (one of the three, else not found) and `GET /workers`, the pages it replaced, lead to it. The `ml` form of a source's page offers "Run on" its workers (`run.start`'s `worker`), and while a recorded run of `ml` on a worker is alive the source's classifier steps carry the worker's name.
- `GET /runs`: `run.list` (`runs_rows`). `GET /runs/<run id>` (either form of a run id, else not found; `?offset=` where a view starts; without it, at the log's end): the run's facts, a cancel form while it is alive, and the output view.
- `GET /system`: four tabs (`?tab=`, only the open one read and drawn): Health (whether each part of the deployment runs, `health_rows`, and in the head one sentence of it and the figures' age), Activity (the newest 200 lines of the audit log), Config files (`config_editor`: those of no source; `?file=` of a source's file leads to its page) and Permissions (the table of actions by class).

An action, the same for every state-changing one (the Queue's actions too when posted here, a change of auto-accept always: a job's buttons in the Queue window act at once instead, through `queue`'s `POST /queue/act` and the same thread; with what `queue` adds through its `Hooks`: how their pending action is made and shown, and the thread that runs them, which asks the broker whether the session lives before it asks the scheduler): `POST /pending` with the form (`action` names the table's entry) is checked against the table without asking the broker and kept as a pending action of the session (`work.SessionWork`), answered with a redirect to `GET /pending/<id>`, which shows the `sdp` command, every input (a secret as dots), what a destructive verb destroys, and for a step-up entry a field for the management password. `POST /pending/<id>/confirm` carries that password or nothing; the pending action is taken out of the session before anything is awaited, so two confirms at once start one call. The call runs in a thread of its own, not tied to the request, under a bound of its own (`Limits.action_workers`; a cancel under `Limits.cancel_workers`, so that it gets through while long actions run; "busy" when full), through a client WITHOUT a time limit, and writes its outcome; the confirm waits for it up to `Limits.action_wait_seconds`: a refusal that came at once is shown on the pending page (`step_up_failed` and `step_up_required` put the action back, `unauthorized` and `session_ended` end the session), anything else is a redirect to `GET /actions/<id>`, which shows "under way" (an htmx poll every 2 seconds) and then the outcome. A broker that cannot be reached is an outcome there, not a logout: the pending and outcome pages ask it whether it still knows the session, as every page of the window does, and only its answer that it does not ends the session.

The output view (`GET /runs/<run id>/output?offset=<n>&view=<id>`, an htmx partial; see `output`): each answer carries the next request itself. The first request of a view that starts from the log's end asks the broker twice: for the log's size, then for the last piece. Pieces of log files go through a bound of their own (`Limits.piece_workers`) and tails of Docker through another (`Limits.tail_workers`), apart from the pages', and are answered "busy, trying again" when theirs is full. A request for an offset below what the view has shown appends nothing and stops the view; a view that stops on an error shows its unfinished line first. An htmx poll of an outcome that is no longer kept gets a part that says so and polls no more. A request of htmx whose session has ended gets an empty answer with `HX-Redirect` to the login page. Every route here answers GET only (a HEAD is 405): a GET of a run page makes an output view's state, and a HEAD must change nothing.
"""

import logging
import math
import re
import threading
import time
from functools import partial

import anyio
from fastapi import Request
from fastapi.responses import PlainTextResponse, RedirectResponse, Response

from social_data_pipeline.webui import actions, config_editor, graph, kept, output, overview, pages, queue, status, words
from social_data_pipeline.webui.setup_source_change import NotUsable, checked_settings
from social_data_pipeline.webui.calls import BUSY_GATE, SESSION_ENDING_CODES, Gate, call_broker, session_ends, why
from social_data_pipeline.webui.work import ID_PATTERN, VIEW_ID_PATTERN, Outcome, View, new_id

BUSY = "The web UI is busy with other requests: try again in a moment."
ACTIONS_BUSY = "The web UI already runs as many actions as it runs at once: confirm again when one of them has ended."
STEP_UP_MISSING = "Type the management password to confirm this action."
CONFIRM_REFUSED = "The confirmation carried a field it does not take."
FORM_REFUSED = "The action was not taken: a field of the form was refused. Nothing was sent to the broker."
VIEW_CLOSED = "This output view was closed because newer ones were opened in this session: reload the page to follow the output again."
VIEW_BEHIND = "This request asked for output this view has already shown, so nothing was added: reload the page to follow the output again."
OUTCOME_GONE = "This outcome is no longer kept: the session keeps the newest 32. The action itself was not changed by that."
OUTPUT_BUSY = "The web UI is busy: trying again in a moment."
NOT_FOUND = "Not found.\n"
OFFSET_PATTERN = r"[0-9]{1,16}"
RETRY_CODES = ("step_up_failed", "step_up_required")
# The title of a pending restart and of its outcome (a db.stop with the steps that follow it).
RESTART_TITLE = "Restart to apply"


def _title(action, then):
    """The title of a pending action or an outcome: a restart's own, else the table entry's."""
    return RESTART_TITLE if action.name == "db.stop" and then else action.title
RUN_PAGE_LIST_LIMIT = 1000
# The actions that leave the kept figures as they are: a run's end marks its source's out of date (`kept.Kept.see_runs`).
RUN_ACTIONS = frozenset({"run.start", "run.cancel"})
# The actions that change no source's figures, which are counted from the sources' files, their settings and the databases' state files: what they mark out of date is the rest. Every action of neither set marks everything, unless it names a source (`changed_sources`).
NO_SOURCE_ACTIONS = frozenset({
    "db.start", "db.stop", "db.setup_jobs", "db.unsetup_jobs", "db.setup_mcp", "db.unsetup_mcp", "worker.add", "worker.remove", "chat.connect", "chat.query_limit", "chat.auto_title", "chat.claude_code", "chat.prompt",
    "session.set_db_password", "session.clear_db_password", "session.check_password",
})
# The time limit of the state part of the Services page's GPU workers (`GET /workers/state`): above the 10 s that `worker.list` waits for a worker that does not answer its ping.
WORKER_STATE_SECONDS = 20
AUDIT_LINES = 200
# The tabs of a source's page and of the System page (`?tab=`); the first is the one shown without one.
SOURCE_TABS = ("graph", "files", "errors", "configuration", "config")
# The old name of the source page's first tab, still taken.
SOURCE_TAB_ALIASES = {"pipeline": "graph"}
SYSTEM_TABS = (("health", "Health"), ("activity", "Activity"), ("config", "Config files"), ("permissions", "Permissions"))
# The classes of the table of actions on the Permissions tab: what one means.
PERMISSIONS = (("read", "Read", "any logged-in session"), ("write", "Write", "asks to confirm, or saves with one click"), ("step_up", "Step-up", "asks for the management password again"))
# The states of a run on the Runs page and on its own page: the kit's `.st` class, the words, and what they mean where the words alone do not say it; a finished run's depend on its exit code (`runs_rows`).
RUN_STATES = {
    "starting": ("run", "starting", None), "running": ("run", "running", None), "cancelled": ("", "cancelled", None),
    "detached": ("wait", "detached", "It still runs, but what started it is gone: its end will not be recorded."),
    "lost": ("wait", "lost", "It does not run any more, and its end was not recorded."),
    "unknown": ("wait", "unknown", "Docker cannot be asked whether it still runs."),
    "unreadable": ("wait", "unreadable", "Its record cannot be read."),
}
# A graph step's state: its icon and word (`graph_model`).
STEP_STATES = {"done": ("✓", "done"), "run": ("▶", "running"), "fail": ("✕", "failed"), "queued": ("…", "waiting"), "idle": ("○", "not run")}
# The Management page each action belongs to.
ACTIVE = {"run.start": "sources", "source.remove": "sources", "run.cancel": "runs", "source.add": "add-source", "source.configure": "sources", "source.add_classifiers": "sources", "chat.connect": "chat:list", "chat.query_limit": "chat:list", "chat.auto_title": "chat:list", "chat.claude_code": "chat:list", "worker.add": "services", "worker.remove": "services"}

log = logging.getLogger("social_data_pipeline.webui")


def source_of(action, fields):
    """The source an action of a source's page is about, whose row the left column marks on its confirm and outcome pages; None for any other action."""
    return fields.get("source") or fields.get("name") if ACTIVE.get(action) == "sources" else None


def changed_sources(name, fields):
    """The sources whose figures an action changes, as `kept.Kept.outdate` takes them: the one it names, none for `NO_SOURCE_ACTIONS`, None (every one) for any other."""
    if name in NO_SOURCE_ACTIONS:
        return ()
    if name.startswith("source.") or name == "db.create_indexes":
        return (fields.get("source") or fields["name"],)
    return None


def _not_found():
    return PlainTextResponse(NOT_FOUND, status_code=404)


def _offset(value, default=0):
    """An offset from a query: the default when absent, None when it is not 1 to 16 digits of at most 2**53."""
    if value is None:
        return default
    if not re.fullmatch(OFFSET_PATTERN, value) or int(value) > actions.LOG_OFFSET_MAX:
        return None
    return int(value)


def _is_htmx(request):
    return request.headers.get("hx-request") == "true"


def output_href(run_id, offset, view_id):
    return f"/runs/{run_id}/output?offset={offset}&view={view_id}"


def pending_model(pending, now, seconds):
    """What the pending page shows of a pending action."""
    action = actions.TABLE[pending.action]
    fields = pending.fields or {}
    return {
        "id": pending.id,
        "title": _title(action, pending.then),
        "verb": action.name,
        "command": action.command(fields) if action.command else None,
        "no_command": action.form if action.command is None else None,
        "inputs": actions.shown_inputs(action, fields),
        "destroys": action.destroys(fields) if action.destroys else None,
        "step_up": pending.step_up,
        "terminal_asks": action.terminal_asks,
        "note": action.note,
        "also": action.also(fields) if action.also else None,
        "warns": action.warns(fields) if action.warns else None,
        "then": _then_model(pending),
        "writes": action.writes(fields) if action.writes else None,
        # The statements a page worked out when it kept the action (a tuple of lines; the index build's), shown as they are.
        "preview": pending.shown if isinstance(pending.shown, tuple) else None,
        "changes": None,
        # A setup's change keeps its own lines and the list of what changes, made with the values it started from (`setup_db`).
        **({key: pending.shown[key] for key in ("writes", "changes") if key in pending.shown} if isinstance(pending.shown, dict) and pending.action == "db.setup" else {}),
        "minutes_left": max(1, math.ceil((seconds - (now - pending.created)) / 60)),
        "queue": False,
    }


def _then_model(pending):
    """What the pending page says of the steps that follow (`Pending.then`), in order: each one's command and what else it does, or None."""
    if not pending.then:
        return None
    steps = []
    for name, fields in pending.then:
        action = actions.TABLE[name]
        steps.append({"title": action.title, "command": action.command(fields), "also": action.also(fields) if action.also else None})
    return steps


def comma_list(form, name):
    """`form` with the comma-separated text posted under the plain name `name` (Add a worker's GPUs) posted as that list's items instead (`name[0]`, `name[1]`, ...: the scheme `actions.parse_form` reads); an empty text posts no item."""
    if not isinstance(form.get(name), str):
        return form
    form = dict(form)
    items = [item.strip() for item in form.pop(name).split(",") if item.strip()]
    return {**form, **{actions.form_name(name, index): item for index, item in enumerate(items)}}


# What a `worker add` that succeeded prints (`sdp.py` `do_worker_add`): the SDP version of the clone to run it in, then the one line that starts the worker on the GPU machine.
WORKER_ADDED_VERSION = re.compile(r"^\s*On the GPU machine, in a clone of SDP (\S+), run:\s*$", re.MULTILINE)
WORKER_START_LINE = re.compile(r"^\s*(python sdp\.py worker start (\S+) --shared-folder \S.*?)\s*$", re.MULTILINE)


def worker_added(outcome):
    """For a `worker add` that ended with exit code 0: {"name", "version", "start_line"} read from its output, which the outcome shows instead of the output; None for any other outcome, or when the output does not hold both lines (the output is then shown as it is)."""
    if outcome.action != "worker.add" or outcome.kind != "result" or outcome.exit_code != 0 or not isinstance(outcome.output, str):
        return None
    version, line = WORKER_ADDED_VERSION.search(outcome.output), WORKER_START_LINE.search(outcome.output)
    if version is None or line is None:
        return None
    return {"name": line[2], "version": version[1], "start_line": line[1]}


# What a `worker remove` that succeeded prints first (`sdp.py` `do_worker_remove`).
WORKER_REMOVED = re.compile(r"^\s*Worker (\S+) removed \(", re.MULTILINE)


def worker_removed(outcome):
    """For a `worker remove` that ended with exit code 0: {"name"} read from its output, which the outcome shows instead of the output; None for any other outcome, or when the output does not hold that line."""
    if outcome.action != "worker.remove" or outcome.kind != "result" or outcome.exit_code != 0 or not isinstance(outcome.output, str):
        return None
    line = WORKER_REMOVED.search(outcome.output)
    return None if line is None else {"name": line[1]}


def outcome_model(outcome):
    """What the outcome page shows of an outcome."""
    action = actions.TABLE[outcome.action]
    return {
        "worker_added": worker_added(outcome),
        "worker_removed": worker_removed(outcome),
        "id": outcome.id,
        "title": _title(action, outcome.then),
        "command": outcome.command,
        "running": not outcome.done,
        "kind": outcome.kind,
        "exit_code": outcome.exit_code,
        "output": outcome.output,
        "errors": outcome.errors,
        "run_href": "/runs/" + outcome.run_id if outcome.run_id and actions.is_run_id(outcome.run_id) else None,
        "run_id": outcome.run_id,
        "run_label": outcome.run_label,
        "sentence": outcome.sentence,
        "field": outcome.field,
        "op": action.op,
        "gone": None,
        "queue": action.door is not None,
        "verb": action.name,
        "door": outcome.door,
        "back": outcome.back,
        "then": [dict(step, run_href="/runs/" + step["run_id"] if step["run_id"] and actions.is_run_id(step["run_id"]) else None) for step in outcome.then] if outcome.then else None,
    }


# The fix of a finding of `db.verify` that the web UI can do itself: the restart of one service (`setup.verify`).
RESTART_FIX = re.compile(r"sdp db stop ([a-z-]+) && sdp db start \1")


def restart_of(finding):
    """The service whose restart is the fix of a finding of the setup check, or None."""
    fix = RESTART_FIX.fullmatch(finding["fix"])
    return fix[1] if fix and fix[1] in actions.SERVICES else None


def service_rows(status, checks):
    """The Databases rows of the Services page from the status's block (ok) and the setup check's results by name: PostgreSQL, the legacy one, last. A row: `db` (None for a name that is not one of the three), `title`, `state` (`running`, `stopped`, `unset`), `check` (its result or None) and, set up, `ports`, `path` and `admin_user`."""
    rows = [dict(row, state="running" if row["running"] else "stopped", check=checks.get(row["db"])) for row in status["rows"]]
    rows += [{"db": name, "title": pages.DATABASE_NAMES[name], "state": "unset", "check": checks.get(name)} for name in actions.DATABASES if name not in status["configured"]]
    order = ("starrocks", "mongo", "postgres", None)
    return sorted(rows, key=lambda row: order.index(row["db"]))


def _first_ending(answers):
    """The first error of a page's answers that ends the session, or None. A source's size (`size`) has a short time limit of its own, so for it only the broker's word does (`kept.code_ends`)."""
    return next((value for key, (kind, value) in answers.items() if kind == "error" and (kept.code_ends if key == "size" else session_ends)(value)), None)


def install(api, ctx, queue_hooks):
    """Add the routes of this module to `api`, with what `ctx` (an `app.Context`) gives; the Queue's actions go through `queue_hooks` (`queue.Hooks`)."""
    limits = ctx.limits

    def is_queue(name):
        return actions.TABLE[name].door is not None

    def active_of(name):
        return queue_hooks.active(name) if is_queue(name) else ACTIVE.get(name, "services")

    def asker(session):
        def ask(name, fields=None, timeout=None):
            return call_broker(lambda: ctx.broker(token=session.token, timeout=timeout or limits.read_seconds), lambda made: actions.call(made, name, fields or {}))

        return ask

    def plan_of(*requests):
        """A plan that asks (key, name, fields) one after the other and stops once the session has ended."""

        def plan(ask):
            answers = {}
            for key, name, fields in requests:
                answers[key] = ask(name, fields)
                if answers[key][0] == "error" and session_ends(answers[key][1]):
                    break
            return answers

        return plan

    async def page(request, active, title, template, plan, build, keeps=None, marked_too=("source.size",)):
        """A page read with `plan` in a worker of the pages' bound and drawn by `build`, once the broker, asked first, still knows the session (`queue.broker_session_error`): the page's figures and the left column's can all be kept ones. `keeps`: it is drawn from the kept figures (`kept`), its head says how old they are, and `?fresh=1` reads again the page's own ("own") or all that are of no source, marked out of date ("all"). `marked_too`: the reads whose kept answer is taken although it is out of date (`kept.Reader`)."""
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        fresh = kept.wants_fresh(request)
        ask = kept.Reader(session.kept, asker(session), fresh=fresh and keeps == "own", marked_too=marked_too)

        def read():
            error = queue.broker_session_error(ctx, session)
            if error is not None and session_ends(error):
                return {"session": ("error", error)}
            if fresh and keeps == "all":
                # Neither of these pages (Services, Health) shows a source's figures: the disks are not read for them.
                session.kept.outdate(())
            return plan(ask)

        answers = await ctx.pages.run(read)
        if answers is BUSY_GATE:
            return ctx.frame("busy.html", active, session, 503, title=title, line=BUSY)
        ending = _first_ending(answers)
        if ending is not None:
            ctx.sessions.forget(session_id)
            return ctx.to_login(request, why(ending), clear_cookie=True)
        return ctx.frame(template, active, session, title=title, **({"stamp": kept.stamp(request, ask)} if keeps else {}), **build(session, answers))

    # ── sources ──

    def source_tab(request):
        tab = request.query_params.get("tab")
        tab = SOURCE_TAB_ALIASES.get(tab, tab)
        return tab if tab in SOURCE_TABS else SOURCE_TABS[0]

    def source_marked_too(request):
        """The reads of a Sources page whose kept answer is taken although it is out of date: the size, and on the tab Config files, which shows none of them but in the head, every one of the source, so that a file opened after a save waits for no disk."""
        return (*kept.SOURCE_FIGURES, "source.error_logs") if source_tab(request) == "config" else ("source.size",)

    def source_config_file(request, name):
        """The file `?file=` names among those of the source `name`, relative to config/, or None without one."""
        file = request.query_params.get("file")
        return None if file is None else f"sources/{name}/{file}"

    def source_plan(request, chosen):
        """The reads of a Sources page: the list, then for the source `chosen(list answer)` names (None: none) the runs (before the source's figures: they say which kept ones are out of date), its state, finished files, files to run, its settings, its folders' files (what is kept although it is out of date, else in the Overview's time limit: a huge tree costs a missing size and count, never a slow page or the session, and the background reader reads it), the GPU workers (the `ml` form's "Run on"), its error logs and, only when its tab Config files is open, its configuration files (`config:<key>` per answer of `config_editor.read`), stopping once the session has ended."""

        def plan(ask):
            answers = {"list": ask("source.list", {})}
            if answers["list"][0] == "error" and session_ends(answers["list"][1]):
                return answers
            name = chosen(answers["list"])
            if name is None:
                return answers
            answers["name"] = ("ok", name)
            for key, verb, fields, timeout in (("runs", "run.list", {}, None), ("status", "source.status", {"name": name}, None), ("progress", "source.progress", {"name": name}, None), ("pending", "source.pending", {"name": name}, None), ("settings", "source.settings", {"name": name}, None), ("size", "source.size", {"name": name}, overview.LIVE_SECONDS), ("workers", "worker.list", {"ping": False}, None)):
                answers[key] = ask(verb, fields, timeout)
                if _first_ending({key: answers[key]}) is not None:
                    return answers
            for profile in _error_log_profiles(answers["status"]):
                answers["errors:" + profile] = ask("source.error_logs", {"name": name, "profile": profile})
                if answers["errors:" + profile][0] == "error" and session_ends(answers["errors:" + profile][1]):
                    return answers
            if source_tab(request) == "config":
                answers.update({"config:" + key: answer for key, answer in config_editor.read(ask, source_config_file(request, name)).items()})
            return answers

        return plan

    def source_build(request):
        def build(session, answers):
            listed = pages.build(answers, {"list": overview.sources_block})["list"]
            tab = source_tab(request)
            model = {"block": listed, "source_name": None, "tab": tab, "tabs": SOURCE_TABS}
            if "name" not in answers:
                return model
            name = answers["name"][1]
            runs = pages.build(answers, {"runs": pages.runs_block})["runs"]
            alive = {"ok": runs["ok"], "docker_available": runs["ok"] and runs["docker_available"], "rows": [row for row in runs["rows"] if row["alive"]] if runs["ok"] else []}
            writing = overview.writing_of(alive, name)
            makers = {"status": pages.source_status_block, "progress": partial(pages.source_progress_block, writing=writing), "settings": partial(_graph_block, name=name), "workers": pages.workers_block}
            profiles = [key.split(":", 1)[1] for key in answers if key.startswith("errors:")]
            makers.update({"errors:" + profile: partial(pages.error_logs_block, profile=profile) for profile in profiles})
            blocks = pages.build(answers, makers)
            status = blocks["status"]
            forms = None
            if status["ok"] and status["found"]:
                forms = [{"profile": profile, "inputs": actions.run_form_inputs(profile)} for profile in status["run_profiles"]]
            error_logs = [{"profile": profile, "block": blocks["errors:" + profile], "command": f"python sdp.py source error-logs {name} --profile={profile}"} for profile in profiles]
            failed = sum(len(state_file["failed"]) for entry in error_logs if entry["block"]["ok"] for state_file in entry["block"]["files"])
            run = request.query_params.get("run")
            graph_view = graph_model(name, blocks["settings"], status, answers.get("progress"), answers.get("size"), answers.get("pending"), alive, writing, request.query_params.get("step"), run)
            model.update({
                "source_name": name, "source_status": status, "progress": blocks["progress"], "error_logs": error_logs, "failed_files": failed,
                "db_password_kept": session.work.db_password_kept, "workers": blocks["workers"],
                "graph": graph_view, "platform_title": overview.platform_title(status["platform"], status["hf_dataset"]) if status["ok"] and status["found"] else None,
                "stats": source_stats(name, status, answers.get("size"), alive),
                "files": files_matrix(blocks["progress"]) if blocks["progress"]["ok"] else None,
                "loads": loads_rows(status) if status["ok"] and status["found"] else {"views": [], "in_progress": []},
            })
            model.update(run_form=run_form(forms, graph_view, blocks["settings"], run), run_profiles=None if forms is None else [form["profile"] for form in forms])
            if tab == "config":
                model["config"] = config_editor.page_model({key.removeprefix("config:"): answer for key, answer in answers.items() if key.startswith("config:")}, source_config_file(request, name), name)
            return model

        return build

    rail_gate = Gate(limits.live_workers)

    # Before `/sources/<name>`: `_rail` is no plain name, so it is never a source's page.
    @api.get("/sources/_rail")
    async def sources_rail(request: Request):
        """The left column's figures, a part every Management page asks once it has loaded (`read_rail`): per source its size and its dot, the runs alive and their number, out of band. `?rows=1`: the page had no rows to draw, so the part is the rows themselves (`open`: the source whose page it is), without the figures of each, which they ask for next. The sources' figures are those kept: the background reader (`reading`) is started when one is missing or old. `?stamp=1`: the page's head has a stamp, which then says so when reading a figure again failed. Its own bound; a full bound answers 204, which leaves the column as it is, or the rows' line that they could not be read."""
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        ask = kept.Reader(session.kept, lambda verb, fields: call_broker(lambda: ctx.broker(token=session.token, timeout=overview.LIVE_SECONDS), lambda made: actions.call(made, verb, fields)), ends=kept.code_ends)
        whole = request.query_params.get("rows") == "1"

        def work():
            made = read_rail(lambda: queue.broker_session_error(ctx, session, timeout=overview.LIVE_SECONDS), ask, session.kept, rows_only=whole)
            if not isinstance(made, overview.LiveSessionEnded) and made["rows"] is not None:
                ctx.reading.go_on(session.token)
            return made

        made = await rail_gate.run(work)
        if made is BUSY_GATE:
            if not whole:
                return Response(status_code=204)
            made = {"rows": None, "running": None}
        if isinstance(made, overview.LiveSessionEnded):
            ctx.sessions.forget(session_id)
            return ctx.to_login(request, why(made.error), clear_cookie=True)
        return ctx.render("_source_rail.html", whole=whole, column={**made, "source_name": request.query_params.get("open")}, refresh_failed=ask.failed and request.query_params.get("stamp") == "1")

    @api.get("/sources")
    async def sources_page(request: Request):
        def first_plain(answer):
            try:
                rows = overview.sources_block(answer[1])["rows"] if answer[0] == "ok" else []
            except Exception:
                return None
            return next((row["name"] for row in rows if row["href"]), None)

        return await page(request, "sources", "Sources", "source.html", source_plan(request, first_plain), source_build(request), keeps="own", marked_too=source_marked_too(request))

    @api.get("/sources/{name}")
    async def source_page(request: Request, name: str):
        if not actions.is_plain_name(name):
            return _not_found()
        return await page(request, "sources", f"Source {name}", "source.html", source_plan(request, lambda answer: name), source_build(request), keeps="own", marked_too=source_marked_too(request))

    # ── services ──

    def services_build(session, answers):
        answers = {**answers, "ports": answers["status"]}
        blocks = pages.build(answers, {"status": pages.databases_status_block, "ports": overview.databases_block, "verify": pages.databases_verify_block, "workers": pages.workers_block})
        status, verify = blocks["status"], blocks["verify"]
        checks = {name: dict(check, findings=[dict(finding, restart=restart_of(finding)) for finding in check["findings"]]) for name, check in verify["results"].items()} if verify["ok"] else {}
        mcp_check, jobs_check = checks.pop("mcp", None), checks.pop("jobs", None)
        rows = service_rows(status, checks) if status["ok"] else []
        # A result of the check without a database's row (the status could not be read): a row of its own, its state not known.
        rows += [{"db": None, "title": pages.DATABASE_NAMES.get(name, check["name"]), "state": "unknown", "check": check} for name, check in checks.items() if name not in {row["db"] for row in rows}]
        return {
            "db_status": status, "db_verify": verify, "ports": blocks["ports"], "rows": rows, "mcp_check": mcp_check, "jobs_check": jobs_check, "workers": blocks["workers"],
            "services": actions.SERVICES, "databases": actions.DATABASES, "titles": pages.DATABASE_NAMES, "db_password_kept": session.work.db_password_kept, "add_inputs": actions.TABLE["worker.add"].inputs,
        }

    @api.get("/services")
    async def services_page(request: Request):
        # The workers are read without a ping: their rows are drawn at once, "checking…", and the state part (`/workers/state`) answers each one's state.
        return await page(request, "services", "Services", "services.html", plan_of(("status", "db.status", {}), ("verify", "db.verify", {}), ("workers", "worker.list", {"ping": False})), services_build, keeps="all")

    def to_services(request):
        return RedirectResponse("/services" + ("?fresh=1" if kept.wants_fresh(request) else ""), status_code=303)

    # The addresses of the pages this one replaced.
    @api.get("/databases")
    @api.get("/workers")
    async def old_pages(request: Request):
        return to_services(request)

    @api.get("/databases/{name}")
    async def old_database_page(request: Request, name: str):
        return to_services(request) if name in actions.DATABASES else _not_found()

    worker_states = Gate(limits.worker_state_workers)

    @api.get("/workers/state")
    async def workers_state(request: Request):
        """The state part of the Services page's GPU workers, asked once the page has loaded: the broker asked first whether it still knows the session, then `worker.list` with a ping (up to 10 s for a worker that does not answer) and, when a worker has a run in hand, `run.list` (a run in hand is a link only when it is a recorded run of this deployment), each with WORKER_STATE_SECONDS. Each row's state and details are sent out of band; a failure is the part's one line and every row says it was not checked; when an older answer stands in for a failed one, the page's stamp says so. A full bound answers 204.

        With `?name=<worker>` (the row's Check) only that worker is pinged: the broker is asked directly, the answer is not kept, and the kept answer for all the workers is marked out of date, so that the next view pings them again. Only that worker's row is redrawn; a failure, a full bound included, is said in it."""
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))

        name = request.query_params.get("name")

        def ask_broker(verb, fields):
            return call_broker(lambda: ctx.broker(token=session.token, timeout=WORKER_STATE_SECONDS), lambda made: actions.call(made, verb, fields))

        ask = kept.Reader(session.kept, ask_broker, ends=kept.code_ends)

        def work():
            error = queue.broker_session_error(ctx, session, timeout=WORKER_STATE_SECONDS)
            if error is not None:
                return {"error": error}
            if name is None:
                answers = {"workers": ask("worker.list", {"ping": True})}
            else:
                answers = {"workers": ask_broker("worker.list", {"ping": True, "name": name})}
                session.kept.outdate_one(("worker.list", ("ping", True)))
            if answers["workers"][0] == "error":
                return {"error": answers["workers"][1]}
            workers = pages.build(answers, {"workers": pages.workers_block})["workers"]
            if not workers["ok"]:
                return {"line": workers["sentence"]}
            recorded = {}
            if any(row["run_id"] for row in workers["rows"]):
                kind, value = ask("run.list", {"limit": RUN_PAGE_LIST_LIMIT})
                if kind == "error" and session_ends(value):
                    return {"error": value}
                runs = pages.build({"runs": (kind, value)}, {"runs": pages.runs_block})["runs"]
                # The runs of this deployment's record: a run sent to a worker from a terminal is recorded nowhere here.
                recorded = {row["raw_id"]: row for row in runs["rows"] if row["raw_id"] and not row["raw_id"].startswith("live-")} if runs["ok"] else {}
            return {"workers": workers, "rows": [dict(row, recorded=recorded.get(row["run_id"])) for row in workers["rows"]]}

        made = await worker_states.run(work)
        if made is BUSY_GATE:
            if name is None:
                return Response(status_code=204)
            made = {"line": BUSY}
        if "error" in made:
            ending = queue.ended_session(ctx, request, session_id, made["error"])
            if ending is not None:
                return ending
            made = {"line": words.sentence(made["error"])}
        if name is not None:
            # The row's key, as `pages.workers_block` makes it: a failure is said in this row alone.
            made["key"] = name.encode("utf-8", "replace").hex()
        return ctx.render("_worker_state.html", state=made, refresh_failed=ask.failed)

    # ── runs ──

    @api.get("/runs")
    async def runs_page(request: Request):
        def build(session, answers):
            block = pages.build(answers, {"runs": pages.runs_block})["runs"]
            return {"block": block, "rows": runs_rows(block["rows"], time.time()) if block["ok"] else []}

        return await page(request, "runs", "Runs", "runs.html", plan_of(("runs", "run.list", {})), build)

    @api.get("/runs/{run_id}")
    async def run_page(request: Request, run_id: str):
        if not actions.is_run_id(run_id):
            return _not_found()
        offset_text = request.query_params.get("offset")
        offset, from_end = _offset(offset_text), offset_text is None
        if offset is None:
            return _not_found()

        def build(session, answers):
            block = pages.build(answers, {"runs": partial(pages.run_facts_block, run_id=run_id)})["runs"]
            if block["ok"] and block["run"] is not None:
                block["run"] = runs_rows([block["run"]], time.time())[0]
            view_id = session.work.add_view(View(run_id=run_id, offset=offset, mode="end" if from_end else "start"))
            return {"run_id": run_id, "block": block, "view_id": view_id, "first_href": output_href(run_id, offset, view_id), "offset": offset, "from_end": from_end}

        return await page(request, "runs", f"Run {run_id}", "run.html", plan_of(("runs", "run.list", {"limit": RUN_PAGE_LIST_LIMIT})), build)

    @api.get("/runs/{run_id}/output")
    async def run_output(request: Request, run_id: str):
        if not actions.is_run_id(run_id):
            return _not_found()
        offset_text = request.query_params.get("offset")
        offset = _offset(offset_text, None) if offset_text is not None else None
        view_id = request.query_params.get("view")
        if offset is None or not isinstance(view_id, str) or not re.fullmatch(VIEW_ID_PATTERN, view_id):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        view = session.work.view(view_id, run_id)
        if view is None:
            return ctx.render("output.html", text="", preview="", end=VIEW_CLOSED, continue_href=None, errors=None, next_href=None, trigger=None)
        if view.mode != "tail" and offset < view.offset:
            # A request older than what the view shows (a stale tab, one made by hand): it would append again what is shown.
            return ctx.render("output.html", text="", preview="", end=VIEW_BEHIND, continue_href=None, errors=None, next_href=None, trigger=None)
        tail = run_id.startswith("live-") or view.mode == "tail"
        ask = asker(session)

        def piece(at):
            return ask("run.logs", {"run_id": run_id, "offset": at, "limit": limits.log_piece_bytes})

        def read():
            """(the offset asked, the answer): for a view that starts from the end the last piece of the log, once its size is known."""
            if tail or view.mode != "end":
                return offset, piece(offset)
            answer = piece(actions.LOG_OFFSET_MAX)
            size = output.log_size(answer)
            if size is None:
                return offset, answer
            start = max(0, size - limits.log_piece_bytes)
            return start, piece(start)

        made = await (ctx.tails if tail else ctx.pieces).run(read)
        same = output_href(run_id, offset, view_id)
        if made is BUSY_GATE:
            return ctx.render("output.html", text="", preview=OUTPUT_BUSY, end=None, continue_href=None, errors=None, next_href=same, trigger=output.BUSY_TRIGGER)
        asked, (kind, value) = made
        if kind == "error":
            if session_ends(value):
                ctx.sessions.forget(session_id)
                return ctx.to_login(request, why(value), clear_cookie=True)
            if getattr(value, "code", None) == "busy":
                return ctx.render("output.html", text="", preview=OUTPUT_BUSY, end=None, continue_href=None, errors=None, next_href=same, trigger=output.BUSY_TRIGGER)
            shown = overview.failure(value)
            return ctx.render("output.html", text=output.flush(view), preview="", end=shown["sentence"], continue_href=None, errors=shown["errors"], next_href=None, trigger=None)
        try:
            data = value["data"] if isinstance(value, dict) else None
            step = output.advance(view, asked, data, limit=limits.log_piece_bytes, held_max=limits.view_held_bytes, shown_max=limits.view_shown_bytes)
        except output.ShapeError:
            return ctx.render("output.html", text=output.flush(view), preview="", end=pages.SHAPE_SENTENCE, continue_href=None, errors=None, next_href=None, trigger=None)
        headers = {"HX-Retarget": f"#view-{view_id}", "HX-Reswap": "innerHTML"} if step.replace else None
        return ctx.render(
            "output.html", headers=headers,
            text=step.text, preview=step.preview, end=step.end, errors=None,
            continue_href=f"/runs/{run_id}?offset={step.continue_offset}" if step.continue_offset is not None else None,
            next_href=output_href(run_id, step.offset, view_id) if step.trigger else None, trigger=step.trigger,
            earlier_href=f"/runs/{run_id}?offset=0#output-title" if step.earlier else None,
        )

    # ── system ──

    @api.get("/system")
    async def system_page(request: Request):
        """The open tab, which alone is read, so that no other tab waits for the reads of Health. On Health the workers are pinged only on Refresh; otherwise their state is the last one kept, and not checked once that answer is out of date (the Services page pings them again). The scheduler and the chat's sandbox are asked as the top bar asks them (`status.read`), once the broker has confirmed the session. A source's configuration file is on the source's page."""
        tab = request.query_params.get("tab")
        tab = tab if tab in dict(SYSTEM_TABS) else SYSTEM_TABS[0][0]
        chosen = request.query_params.get("file")
        if tab == "config" and config_editor.source_file(chosen) is not None:
            return RedirectResponse(config_editor.address(chosen), status_code=303)
        _, session = ctx.current(request)

        def health_plan(ask):
            pinged = session.kept.find(("worker.list", ("ping", True)))[0]
            ping = kept.wants_fresh(request) or (pinged is not None and not pinged.outdated)
            answers = plan_of(("hello", "hello", {}), ("runs", "run.list", {}), ("databases", "db.status", {}), ("verify", "db.verify", {}), ("workers", "worker.list", {"ping": ping}))(ask)
            if _first_ending(answers) is not None:
                return answers
            services = status.read(lambda: queue.broker_session_error(ctx, session, timeout=status.STATUS_SECONDS), ctx.scheduler, ctx.assistant)
            if isinstance(services, status.SessionEnded):
                return {"services": ("error", services.error)}
            answers["services"] = ("ok", services)
            if services["sandbox"]["dot"] == "ok":
                answers["chat"] = ask("chat.settings")
            return answers

        def health(answers):
            blocks = pages.build(answers, {"hello": pages.hello_block, "runs": pages.runs_block, "databases": pages.databases_status_block, "verify": pages.databases_verify_block, "workers": pages.workers_block})
            rows = health_rows(blocks, answers["services"][1], pages.claude_code_model(*answers["chat"]) if "chat" in answers else None)
            return {"rows": rows, "attention": sum(row["cls"] in ("wait", "bad") for row in rows)}

        # Per tab: its reads, and what it shows of their answers.
        plan, shown = {
            "health": (health_plan, health),
            "activity": (plan_of(("audit", "audit.list", {"limit": AUDIT_LINES})), lambda answers: {"audit": pages.build(answers, {"audit": pages.audit_block})["audit"], "audit_lines": AUDIT_LINES}),
            "config": (lambda ask: config_editor.read(ask, chosen), lambda answers: config_editor.page_model(answers, chosen)),
            "permissions": (plan_of(), lambda answers: {"classes": [{"label": label, "says": says, "actions": [action for action in actions.TABLE.values() if action.cls == cls]} for cls, label, says in PERMISSIONS]}),
        }[tab]
        return await page(request, "system", "System", "system.html", plan, lambda session, answers: {"tab": tab, "tabs": SYSTEM_TABS, **shown(answers)}, keeps="all" if tab == "health" else None)

    # ── actions ──

    async def pending_page(request, session, pending, status=200, line=None, refusal=None):
        """The pending page; a Queue action's is rendered in a worker (its statement can be a megabyte), from the model made once when it was kept."""
        if is_queue(pending.action):
            model = queue_hooks.pending_model(pending, ctx.clock(), limits.pending_seconds)
            return await queue_hooks.render_pending(lambda: ctx.frame("pending.html", active_of(pending.action), session, status, title=model["title"], pending=model, line=line, refusal=refusal))
        model = pending_model(pending, ctx.clock(), limits.pending_seconds)
        return await ctx.asked_frame(request, "pending.html", active_of(pending.action), session, status, title=model["title"], pending=model, line=line, refusal=refusal, source_name=source_of(pending.action, pending.fields), ends=kept.code_ends)

    @api.post("/pending")
    async def make_pending(request: Request):
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        form = dict(request.scope.get("sdp.form", {}))
        name = form.pop("action", None)
        action = actions.TABLE.get(name) if isinstance(name, str) else None
        if action is None or not action.state_changing or name == "session.check_password":
            return await ctx.asked_frame(request, "refused.html", "overview", session, 400, title="Not taken", line=FORM_REFUSED, field=None)
        if action.door is not None:
            return await queue_hooks.make_pending(request, session, name, form)
        if name == "worker.add":
            form = comma_list(form, "gpus")
        try:
            fields = actions.parse_form(action, form)
        except actions.Refused as refused:
            label = action.inputs[refused.field].label if refused.field in action.inputs else None
            return await ctx.asked_frame(request, "refused.html", ACTIVE.get(name, "services"), session, 400, title="Not taken", line=FORM_REFUSED, field=label, source_name=source_of(name, form))
        pending = session.work.add_pending(name, fields, ctx.clock())
        return RedirectResponse(f"/pending/{pending.id}", status_code=303)

    @api.get("/pending/{pending_id}")
    async def show_pending(request: Request, pending_id: str):
        if not re.fullmatch(ID_PATTERN, pending_id):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        pending = session.work.pending(pending_id, ctx.clock())
        if pending is None:
            return _not_found()
        if is_queue(pending.action):
            # A session the broker ended does not see a Queue action's page (the job's record) any more.
            stopped = await queue_hooks.guard(request, session_id, session)
            if stopped is not None:
                return stopped
        return await pending_page(request, session, pending)

    def places_of(name):
        """The bound an action runs under: a cancel has its own, so that it gets through while long actions hold the others (as at the broker, where it takes no lock)."""
        return ctx.cancel_places if name == "run.cancel" else ctx.action_places

    def take_place(name):
        if is_queue(name):
            return queue_hooks.places.take()
        return places_of(name).acquire(blocking=False)

    def give_place(name):
        if is_queue(name):
            queue_hooks.places.give_back()
        else:
            places_of(name).release()

    def start_action(session, name, fields, step_up, outcome, then=None):
        """Run the call in a thread of its own, through a client without a time limit; the thread writes the outcome and gives the place back. With `then` (the steps of `Pending.then`) the call and its steps run as one chain (`run_chain`)."""
        token, work, figures = session.token, session.work, session.kept
        places = places_of(name)
        if then:
            outcome.expect_then([(step, actions.TABLE[step].command(step_fields)) for step, step_fields in then])
        # The chain's own copy of the steps: each one's fields are let go once its request was sent; the pending action keeps `then` only until the confirm has answered (or keeps it whole when it is put back for a retry).
        chain = [[name, fields], *([step, step_fields] for step, step_fields in then or ())]
        changed = {step: changed_sources(step, step_fields) for step, step_fields in chain}

        def run():
            try:
                def ask(verb, call):
                    def made():
                        return call_broker(lambda: ctx.broker(token=token, timeout=None), call)

                    # The figures are marked out of date before the outcome is written, so that the page after it reads them again.
                    return made() if verb in RUN_ACTIONS else figures.outdate_after(made, changed.get(verb, ()))

                if then:
                    run_chain(ask, outcome, chain, step_up, limits.outcome_text_bytes)
                    return
                kind, value = ask(name, lambda made: actions.call(made, name, fields, step_up))
                outcome.finish(kind, value, limits.outcome_text_bytes)
                if kind == "ok" and name == "session.set_db_password":
                    work.db_password_kept = True
                elif kind == "ok" and name == "session.clear_db_password":
                    work.db_password_kept = False
            finally:
                chain.clear()
                if outcome.then is not None and not outcome.done:
                    outcome.end_steps()
                places.release()

        threading.Thread(target=run, name="sdp-webui-action", daemon=True).start()

    async def queue_busy(request, session_id, session, pending, line):
        """A confirmation of a Queue action that could not start: after the session's check at the broker, only the line and the way back to the pending page, never the job's record."""
        stopped = await queue_hooks.guard(request, session_id, session)
        if stopped is not None:
            return stopped
        return ctx.frame("refused.html", active_of(pending.action), session, 503, title="Busy", line=line, field=None, back=(f"/pending/{pending.id}", "Back to the pending action"))

    @api.post("/pending/{pending_id}/confirm")
    async def confirm(request: Request, pending_id: str):
        if not re.fullmatch(ID_PATTERN, pending_id):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        work = session.work
        form = dict(request.scope.get("sdp.form", {}))
        password = form.pop("management_password", None)
        pending = work.pending(pending_id, ctx.clock())
        if pending is None:
            return _not_found()
        step_up = pending.step_up
        refused_line = CONFIRM_REFUSED if form or (not step_up and password is not None) else STEP_UP_MISSING if step_up and not password else None
        if refused_line is not None:
            if is_queue(pending.action):
                # The page shown again holds the job's record: not for a session the broker has ended.
                stopped = await queue_hooks.guard(request, session_id, session)
                if stopped is not None:
                    return stopped
            return await pending_page(request, session, pending, 400, refused_line)
        # Taken out in one step before anything is awaited: a second confirm finds nothing.
        taken = work.take_pending(pending_id, ctx.clock())
        if taken is None:
            return _not_found()
        queue_action = is_queue(taken.action)
        if not take_place(taken.action):
            work.put_back(taken, ctx.clock())
            if queue_action:
                return await queue_busy(request, session_id, session, taken, queue.QUEUE_BUSY)
            return await pending_page(request, session, taken, 503, ACTIONS_BUSY)
        command = actions.TABLE[taken.action].command(taken.fields) if actions.TABLE[taken.action].command else None
        outcome = Outcome(new_id(), taken.action, command, ctx.clock())
        if taken.action == "db.setup" and isinstance(taken.shown, dict):
            outcome.back = taken.shown.get("back")
        if taken.action in {"chat.connect", "chat.query_limit", "chat.auto_title"}:
            address = f"/chat/{session.last_chat}" if session.last_chat else "/chat"
            operation = taken.fields.get("operation")
            tab = "claude" if operation in ("claude", "remove-claude") else "pi" if operation else "settings"
            label = "Continue signing in to ChatGPT" if operation == "login" else "Configure agent"
            outcome.back = (f"{address}#agent-{tab}", label)
        outcome.source = source_of(taken.action, taken.fields)
        work.add_outcome(outcome)
        try:
            if queue_action:
                queue_hooks.start(session, taken, password if step_up else None, outcome)
            else:
                start_action(session, taken.action, taken.fields, password if step_up else None, outcome, then=taken.then)
        except Exception as error:
            give_place(taken.action)
            work.remove_outcome(outcome.id)
            work.put_back(taken, ctx.clock())
            log.error("an action could not be started (%s)", type(error).__name__)
            if queue_action:
                return await queue_busy(request, session_id, session, taken, ACTIONS_BUSY)
            return await pending_page(request, session, taken, 503, ACTIONS_BUSY)
        password = None
        deadline = time.monotonic() + limits.action_wait_seconds
        while not outcome.done and time.monotonic() < deadline:
            await anyio.sleep(0.02)
        if outcome.done and outcome.kind == "refusal":
            # Only the broker's codes end the session or put the action back; the scheduler's are outcomes.
            if outcome.code in SESSION_ENDING_CODES and not outcome.from_door:
                ctx.sessions.forget(session_id)
                return ctx.to_login(request, "ended", clear_cookie=True)
            if outcome.code in RETRY_CODES and not outcome.from_door:
                work.remove_outcome(outcome.id)
                work.put_back(taken, ctx.clock())
                return await pending_page(request, session, taken, 403, outcome.sentence)
            if queue_action and outcome.at_session_check:
                # The broker did not confirm the session (unreachable, internal, stopping...): its sentence and the way back, never the job's record; the action is kept for a retry.
                work.remove_outcome(outcome.id)
                work.put_back(taken, ctx.clock())
                work.broker_checked_at = None
                return ctx.frame("refused.html", active_of(taken.action), session, 503, title="Not done", line=outcome.sentence, field=None, back=(f"/pending/{taken.id}", "Back to the pending action"))
            response = await pending_page(request, session, taken, 200, None, outcome_model(outcome))
            taken.fields = None
            taken.shown = None
            taken.then = None
            return response
        taken.fields = None
        taken.shown = None
        taken.then = None
        return RedirectResponse(f"/actions/{outcome.id}", status_code=303)

    @api.get("/actions/{outcome_id}")
    async def show_outcome(request: Request, outcome_id: str):
        if not re.fullmatch(ID_PATTERN, outcome_id):
            return _not_found()
        session_id, session = ctx.current(request)
        if session is None:
            return ctx.to_login(request, clear_cookie=bool(session_id))
        outcome = session.work.outcome(outcome_id)
        if outcome is None and _is_htmx(request):
            # The poll of an outcome page whose outcome was evicted: htmx swaps no 404, so the part says so and asks no more.
            return ctx.render("_outcome.html", outcome={"id": outcome_id, "gone": OUTCOME_GONE, "running": False})
        if outcome is None:
            return _not_found()
        if outcome.done and outcome.kind == "refusal" and outcome.code in SESSION_ENDING_CODES and not outcome.from_door:
            ctx.sessions.forget(session_id)
            return ctx.to_login(request, "ended", clear_cookie=True)
        model = outcome_model(outcome)
        if _is_htmx(request) and (model["worker_added"] or model["worker_removed"]):
            # Drawn without the action's title and command, which only the whole page leaves out: the poll that brings it asks for the whole page.
            return ctx.render("_outcome.html", headers={"HX-Refresh": "true"}, outcome=model)
        if _is_htmx(request):
            return ctx.render("_outcome.html", outcome=model)
        return await ctx.asked_frame(request, "outcome.html", active_of(outcome.action), session, title=model["title"], outcome=model, source_name=outcome.source, ends=kept.code_ends)


def run_chain(ask, outcome, chain, password, text_max_bytes):
    """Run an action and the steps that follow it (`chain`: [action, fields] lists, the action first) through `ask(verb, call)` (`calls.call_broker` with a client), writing `outcome`: the action's answer with `finish`, each step's with `finish_step`. With a management password, when a step-up step follows an action that is not step-up itself (a restart: db.stop, then db.start), the password is checked first (`session.check_password`) so that nothing runs with a wrong one; when the action is step-up, its own call checks it before it does anything. A step-up step gets the password, the others none. Each step runs only when the one before ended with exit code 0 (or started its run); a step's fields are let go once its request was sent. Ends with `end_steps`, which says each step not run was not started."""
    try:
        if password is not None and actions.TABLE[chain[0][0]].cls != "step_up":
            kind, value = ask("session.check_password", lambda made: actions.call(made, "session.check_password", {}, password))
            if kind != "ok":
                outcome.finish(kind, value, text_max_bytes)
                return
        for index, step in enumerate(chain):
            name, fields = step
            given = password if actions.TABLE[name].cls == "step_up" else None
            kind, value = ask(name, lambda made, name=name, fields=fields, given=given: actions.call(made, name, fields, given))
            step[1] = fields = None
            if index == 0:
                outcome.finish(kind, value, text_max_bytes)
                carry_on = outcome.succeeded
            else:
                carry_on = outcome.finish_step(index - 1, kind, value, text_max_bytes)
            if not carry_on:
                return
    finally:
        outcome.end_steps()


def _plural(count, word):
    return f"{count} {word}" if count == 1 else f"{count} {word}s"


def source_rows(listed, running):
    """The sources' rows of the left column from the block of `source.list` (ok): `name`, `href`, `key` (`overview.cell_key`, None for a name that is not plain: no link, no figures), `size` (None: not known) and `dot`: "run" when the source is in `running` (the sources of the runs alive; None: not known), else "" (neutral; None when `running` is not known)."""
    return [{"name": row["name"], "href": row["href"], "key": overview.cell_key(row["name"]) if row["href"] else None, "size": None, "dot": None if running is None else "run" if row["name"] in running else ""} for row in listed["rows"]]


def add_figures(row, status_answer, size_answer):
    """Fill a row of `source_rows` from the source's answers (None: not asked): its size, and the dot "bad" when its loads have failed files and no run of it is alive."""
    row["size"] = _size_text(size_answer)
    if row["dot"] != "run" and _has_failed_loads(status_answer):
        row["dot"] = "bad"


def column(figures, source_name):
    """The Management window's left column as a page draws it, from what is kept (`figures`, a `kept.Kept`) and without asking anything: `source_name` (the source the page is about, or None), `rows` (`source_rows` with the kept figures; None when no list of sources is kept: `GET /sources/_rail` brings them) and `running`, the runs alive in the last list of runs (`overview.running_rows`)."""

    def answer(verb, **fields):
        found, _ = figures.find((verb, *sorted(fields.items())))
        return found[0] if found else None

    alive, listed = figures.alive(), answer("source.list")
    block = pages.build({"list": listed}, {"list": overview.sources_block})["list"] if listed else {"ok": False}
    rows = source_rows(block, {run["source"] for run in alive}) if block["ok"] else None
    for row in rows or []:
        if row["key"]:
            add_figures(row, answer("source.status", name=row["name"]), answer("source.size", name=row["name"]))
    return {"source_name": source_name, "rows": rows, "running": _running(alive)}


def _running(alive):
    """The runs alive as the left column lists them, from their rows of `pages.runs_block`: `overview.running_rows`, their files done left out."""
    return overview.running_rows({"ok": True, "rows": alive}, [])


def failed_loads(status):
    """The files the loads of a source failed, summed over its state files, from its `source_status_block` (found); None when a count is not a plain number."""
    counts = [pages._number(entry["failed_count"]) for view in status["ingestion"] for entry in view["entries"]]
    return None if None in counts else sum(counts)


def _size_text(size_answer):
    try:
        return overview.size_figure(size_answer[1]) if size_answer and size_answer[0] == "ok" else None
    except Exception:
        return None


def _has_failed_loads(status_answer):
    try:
        status = pages.source_status_block(status_answer[1]) if status_answer and status_answer[0] == "ok" else None
        return bool(status and status["found"] and (failed_loads(status) or 0) > 0)
    except Exception:
        return False


def source_stats(name, status, size_answer, alive):
    """The figures and states of a source's head row: `size` (`overview.size_figure` of its `source.size` answer, or None), `dumps` (the files in its dumps folder, or None), `size_failure` (why that read failed, in words, or None), `running` (the profiles of its runs alive, joined, or None) and `failed` (`failed_loads`, or None)."""
    running = sorted({row["profile"] for row in alive["rows"] if row["source"] == name})
    error = size_answer[1] if size_answer and size_answer[0] == "error" else None
    # The sentence of a read without a reply speaks of a closed connection: here the time ran out.
    failure = None if error is None else "No answer came in time." if getattr(error, "reason", None) == "no_reply" else words.sentence(error)
    return {"size": _size_text(size_answer), "dumps": _dumps_files(size_answer), "size_failure": failure, "running": ", ".join(running) or None, "failed": failed_loads(status) if status["ok"] and status["found"] else None}


def files_matrix(progress):
    """The finished files of a source as a matrix, from its `source_progress_block` (ok): `columns` (its data types, in the order the stages name them) and `rows` per stage (`stage`, `path`, `not_readable`, `cells`: per column the items of that data type, each with `count` (the finished files as text, None when not counted), `note` (what else the state says), `unfinished`, `newest_name`, `newest_when` and `when`, its `short_when`)."""
    columns = []
    for stage in progress["stages"]:
        for item in stage["data_types"]:
            if item["data_type"] not in columns:
                columns.append(item["data_type"])
    rows = []
    for stage in progress["stages"]:
        cells = [[dict(item, when=short_when(item["newest_when"])) for item in stage["data_types"] if item["data_type"] == column] for column in columns]
        rows.append({"stage": stage["stage"], "path": stage["path"], "not_readable": stage["not_readable"], "empty": not stage["data_types"], "cells": cells})
    return {"columns": columns, "rows": rows}


MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
WHEN = re.compile(r"[0-9]{4}-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2})(:[0-9]{2}(\.[0-9]+)?)?(Z|[+-][0-9]{2}:?[0-9]{2})?")


def short_when(value):
    """A time of a state file or a file as the Files & loads tab shows it: {"text", "title"}: an ISO time as "20 Nov 10:00" with the whole value as its title (only then: it is digits and signs alone), any other text as it is with no title."""
    found = WHEN.fullmatch(value) if isinstance(value, str) else None
    if not found or not 1 <= int(found[1]) <= 12:
        return {"text": value, "title": None}
    return {"text": f"{int(found[2])} {MONTHS[int(found[1]) - 1]} {found[3]}:{found[4]}", "title": value}


def loads_rows(status):
    """The loads of a source, from its `source_status_block` (found): `views` per database view (`name`, `note`: None, or why it has no rows, and `entries`, each with `bad`: its failed count is a number above 0, and `updated`: `short_when` of its time) and `in_progress` ("<database> <state file>: <what>" for each entry with a load in progress)."""
    views, in_progress = [], []
    for view in status["ingestion"]:
        note = "No data yet." if not view["has_state_files"] else None if view["entries"] else "The state files cannot be read."
        entries = [dict(entry, bad=(pages._number(entry["failed_count"]) or 0) > 0, updated=short_when(entry["last_updated"])) for entry in view["entries"]] if view["has_state_files"] else []
        views.append({"name": view["name"], "note": note, "entries": entries})
        in_progress += [f"{view['name']} {entry['label']}: {entry['in_progress']}" for entry in entries if entry["in_progress"] not in ("-", "", "[]")]
    return {"views": views, "in_progress": in_progress}


def _classifier_options(profile, graph_view, settings_block):
    """The classifiers the Classifier list of a profile's run form offers, or None (a text box): `ml` the source's classifiers, `sr_ml` the steps its graph node reads (the classifiers, and lingua when that load takes lingua's output as a table of its own), `lingua` lingua; None when the source's settings could not be read."""
    if profile not in actions.CLASSIFIER_PROFILES or not settings_block["ok"] or "unusable" in settings_block:
        return None
    if profile == "lingua":
        return ["lingua"]
    if profile == "ml":
        names = (settings_block["settings"].get("answers") or {}).get("ml_classifiers") or []
        return [name for name in names if actions.is_plain_name(name)]
    nodes = {node["id"]: node for node in settings_block["graph"]["nodes"]}
    read = [nodes[source]["classifier"] if source != "lingua" else "lingua" for source in graph_view["feeds"].get(profile, []) if source in nodes]
    return [name for name in read if name and actions.is_plain_name(name)]


def run_form(forms, graph_view, settings_block, asked):
    """The run form of the panel of a source's Pipeline tab, or None (the profiles are not known, `forms` None; the step has none): of the selected step's profile, or, when the graph is not drawn, of the profile `asked` (`?run=`), else of the first. `profile`, `inputs`, `label` (what Run names: the step, for a classifier the classifier), `classifiers` (`_classifier_options`) and `preset` (the classifier of a classifier's step, chosen in that list)."""
    selected = graph_view["selected"]
    runnable = {form["profile"]: form for form in forms or []}
    form = runnable.get(selected["profile"] if selected else asked)
    if form is None and graph_view["layout"] is None:
        form = next(iter(runnable.values()), None)
    if form is None or (selected is None and graph_view["layout"] is not None):
        return None
    classifiers = _classifier_options(form["profile"], graph_view, settings_block) if "classifier" in form["inputs"] else None
    return {**form, "label": selected["label"] if selected else form["profile"], "description": graph.DESCRIPTIONS[form["profile"]], "classifiers": classifiers, "preset": selected["classifier"] if selected else None}


def read_rail(session_error, ask, figures, rows_only=False):
    """The figures of the left column, drawn after the page: {"rows": the sources' rows (`source_rows`, a dot None where the page's stays), or None when the list could not be read, "running": the runs alive (`overview.running_rows`), or None when the runs could not be read}, or `overview.LiveSessionEnded`. The broker's check of the session first (`session_error()`; any other failure of it: nothing is read), then `source.list` and `run.list` with `ask(verb, fields)`. The rest is what `figures` (`kept.Kept`) keeps: the runs alive, as the page draws them (while Docker cannot be asked, a run started in a terminal is missing from the answer and may still be alive), and, unless `rows_only`, each source's loads and size, for the sources with a plain name (`rows` holds these alone)."""

    def ended(answer):
        return answer[0] == "error" and getattr(answer[1], "code", None) in SESSION_ENDING_CODES

    error = session_error()
    if error is not None:
        return overview.LiveSessionEnded(error) if getattr(error, "code", None) in SESSION_ENDING_CODES else {"rows": None, "running": None}
    answers = {}
    for key, verb in (("list", "source.list"), ("runs", "run.list")):
        answers[key] = ask(verb, {})
        if ended(answers[key]):
            return overview.LiveSessionEnded(answers[key][1])
    blocks = pages.build(answers, {"list": overview.sources_block, "runs": pages.runs_block})
    alive = figures.alive() if blocks["runs"]["ok"] else None
    rows = source_rows(blocks["list"], None if alive is None else {run["source"] for run in alive}) if blocks["list"]["ok"] else None
    if rows and not rows_only:
        rows = [row for row in rows if row["key"]]
        for row in rows:
            add_figures(row, figures.answer("source.status", name=row["name"]), figures.answer("source.size", name=row["name"]))
    return {"rows": rows, "running": None if alive is None else _running(alive)}


def lasted(seconds):
    """How long a run lasted, in words: "45 s", "38 min", "2 h 04 min", "1 d 3 h"."""
    seconds = max(0, int(seconds))
    if seconds < 60:
        return f"{seconds} s"
    minutes, hours, days = seconds // 60, seconds // 3600, seconds // 86400
    return f"{days} d {hours % 24} h" if days else f"{hours} h {minutes % 60:02d} min" if hours else f"{minutes} min"


def runs_rows(rows, now):
    """The rows of the Runs page from those of `pages.runs_block` (a run's own page passes its one row), each with `cls`, `word` and `hint` (its state: RUN_STATES, or a finished run's by its exit code), `lasted` (from its start to its end, or to `now` while it runs; None when that is not known), `what` (the profile, or a task's label without the source it ends with) and `joint` (what stands between that and the source)."""
    made = []
    for row in rows:
        code = None if row["exit_code"] == "-" else row["exit_code"]
        if row["state"] == "finished":
            cls, word, hint = ("ok", "finished", None) if code == "0" else ("", "finished", "Its exit code was not recorded.") if code is None else ("bad", f"failed \u00b7 exit {code}", None)
        else:
            cls, word, hint = RUN_STATES.get(row["state"], ("", row["state"], None))
            if code is not None:
                word += f" \u00b7 exit {code}"
        start, end = kept._seconds(row["started"]), kept._seconds(row["ended"])
        if end is None and row["alive"] and row["state"] != "unknown":
            end = now
        what, joint = row["profile"] if row["label"] is None else row["label"], " on "
        if row["label"] is not None and row["source"] != "-" and what.endswith(row["source"]):
            what, joint = what[:-len(row["source"])], ""
        made.append(dict(row, cls=cls, word=word, hint=hint, lasted=None if start is None or end is None else lasted(end - start), what=what, joint=joint))
    return made


def _part(cls, state, name, details, link=None, errors=None):
    """A row of the Health tab: the state (a class of the kit's `.st` and its words), the part, the details (joined to one line), the page where it is managed ((address, its name) or None) and the end of a failed command's error output."""
    return {"cls": cls, "state": state, "name": name, "details": " \u00b7 ".join(detail for detail in details if detail), "link": link, "errors": errors}


def _not_read(name, block, link=None):
    return _part("bad", "not read", name, [block["sentence"]], link, block["errors"])


def health_rows(blocks, services, claude):
    """The rows of the System page's Health tab, one per part of the deployment (`_part`), from the blocks `hello`, `runs`, `databases` (`db.status`), `verify` and `workers`, the indicators of `status.read` and Claude Code's model (`pages.claude_code_model`, None when it was not asked). A failed read is a row of its own and leaves the others. A part that is not set up, or that nobody asked, is neutral; one that is stopped, has findings, runs another version, does not answer or could not be read needs attention (`wait` or `bad`)."""
    hello, runs, databases, verify, workers = (blocks[key] for key in ("hello", "runs", "databases", "verify", "workers"))
    results = verify["results"] if verify["ok"] else {}
    rows = []

    def found(key):
        count = len(results[key]["findings"]) if key in results else 0
        return _plural(count, "finding") if count else None

    def service(running, key):
        """The state of a service that `db.status` and `db.verify` tell of: stopped first, then its findings."""
        return ("wait", "stopped") if not running else ("wait", found(key)) if found(key) else ("ok", "running")

    if hello["ok"]:
        password = {"yes": "management password set", "no": "no management password set"}.get(hello["password_set"], "management password: " + hello["password_set"])
        rows.append(_part("ok" if hello["password_set"] == "yes" else "wait", "answering", "Broker", ["on this host", "private socket, no network port", "protocol " + hello["protocol"], password]))
    else:
        rows.append(_not_read("Broker", hello))

    if not runs["ok"]:
        rows.append(_not_read("Docker", runs))
    elif runs["docker_available"]:
        rows.append(_part("ok", "can be asked", "Docker", ["runs started in a terminal without a record are listed"]))
    else:
        rows.append(_part("bad", "cannot be asked", "Docker", ["runs started in a terminal without a record are not listed, and what still runs may not be known"]))

    queue_link = ("/queue", "Queue")
    pill, jobs, pending = services["scheduler"], databases["jobs"] if databases["ok"] else None, services["pending"]
    port = f"port {jobs['port']}" if jobs else None
    if pill["dot"] == "ok":
        waits = "no query waits for approval" if not pending else "1 query waits for approval" if pending == 1 else f"{pending} queries wait for approval"
        rows.append(_part("wait" if found("jobs") else "ok", found("jobs") or "running", "Query scheduler", [port, waits], queue_link))
    elif jobs and not jobs["running"]:
        rows.append(_part("wait", "stopped", "Query scheduler", [port, found("jobs")], queue_link))
    elif pill["dot"]:
        rows.append(_part("bad", "not answering", "Query scheduler", [port, pill["title"].removeprefix("The scheduler did not answer: ")], queue_link))
    elif pill["title"] == status.NOT_ASKED:
        rows.append(_part("", "not asked", "Query scheduler", [port, "the broker did not confirm the session"], queue_link))
    elif jobs:
        rows.append(_part(*service(True, "jobs"), "Query scheduler", [port, "the Queue window has no way to it: restart the web UI"], queue_link))
    else:
        rows.append(_part("", "not set up", "Query scheduler", ["no queue for queries"], queue_link))

    pill = services["sandbox"]
    if pill["dot"] == "ok":
        if claude is None or claude["failure"] or claude["problem"]:
            version = ["the installed Claude Code version could not be read"] if claude else []
        else:
            version = [f"Claude Code {claude['installed']} installed", f"tested with {claude['tested']}"] if claude["installed"] else ["no Claude Code version installed"]
        rows.append(_part("ok", "answering", "Chat sandbox", version))
    elif pill["dot"]:
        rows.append(_part("bad", "not answering", "Chat sandbox", [pill["title"].removeprefix("The sandbox did not answer: ")]))
    elif pill["title"] == status.NOT_ASKED:
        rows.append(_part("", "not asked", "Chat sandbox", ["the broker did not confirm the session"]))
    else:
        rows.append(_part("", "not set up", "Chat sandbox", ["no chat for the web UI"]))

    if not databases["ok"]:
        rows.append(_not_read("Databases and MCP servers", databases, ("/services", "Services")))
    else:
        for row in databases["rows"]:
            cls, state = service(row["running"], row["name"])
            ports = ("ports " if len(row["ports"]) > 1 else "port ") + ", ".join(row["ports"])
            details = [None if state in ("running", "stopped") else "running", ports, "authentication " + ("on" if row["admin_user"] is not None else "off")]
            details.append(found(row["name"]) if state == "stopped" else "no findings" if row["name"] in results and state == "running" else None)
            rows.append(_part(cls, state, row["title"], details, ("/services", "Services")))
    if not verify["ok"]:
        rows.append(_not_read("Setup check", verify, ("/services", "Services")))
    if databases["ok"]:
        servers, link = databases["mcp"], ("/services", "Services")
        up = sum(server["running"] for server in servers)
        listed = [f"{server['name']} {server['port']}" + ("" if server["running"] else " (stopped)") for server in servers] + (["read-only"] if all(server["read_only"] for server in servers) else [])
        if not servers:
            rows.append(_part(*(("wait", found("mcp")) if found("mcp") else ("", "not set up")), "MCP servers", ["no assistant reads the databases through one"], link))
        elif up == len(servers):
            rows.append(_part("wait" if found("mcp") else "ok", found("mcp") or f"{up} running", "MCP servers", listed, link))
        else:
            rows.append(_part("wait", f"{up} of {len(servers)} running" if up else "stopped", "MCP servers", [*listed, found("mcp")], link))

    link = ("/services", "Services")
    if not workers["ok"]:
        rows.append(_not_read("GPU workers", workers, link))
        return rows
    on = {row["raw_id"]: f"runs {row['profile']} on {row['source']}" for row in runs["rows"] if row["raw_id"] and row["label"] is None} if runs["ok"] else {}
    for worker in workers["rows"]:
        name, gpus = "GPU worker " + worker["name"], f"GPUs {worker['gpus']}" if worker["gpus"] else None
        if worker["state"] == "unasked":
            rows.append(_part("", "not checked", name, [gpus], link))
        elif worker["state"] == "silent":
            rows.append(_part("bad", "not responding", name, [worker["problem"], gpus], link))
        else:
            version = f"SDP {worker['version']}, this deployment {workers['sdp_version']}: run the same on both" if worker["version_differs"] else f"SDP {worker['version']}, the same as here"
            rows.append(_part("wait" if worker["version_differs"] else "ok", "other version" if worker["version_differs"] else "responding", name, [version, gpus, on.get(worker["run_id"], "has a run in hand") if worker["run"] else None], link))
    return rows


def _graph_block(result, name):
    """The block of a source's settings: {"graph", "settings"} (`graph.build` of its `source.settings` answer, and the answer checked as the Reconfigure wizard checks it), or {"unusable"}: why the graph cannot be drawn. Raises for an answer of another shape (`pages.build` makes that the block's sentence)."""
    try:
        settings = checked_settings(result.get("data") if isinstance(result, dict) else None, name)
    except NotUsable as refused:
        return {"unusable": "The graph cannot be drawn: " + refused.line}
    return {"graph": graph.build(settings), "settings": settings}


def _dumps_files(size_answer):
    """The number of files in a source's dumps folder from its `source.size` answer, or None when it was not read, could not be read whole or has another shape."""
    try:
        entry = size_answer[1]["data"]["sources"][0] if size_answer and size_answer[0] == "ok" else None
        stage = next(stage for stage in entry["stages"] if stage.get("stage") == "dumps") if entry and entry.get("found") is True else None
    except (KeyError, IndexError, TypeError, AttributeError, StopIteration):
        return None
    if not isinstance(stage, dict) or stage.get("not_readable") or not isinstance(stage.get("files"), int) or isinstance(stage.get("files"), bool):
        return None
    return stage["files"]


def chosen_step(nodes, states, step, run, downloadable):
    """The node whose panel a source's Pipeline tab shows: the one `step` (`?step=`) names; else, of the steps of the profile `run` (`?run=`) names, or of all when it names none, from the left the first that failed, else the first that runs, else the first that is not done; else the first of that profile, or None. The source's files count as a step only while they can be downloaded (`downloadable`), and are not done then."""
    named = next((node for node in nodes if node["id"] == step), None)
    if named:
        return named
    steps = sorted((node for node in nodes if node["profile"] or downloadable), key=lambda node: node["column"])
    of_run = [node for node in steps if node["profile"] and node["profile"] == run]
    for wanted in (("fail",), ("run",), ("queued", "idle")):
        for node in of_run or steps:
            if (states[node["id"]]["state"] if node["profile"] else "idle") in wanted:
                return node
    return of_run[0] if of_run else None


def failed_tab(profiles):
    """The tab of a source's page (`?tab=`) that shows the failed loads of these database profiles: Errors when each of them has an error log, else Files & loads."""
    return "errors" if all(profile in actions.ERROR_LOG_PROFILES for profile in profiles) else "files"


def _waits_for(step, feeds, left):
    """The nearest step before `step` that has files to run (`left`: `overview.pending_steps`), along the solid edges (`feeds`), or None."""
    before = feeds[step]
    while before:
        found = next((other for other in before if other in left and left[other]["pending"]), None)
        if found:
            return found
        before = [other for passed in before for other in feeds[passed]]
    return None


def graph_model(name, block, status, progress_answer, size_answer, pending_answer, alive, writing, step, asked=None):
    """The graph of a source's Pipeline tab, of which the Overview draws the steps' states in its table: `block` (its settings' block: drawn only when it is ok and usable), `layout` (`graph.layout`, None when not drawn), `states` (per node id: `state`, a key of STEP_STATES; `icon`, `word`, `count` and `total` (the files it has done, and those with the files left to run; None: not known), `left` (the files a run would take now, None: not read), `after` (the label of the nearest step before it that has files to run, when it has none itself and does not load the dumps itself, else None), `figure` (the short figure drawn at the node's right), `fraction` (of the bar, None for none), `line` (the figures in words), `failed` (how many files a load failed), `note` (None or {"text", "warn", "count"}: the stage's unfinished files), `title`, `href` (the page with the node selected), `worker` (the GPU worker a running classifier step is on, else None)), `selected` (the details of the step whose panel is shown, `chosen_step` of `step` and the profile `asked`, or None) and `feeds` (per node id, the ids of the steps whose files it reads: its solid edges). The states come from the page's reads (the Overview's from its live figures, `overview.read_live`): a run of the profile on this source alive is `run`; failed files, a folder that could not be read or state files of another shape are `fail`; files left to run, its own or those of a step before it, is `queued`; some files is `done`; none is `idle`. A step's files are those of `source.pending` (done, and left to run); where that was not read or counts none, the finished files of `source.progress` (one figure per classifier) or the files a load's state files say were loaded (`pages.load_figure`), with no total and nothing called left to run. The source's files are the files in its dumps folder (`source.size`). A run of `ml` marks the step of the classifier it was started for (its `classifier` flag), or every classifier's step when it names none; a run sent to a GPU worker (its `worker` flag) names that worker on those steps."""
    model = {"block": block, "layout": None, "states": {}, "selected": None, "feeds": {}}
    if not block["ok"] or "unusable" in block:
        return model
    built = block["graph"]
    found = status["ok"] and status["found"]
    paths = dict(status["paths"]) if found else {}
    running = [row for row in alive["rows"] if row["source"] == name]
    try:
        counts = overview.progress_cells(progress_answer[1], writing) if progress_answer and progress_answer[0] == "ok" else {}
    except Exception:
        counts = {}
    try:
        left = overview.pending_steps(pending_answer[1]) or {} if pending_answer and pending_answer[0] == "ok" else {}
    except Exception:
        left = {}
    output = paths["output"].rstrip("/") if paths.get("output") else None
    folders = {"dumps": paths.get("dumps"), "parse": paths.get("parsed"), "lingua": output + "/lingua" if output else None}
    feeds = {node["id"]: [edge["source"] for edge in built["edges"] if edge["target"] == node["id"] and not edge["dashed"]] for node in built["nodes"]}
    states, labels = {}, {node["id"]: node["label"] for node in built["nodes"]}
    for node in built["nodes"]:
        profile, count, broken, failed, note, title = node["profile"], None, None, 0, None, None
        if node["id"] == "dumps":
            count = _dumps_files(size_answer)
        elif profile in ("parse", "lingua", "ml"):
            cell = counts.get(profile)
            if profile == "ml":
                folders[node["id"]] = (output + "/" + node["classifier"] if node["classifier"] else output) if output else None
            if cell and node["classifier"]:
                cell = cell["each"].get(node["classifier"])
            if cell:
                count, title = cell["finished"], cell["title"]
                broken = None if cell["readable"] else "a folder could not be read"
                note = {"text": cell["unfinished"]["text"], "warn": cell["unfinished"]["writing"] is not True, "count": cell["unfinished"]["count"]} if cell["unfinished"] else None
        else:
            load = pages.load_figure(status, profile) if found else None
            if load and load["loaded"] is None:
                broken, title = "state files of another shape", ", ".join(load["labels"])
            elif load:
                count, failed, title = load["loaded"], load["failed"], ", ".join(load["labels"])
            elif found:
                # No state file of the load: nothing was loaded yet.
                count = 0
        total, after, entry = count if node["id"] == "dumps" else None, None, left.get(node["id"])
        if entry and entry["not_readable"]:
            broken = entry["not_readable"]
        elif entry:
            if entry["done"] + entry["pending"]:
                count, total = entry["done"], entry["done"] + entry["pending"]
            # A load that takes the dumps itself has counted them: a step before it holds nothing back from it.
            takes_dumps = profile in ("mongo_ingest", "postgres_ingest") and "lingua" not in feeds[node["id"]]
            if not entry["pending"] and not takes_dumps:
                after = labels.get(_waits_for(node["id"], feeds, left))
        run = next((row for row in running if row["profile"] == profile and overview.run_flag(row, "classifier") in (None, node["classifier"])), None) if profile else None
        worker = overview.run_flag(run, "worker") if run and profile == "ml" else None
        if run:
            state = "run"
        elif broken or failed:
            state = "fail"
        elif entry and (entry["pending"] or after):
            state = "queued"
        else:
            state = "done" if count else "idle"
        files = f"{count} of {total} files" if count is not None and total else _plural(count, "file") if count is not None else None
        if node["id"] == "dumps":
            figure = (f"{count} file" if count == 1 else f"{count} files") if count is not None else ""
            line = _plural(count, "file") if count is not None else "the files were not counted"
        else:
            figure = f"{count}/{total}" if count is not None and total else str(count) if count is not None else ""
            line = "; ".join(part for part in (files, broken) if part) or ("nothing loaded yet" if node["kind"] == "db" else "no files yet")
            if entry is None:
                line += "; the files left to run were not read"
        icon, word = STEP_STATES[state]
        if state == "queued" and after:
            word = f"after {after}"
        if node["id"] == "dumps":
            word = "not counted" if count is None else "files here" if count else "no files yet"
        states[node["id"]] = {
            "state": state, "icon": icon, "word": word, "count": count, "total": total, "left": entry["pending"] if entry else None, "after": after, "figure": figure, "line": line, "note": note, "title": title,
            "fraction": min(count / total, 1) if count is not None and total else None, "run_href": run["href"] if run else None, "failed": failed,
            # The GPU worker a running classifier step is on (its run's `worker` flag), else None.
            "worker": worker,
            "href": f"/sources/{name}?tab=graph&step={node['id']}",
        }
    model.update(layout=graph.layout(built), states=states, feeds=feeds)
    downloadable = found and status["hf_dataset"] is not None and not status["hf_downloaded"]
    chosen = chosen_step(built["nodes"], states, step, asked, downloadable)
    if chosen is not None:
        profile = chosen["profile"]
        reads = [paths.get("extracted")] if profile == "mongo_ingest" else [folders.get(source) for source in feeds[chosen["id"]]]
        model["selected"] = {
            **chosen, **states[chosen["id"]],
            "folder": folders.get(chosen["id"]),
            "reads": [folder for folder in reads if folder],
            "loads_into": next((title for load, _, results, title in graph.LOADS if profile in (load, results)), None) if profile else None,
            "download": status["hf_dataset"] if downloadable and not profile else None,
            "failed_tab": failed_tab([profile]),
        }
    return model


def _error_log_profiles(status_answer):
    """The profiles of a source whose error logs are read, from its `source.status` answer: none when that read failed or the source was not found."""
    kind, value = status_answer
    if kind != "ok":
        return []
    try:
        block = pages.source_status_block(value)
    except Exception:
        return []
    if not block["found"]:
        return []
    return [profile for profile in actions.ERROR_LOG_PROFILES if profile in block["run_profiles"]]
