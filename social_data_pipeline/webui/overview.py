"""The data of the Overview page, made from the answers of its read verbs: `db.status`, `source.list`, `run.list`, `db.restart_needed` and `worker.list`; its live figures (`read_live`, for `GET /overview/live`): the number of queries that wait for approval, whether the GPU workers answer, and the runs; what is kept of the sources (`kept_rows`); and one source's figures read again (`read_row`, for `GET /overview/source`).

Each block is made on its own: a failed read, or an answer of a shape this module does not expect, becomes that block's sentence and leaves the other blocks as they are. Every text that came from the broker is passed through `cleaning.clean_log_text` (with line breaks made spaces) before it is shown, and is escaped by the template; a name becomes a link only when it is a plain name (`PLAIN_NAME`, the registry's pattern), and then its URL-encoded form is used.

The page draws one line of services, the notices, the runs alive (`running_rows`) and the sources as a table (`source_rows`: one row a source, its size, its last run, its problems and the steps it has, each with the files left to run). A row is made from the source's answers by one function (`source_row`), for the page, its live part and the part that follows the background reader (`GET /overview/figures`) from the answers that are kept, without asking anything: the reader (`reading`) asks for them. A figure whose read is not there yet is drawn empty and never claimed. No state the reads do not give is drawn.

The live figures are asked after the page has loaded, so that a slow scheduler or worker never slows the page: `read_live` runs in a worker of a bound of its own, asks the broker first whether it still knows the session (as `status` does), then, while the GPU workers are pinged (`worker.list`, in a thread of its own), the scheduler's `queue.counts`, `source.list` and `run.list`, each call with the time limit `LIVE_SECONDS`, each failure confined to its own line. The figures of a source are the answers of its five reads (`SOURCE_READS`, `read_source`), which take minutes on a slow disk. A source's steps are those of its execution graph (`graph.build`, through `management.graph_model` as the source's page draws it): when its settings cannot be read or used, the row says so and its files to run, progress and loads are not asked. The steps' states and figures are the source page's: `source.pending` gives the files a run of each step would take now and the files it has done (`pending_steps`); a step without that answer claims nothing. `source.progress` counts the finished files of the parse and lingua stages and of each classifier folder. `source.status` gives the files each database profile loaded and failed (`pages.load_figure`). `source.size` gives the bytes on disk of the source's dumps, extracted, parsed and output folders (`size_figure`, `bytes_text`: decimal units as `sdp source size` writes them, "≥ " before a total of which a folder could not be read whole), and the files of its dumps folder. A stage's unfinished files (`.temp`) are "being written" only while a run that may write them is alive (`writing_of`); otherwise they were left by a run that ended.

Two notices are made from `db.status`. Databases without authentication: authentication is set once for every database of a setup, and the status names the databases with an admin user; a database counts as without authentication when authentication is off, or when the status names no admin user for it. Ports open beyond this machine: `docker-compose.yml` publishes the ports of the databases, the MCP servers and the scheduler without an address, which Docker opens on every address of the machine, so the notice lists the services that run now with their ports. Standard library and this package only.
"""

import re
import threading
import time
import urllib.parse
from datetime import datetime, timezone

from social_data_pipeline.webui import words
from social_data_pipeline.webui.calls import SESSION_ENDING_CODES, call_broker
from social_data_pipeline.webui.cleaning import clean_log_text

READ_VERBS = ("db.status", "source.list", "run.list", "db.restart_needed", "worker.list")
# The fields of a read verb of the page: the GPU workers are listed without a ping (the live figures ask them, `read_live`).
READ_FIELDS = {"worker.list": {"ping": False}}
# A literal copy of `actions.SERVICES` (this module is imported by `actions`; a test compares the two): the services a restart names, in the order they are restarted.
RESTART_SERVICES = ("postgres", "mongo", "starrocks", "postgres-mcp", "mongo-mcp", "starrocks-mcp", "jobs")
# A literal copy of `control.types.NAME_PATTERN` (the web UI does not import the registry; a test compares the two).
PLAIN_NAME = r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}"
ALIVE_STATES = ("starting", "running", "detached", "unknown")
# The port StarRocks's backend publishes, written in the compose file without a variable.
STARROCKS_BE_HTTP_PORT = "8040"
ERRORS_TEXT_MAX_CHARS = 4000
SHAPE_SENTENCE = "The broker's answer did not have the expected shape."
DATABASE_TITLES = {"postgres": "PostgreSQL", "mongo": "MongoDB", "starrocks": "StarRocks"}
# How a step's state is shown (keys of `management.STEP_STATES`): the kit's class for it.
STEP_LOOKS = {"run": "run", "fail": "bad", "queued": "wait", "idle": "", "done": ""}
# The time limit of each call of the live figures.
LIVE_SECONDS = 5
# The reads of a source's row, in the order they are asked: the key of `source_row`'s answers and the verb.
SOURCE_READS = (("settings", "source.settings"), ("pending", "source.pending"), ("progress", "source.progress"), ("status", "source.status"), ("size", "source.size"))
# The time limit of the live part's `worker.list` with a ping, which waits up to 10 s for a worker that does not answer.
LIVE_WORKERS_SECONDS = 20
LIVE_TIME_OUT = "Not asked: the time for the figures ran out."
# How a source's settings name its platform (`setup_source_change.checked_settings`).
PLATFORM_TITLES = {"reddit": "Reddit", "hf": "Hugging Face", "custom": "Custom"}
# The profile whose run writes each kind of stage of a `source.progress` answer.
STAGE_PROFILES = {"parse": "parse", "lingua": "lingua", "classifier": "ml"}
# The profiles whose name and "failed" are wider than the Problems column, as it names them.
SHORT_PROFILES = {"mongo_ingest": "MongoDB", "postgres_ingest": "PG ingest", "postgres_ml": "PG ML"}
# A source's size on disk (`source.size`): the units above bytes, each 1000 times the one before (a literal copy of the CLI's, `sdp source size`), and the size from which the text no longer counts (a million million PB: no disk holds it, and the digits of a larger whole number could raise when written).
SIZE_UNITS = ("kB", "MB", "GB", "TB", "PB")
SIZE_SHOWN_MAX = 10 ** 27
SIZE_TITLE = "On disk: the source's dumps, extracted, parsed and output folders"
SIZE_AT_LEAST = "at least: a folder of the source could not be read whole"


class ShapeError(Exception):
    """An answer that does not have the shape this module reads."""


def text(value):
    """A value as one line of text fit to show: control and direction characters and escape sequences removed, line breaks made spaces."""
    return clean_log_text(str(value)).replace("\n", " ")


def link(prefix, name):
    """`prefix` and the URL-encoded name when `name` is a plain name, else None."""
    if isinstance(name, str) and re.fullmatch(PLAIN_NAME, name):
        return prefix + urllib.parse.quote(name, safe="")
    return None


def _need(condition):
    if not condition:
        raise ShapeError()


def _string(value):
    _need(isinstance(value, str))
    return value


def _port(value):
    _need(isinstance(value, (str, int)) and not isinstance(value, bool))
    return text(value)


def _data(result):
    _need(isinstance(result, dict) and isinstance(result.get("data"), dict))
    return result["data"]


def failure(error):
    """A block's failure from a broker error object (code, message and details as the client gives them): the sentence and, for `failed`, the end of the command's error output, cleaned."""
    code = getattr(error, "code", None)
    shown = {"sentence": words.sentence(error), "errors": None}
    details = getattr(error, "details", None) or {}
    if code == "failed" and isinstance(details.get("errors"), str) and details["errors"]:
        shown["errors"] = clean_log_text(details["errors"][-ERRORS_TEXT_MAX_CHARS:])
    return shown


def databases_block(result):
    """`configured`, `rows` (`name`, `href`, `running`, `port`), `unauthenticated` (names), `open_ports` (`service`, `ports`), `mcp` and `mcp_running` (how many MCP servers are set up and run) and `jobs_running` (None: no scheduler is set up) from a `db.status` answer. Raises ShapeError."""
    data = _data(result)
    configured = data.get("configured")
    _need(isinstance(configured, list) and all(isinstance(name, str) for name in configured))
    block = {"configured": bool(configured), "rows": [], "unauthenticated": [], "open_ports": [], "mcp": 0, "mcp_running": 0, "jobs_running": None}
    if not configured:
        return block
    databases = data.get("databases")
    _need(isinstance(databases, list))
    auth = data.get("auth")
    _need(isinstance(auth, dict) and isinstance(auth.get("enabled"), bool) and isinstance(auth.get("rw_users"), list))
    with_admin = set()
    for user in auth["rw_users"]:
        _need(isinstance(user, dict))
        with_admin.add(_string(user.get("db")))
    for entry in databases:
        _need(isinstance(entry, dict) and isinstance(entry.get("running"), bool))
        name = _string(entry.get("db"))
        ports = [_port(entry.get("port"))]
        if name == "starrocks":
            ports += [_port(entry.get("fe_http_port")), STARROCKS_BE_HTTP_PORT]
        block["rows"].append({"name": text(name), "title": DATABASE_TITLES.get(name, text(name)), "running": entry["running"], "port": ports[0]})
        if not auth["enabled"] or name not in with_admin:
            block["unauthenticated"].append(text(name))
        if entry["running"]:
            block["open_ports"].append({"service": text(name), "ports": ports})
    for entry in data.get("mcp") or []:
        _need(isinstance(entry, dict) and isinstance(entry.get("running"), bool))
        block["mcp"] += 1
        if entry["running"]:
            block["mcp_running"] += 1
            block["open_ports"].append({"service": text(f"{_string(entry.get('db'))}-mcp"), "ports": [_port(entry.get("port"))]})
    jobs = data.get("jobs")
    if jobs is not None:
        _need(isinstance(jobs, dict) and isinstance(jobs.get("running"), bool))
        block["jobs_running"] = jobs["running"]
        if jobs["running"]:
            block["open_ports"].append({"service": "jobs", "ports": [_port(jobs.get("port"))]})
    return block


def sources_block(result):
    """`rows` (`name`, `href`, `profiles`) from a `source.list` answer. Raises ShapeError."""
    data = _data(result)
    sources = data.get("sources")
    _need(isinstance(sources, list))
    rows = []
    for entry in sources:
        _need(isinstance(entry, dict) and isinstance(entry.get("profiles"), list))
        name = _string(entry.get("name"))
        rows.append({"name": text(name), "href": link("/sources/", name), "profiles": [text(_string(profile)) for profile in entry["profiles"]]})
    return {"rows": rows}


def runs_block(result):
    """Every run, as the Runs page reads them (`pages.runs_block`). Raises ShapeError."""
    from social_data_pipeline.webui import pages  # here, not at the top: `pages` imports this module

    return pages.runs_block(result)


def restart_block(result):
    """`services` (`service`, `files`: the settings files newer than its start) and `restart` (the services a restart stops and starts again, in that order: a database's MCP server is left out when its database is named, since `db stop` and `db start` of a database take its MCP server along) from a `db.restart_needed` answer. Raises ShapeError."""
    data = _data(result)
    _need(isinstance(data.get("docker_available"), bool) and isinstance(data.get("services"), list))
    rows = []
    for entry in data["services"]:
        _need(isinstance(entry, dict) and entry.get("service") in RESTART_SERVICES and isinstance(entry.get("files"), list))
        files = []
        for item in entry["files"]:
            _need(isinstance(item, dict))
            files.append(text(_string(item.get("file"))))
        rows.append({"service": entry["service"], "files": files})
    named = {row["service"] for row in rows}
    restart = [service for service in RESTART_SERVICES if service in named and not (service.endswith("-mcp") and service[:-len("-mcp")] in named)]
    return {"services": rows, "restart": restart}


def workers_block(result):
    """The GPU workers, as the Services page reads them (`pages.workers_block`). Raises ShapeError."""
    from social_data_pipeline.webui import pages  # here, not at the top: `pages` imports this module

    return pages.workers_block(result)


_BLOCKS = {"db.status": databases_block, "source.list": sources_block, "run.list": runs_block, "db.restart_needed": restart_block, "worker.list": workers_block}


def build_block(verb, answer):
    """One read's block from its answer, `("ok", result)` or `("error", error)`: `{"ok": True, ...data}` or `{"ok": False, "sentence", "errors"}`."""
    outcome, value = answer
    if outcome != "ok":
        return {"ok": False, **failure(value)}
    try:
        return {"ok": True, **_BLOCKS[verb](value)}
    # Any exception, not only ShapeError: text from an answer can still raise on the way (the text of a very long number, for one), and one block must never fail the page.
    except Exception:
        return {"ok": False, "sentence": SHAPE_SENTENCE, "errors": None}


def build(answers):
    """The page's blocks from `answers`, a dict of verb to its answer (`build_block`)."""
    return {verb: build_block(verb, answers[verb]) for verb in _BLOCKS}


def cell_key(name):
    """The part of an element id that names a source on the Overview: its name in hexadecimal, so that any plain name (dots included, which a selector would read as a class) makes a valid id, and two names never one."""
    return name.encode().hex()


def unfinished_words(count, writing):
    """What the page says of a stage's `count` unfinished (`.temp`) files: "being written" only when `writing` is True (a run that may write them is alive); left by a run that ended when it is False; and that it cannot be told when None."""
    files = "file" if count == 1 else "files"
    if writing is True:
        return f"{count} being written"
    if writing is False:
        return f"{count} unfinished {files}, left by a run that ended"
    return f"{count} unfinished {files}: whether a run still writes them cannot be told"


def writing_of(runs, source):
    """A function of a profile (`parse`, `lingua`, `ml`) that says whether a run may be writing that stage's files of the source `source` now: True while a pipeline run of that profile on the source, or a task of the source, is alive; None when that cannot be told (the runs were not read; Docker cannot be asked, so runs started in a terminal without a record are not listed; a terminal run of that profile whose source Docker does not hand over); False otherwise. `runs` is a runs block (`ok`, `docker_available`, `rows`) whose rows are the runs alive, with `kind`, `profile` and `source` as text (`-` for none)."""

    def writing(profile):
        if not runs.get("ok"):
            return None
        unknown = not runs.get("docker_available")
        for row in runs["rows"]:
            if row["kind"] == "terminal":
                if row["profile"] == profile and row["source"] == source:
                    return True
                if row["profile"] == profile and row["source"] == "-":
                    unknown = True
            elif row["source"] == source and (row["kind"] == "task" or row["profile"] == profile):
                return True
        return None if unknown else False

    return writing


def _count(value):
    _need(isinstance(value, int) and not isinstance(value, bool) and value >= 0)
    return value


def _stage_figure(stage):
    """(finished, being written, readable) of one stage of a `source.progress` answer, summed over its data types."""
    finished = written = 0
    readable = not stage.get("not_readable")
    for item in stage.get("data_types") or []:
        _need(isinstance(item, dict))
        if item.get("not_readable"):
            readable = False
            continue
        if item.get("exists") is True:
            finished += _count(item.get("finished"))
            written += _count(item.get("being_written"))
    return finished, written, readable


def progress_cells(result, writing):
    """The figures of one source's file stages from its `source.progress` answer: {profile: {"text", "finished", "readable", "title", "unfinished"}} for `parse`, `lingua` and `ml` (each classifier folder's count, in name order), the finished files summed over the data types: `text` the count as shown ("?" for a folder that could not be read; for `ml` one count per classifier folder), `finished` the sum, `unfinished` None or {"text", "writing", "count"} for the stage's `.temp` files, worded by `writing(profile)` (`writing_of`); `ml` also has `each`, the same figure per classifier folder by its name. Nothing for a profile the answer counts no folder of. Raises ShapeError."""
    data = _data(result)
    sources = data.get("sources")
    _need(isinstance(sources, list) and len(sources) == 1 and isinstance(sources[0], dict))
    entry = sources[0]
    if entry.get("not_readable") or entry.get("found") is not True:
        return {}
    stages = entry.get("stages")
    _need(isinstance(stages, list))
    cells, classifiers = {}, []
    for stage in stages:
        _need(isinstance(stage, dict))
        finished, written, readable = _stage_figure(stage)
        name, kind = text(_string(stage.get("stage"))), stage.get("kind")
        shown = str(finished) if readable else "?"
        if kind in ("parse", "lingua"):
            cells[kind] = _figure(shown, finished, written, readable, writing(kind))
        elif kind == "classifier":
            classifiers.append((name, shown, finished, written, readable))
    if classifiers:
        written = sum(item[3] for item in classifiers)
        writes = writing("ml")
        cells["ml"] = {
            "text": " · ".join(shown for _, shown, _, _, _ in classifiers),
            "finished": sum(item[2] for item in classifiers),
            "readable": all(item[4] for item in classifiers),
            "title": "; ".join(f"{name}: " + _figure(shown, finished, each, readable, writes)["title"] for name, shown, finished, each, readable in classifiers),
            "unfinished": {"text": unfinished_words(written, writes), "writing": writes, "count": written} if written else None,
            # Each classifier folder's own figure, by its name (the source page's graph draws one step per classifier).
            "each": {name: _figure(shown, finished, each, readable, writes) for name, shown, finished, each, readable in classifiers},
        }
    return cells


def _figure(shown, finished, written, readable, writes):
    unfinished = {"text": unfinished_words(written, writes), "writing": writes, "count": written} if written else None
    title = f"{finished} finished files" + (", " + unfinished["text"] if unfinished else "") + ("" if readable else ", and a folder that could not be read")
    return {"text": shown, "finished": finished, "readable": readable, "title": title, "unfinished": unfinished}


def pending_steps(result):
    """The files left to run of each step of one source, from its `source.pending` answer: {the step's id in the source's graph (`graph.build`): {"pending" (the files a run would take now), "done" (the files it has done), "not_readable"}}, the first two None for a step that could not be read, whose `not_readable` says why (else None); or None when the source has no usable configuration. Raises ShapeError."""
    data = _data(result)
    sources = data.get("sources")
    _need(isinstance(sources, list) and len(sources) == 1 and isinstance(sources[0], dict))
    entry = sources[0]
    if entry.get("not_readable") or entry.get("found") is not True:
        return None
    steps = {}
    _need(isinstance(entry.get("steps"), list))
    for step in entry["steps"]:
        _need(isinstance(step, dict))
        reason = step.get("not_readable")
        steps[_string(step.get("step"))] = {"pending": None, "done": None, "not_readable": text(reason)} if reason else {"pending": _count(step.get("pending")), "done": _count(step.get("done")), "not_readable": None}
    return steps


def platform_title(platform, hf_dataset):
    """A source's platform as the pages name it, from its settings (`reddit`, `hf` or `custom`) or its status (as setup writes it: `reddit`, or `custom/<name>`, a Hugging Face source's too); any other text as it is."""
    return PLATFORM_TITLES.get("hf" if hf_dataset and platform != "reddit" else platform.split("/")[0], platform)


def origin_parts(settings):
    """A source's platform and what it holds, from its checked settings, for its row on the Overview: (the platform's title, its Hugging Face dataset or its data types joined, or None)."""
    detail = settings["hf_dataset"] if settings["platform"] == "hf" else " · ".join(settings["data_types"])
    return platform_title(settings["platform"], settings["hf_dataset"]), text(detail) if detail else None


def bytes_text(size):
    """A number of bytes as `sdp source size` writes it: `999 B`, then one decimal place in powers of 1000 (`1.0 kB`, `12.3 MB`, up to PB), rounded half up, in whole numbers only. Total over every int: from `SIZE_SHOWN_MAX` on, the text is "more than" that many PB."""
    if size < 1000:
        return f"{size} B"
    if size >= SIZE_SHOWN_MAX:
        return f"more than {SIZE_SHOWN_MAX // 1000 ** len(SIZE_UNITS)} PB"
    scale = 1
    for unit in SIZE_UNITS:
        scale *= 1000
        tenths = (size * 10 + scale // 2) // scale
        if tenths < 10000 or unit == SIZE_UNITS[-1]:
            return f"{tenths // 10}.{tenths % 10} {unit}"


def size_view(total, complete):
    """What the page shows of a source's size: {"text", "title", "bytes" (what the table is sorted by, at most `SIZE_SHOWN_MAX`)}; a total that is not complete (a folder could not be read whole) is "≥ " the bytes counted."""
    size = min(total, SIZE_SHOWN_MAX)
    if complete:
        return {"text": bytes_text(total), "title": SIZE_TITLE + (f": {total} bytes" if total < SIZE_SHOWN_MAX else ""), "bytes": size}
    return {"text": "≥ " + bytes_text(total), "title": SIZE_AT_LEAST, "bytes": size}


def size_figure(result):
    """The size of one source from its `source.size` answer (`size_view`), or None when the source has no readable configuration (`found` false, or `not_readable` set). Reads only `found`, `total_bytes` (a whole number from 0 on, not a boolean) and `complete` (a boolean); raises ShapeError for an answer of another shape."""
    data = _data(result)
    sources = data.get("sources")
    _need(isinstance(sources, list) and len(sources) == 1 and isinstance(sources[0], dict))
    entry = sources[0]
    _need(isinstance(entry.get("found"), bool))
    # A config that was found but cannot be used (not a mapping, `paths` not a mapping) measures nothing: no size, rather than "≥ 0 B".
    if not entry["found"] or entry.get("not_readable"):
        return None
    total, complete = entry.get("total_bytes"), entry.get("complete")
    _need(isinstance(total, int) and not isinstance(total, bool) and total >= 0 and isinstance(complete, bool))
    return size_view(total, complete)


def _time(value):
    """A run's time (`2026-11-21T10:15:00Z`) as a datetime, or None when it has none."""
    try:
        at = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def newest_first(runs):
    """The runs of a runs block by their start, the newest first (`run.list` puts the runs without a record after the recorded ones); a run without one comes last."""
    earliest = datetime.min.replace(tzinfo=timezone.utc)
    return sorted(runs["rows"], key=lambda row: _time(row["started"]) or earliest, reverse=True)


def run_flag(run, key):
    """The value a run was started with for `key` (a row of `pages.runs_block`), or None when it has none."""
    value = dict(run["flags"]).get(key)
    return None if value == "-" else value


def step_cells(nodes, states, href):
    """The steps of a source's row, from the nodes of its graph (`graph.build`, the files left out) and what is known of them (`management.graph_model`'s states, by node id), in the graph's order from the left: each `label`, `text` (the files left to run, "up to date", "after parse", the files done while it runs, what failed), `look` (the kit's class), `value` and `max` of its bar, `title` and `href` (the source's page, `href`, with the step's panel, where it is run). A step whose files to run were not read is "–", unless it runs or failed."""
    cells = []
    for node in sorted(nodes, key=lambda node: node["column"]):
        if node["profile"] is None:
            continue
        label, step, place = node["label"], states.get(node["id"]), f"{href}?tab=graph&step={node['id']}#run"
        if step is None or (step["left"] is None and step["state"] not in ("run", "fail")):
            cells.append({"label": label, "text": "–", "look": "", "value": 0, "max": 1, "title": f"{label}: not read", "href": place})
            continue
        state, count, total = step["state"], step["count"], step["total"]
        said = {
            "run": "running", "fail": f"{step['failed']} failed" if step["failed"] else "not readable",
            "queued": f"{step['left']} to run" if step["left"] else f"after {step['after']}", "done": "up to date", "idle": "no files yet",
        }[state]
        title = [f"{label}: {said}"] + ([step["line"]] if state != "idle" else []) + ([f"on GPU worker {step['worker']}"] if step["worker"] else [])
        if step["note"] and not step["note"]["warn"]:
            title.append(unfinished_words(step["note"]["count"], True))
        value, most = (count, total) if total else (int(state == "done"), 1)
        cells.append({"label": label, "text": f"{count}/{total}" if state == "run" and total else said, "look": "later" if state == "queued" and not step["left"] else STEP_LOOKS[state], "value": value, "max": most, "title": " · ".join(title), "href": place})
    return cells


def last_run(runs, name):
    """What the Last run cell of the source `name` says, from the runs block: `look`, `what` ("running", or the newest run's step), `when` (its result and when it ended, or when it started), `at` (that time in seconds, what the table is sorted by; None: not known) and `title` (with the exact time)."""
    from social_data_pipeline.webui import kept, management  # here, not at the top: both import this module

    if not runs["ok"]:
        return {"look": "", "what": "–", "when": "", "at": None, "title": "The runs could not be read."}
    rows = management.runs_rows([row for row in newest_first(runs) if row["source"] == name], time.time())
    run = next((row for row in rows if row["alive"]), rows[0] if rows else None)
    if run is None:
        return {"look": "", "what": "–", "when": "", "at": None, "title": "no recent run"}
    ended, started = kept._seconds(run["ended"]), kept._seconds(run["started"])
    at = started if ended is None else ended
    # A task's label stands before its source with a dot between them. In a row the exit code is left out, and the day is enough: the title has both.
    what = run["what"].strip(" ·")
    word, exact = run["word"].split(" · ")[0], f"{what} {run['word']}"
    when = word if ended is not None or at is None else "started" if run["cls"] == "run" else f"{word}, started"
    if at is not None:
        said = kept.ago(at)
        when += " " + re.sub(" [0-9]{2}:[0-9]{2}$", "", said["text"])
        exact += f", {'started' if ended is None else 'ended'} {said['title']}"
    return {"look": run["cls"], "what": "running" if run["cls"] == "run" else what, "when": when, "at": at, "title": exact}


def failed_run(runs, name):
    """The newest pipeline run of the source `name` that failed (it ended with an exit code other than 0) and after which no run of the same profile, classifier and file filter succeeded, a row of `management.runs_rows`; None without one, and when the runs were not read. A task, a cancelled run and a lost one neither fail nor succeed here."""
    from social_data_pipeline.webui import management  # here, not at the top: it imports this module

    succeeded = []  # a list: a recorded value can be of any JSON shape, and a set takes no list
    for run in management.runs_rows([row for row in newest_first(runs) if row["source"] == name and row["label"] is None], time.time()) if runs["ok"] else []:
        # The values as recorded, not as shown: a shown one is cut, and "-" there is also no value.
        attempt = (run["profile"], run["raw_choice"])
        if run["cls"] == "ok":
            succeeded.append(attempt)
        elif run["cls"] == "bad" and attempt not in succeeded:
            return run
    return None


def run_files(run, nodes, states):
    """The files done by the step a run alive works on, "30/36", from the steps of its source's graph and their states; None when they are not known, or the run has no step (a task)."""
    steps = [states[node["id"]] for node in nodes if node["profile"] == run["profile"] and node["id"] in states and run_flag(run, "classifier") in (None, node["classifier"])]
    if not steps or None in [step["total"] for step in steps]:
        return None
    return f"{sum(step['count'] for step in steps)}/{sum(step['total'] for step in steps)}"


def running_rows(runs, rows):
    """The runs alive, the newest first, each a row of `management.runs_rows` with `files` (`run_files`, from the sources' rows `rows`), `classifier` and `worker` (the GPU worker it is on), each None when there is none. `runs` is a block of `run.list`; nothing when it was not read."""
    from social_data_pipeline.webui import management  # here, not at the top: it imports this module

    files = {run: figure for row in rows for run, figure in row["run_files"].items()}
    alive = [run for run in newest_first(runs) if run["alive"]] if runs["ok"] else []
    return [{**run, "files": files.get(run["id"]), "classifier": run_flag(run, "classifier"), "worker": run_flag(run, "worker")} for run in management.runs_rows(alive, time.time())]


def source_row(row, answers, runs):
    """One source's row of the Overview: `name`, `href`, `key` (None for a name that is not plain: no link, no figures), `platform` and `detail` (`origin_parts`, None when not known), `size` (`size_figure`, or None), `dumps` (the files in its dumps folder, or None), `steps` (`step_cells`), `left` (the files left to run in all its steps, None when no step's were read), `last` (`last_run`), `run_files` (per id of a run alive on it, `run_files`) and `problems` (each `text`, `title`, `look`: `bad`, `warn` or none, and `href` or None): its failed loads, its failed run (`failed_run`, with the way to its log), files that cannot be read, unfinished files that no run writes, and each read that failed. `row` is a row of `sources_block`, `runs` a block of `run.list` (`ok`, `docker_available`, `rows`), `answers` what is known of the source: `settings`, `pending`, `progress`, `status` and `size`, each the answer of its verb, or left out."""
    from social_data_pipeline.webui import graph, management, pages  # here, not at the top: two of them import this module

    name, problems, unread = row["name"], [], []
    alive = {"ok": True, "docker_available": runs["docker_available"], "rows": [run for run in runs["rows"] if run["alive"]]} if runs["ok"] else {"ok": False, "docker_available": False, "rows": []}
    writing = writing_of(alive, name)

    def made(key, label, make):
        if key not in answers:
            return None
        kind, value = answers[key]
        try:
            block = make(value) if kind == "ok" else None
            line = "the source has no readable configuration." if kind == "ok" else words.sentence(value)
        except Exception:
            block, line = None, SHAPE_SENTENCE
        if block is None:
            unread.append(f"{label} not read: {line}")
        return block

    def found(value):
        block = pages.source_status_block(value)
        return block if block["found"] else None

    settings = made("settings", "Settings", lambda value: management._graph_block(value, name))
    if settings and "unusable" in settings:
        unread.append(settings["unusable"])
        settings = None
    made("pending", "Files to run", pending_steps)
    progress = made("progress", "Finished files", lambda value: progress_cells(value, writing))
    status = made("status", "Loads", found)
    size = made("size", "Size", size_figure)

    nodes, states = graph.build({"profiles": row["profiles"]})["nodes"], {}
    if settings:
        nodes = settings["graph"]["nodes"]
        try:
            states = management.graph_model(name, {"ok": True, **settings}, {"ok": True, **status} if status else {"ok": False}, answers.get("progress"), answers.get("size"), answers.get("pending"), alive, writing, None)["states"]
        except Exception:
            unread.append(f"The pipeline cannot be drawn: {SHAPE_SENTENCE}")
    failed = sum(pages._number(entry["failed_count"]) or 0 for view in status["ingestion"] for entry in view["entries"]) if status else 0
    if failed:
        line = f"{failed} failed load{'s' if failed != 1 else ''}"
        loads = [profile for profile in pages.LOAD_VIEWS if (pages.load_figure(status, profile) or {}).get("failed")]
        problems.append({"text": line, "title": line, "look": "bad", "href": f"{row['href']}?tab={management.failed_tab(loads)}" if row["href"] else None})
    run = failed_run(runs, name)
    if run:
        problems.append({"text": f"{SHORT_PROFILES.get(run['profile'], run['profile'])} failed", "title": f"{run['profile']} {run['word']}", "look": "bad", "href": f"{run['href']}#output-title" if run["href"] else None})
    for node in nodes:
        state = states.get(node["id"])
        # A step that failed without a failed load: its files, its state files or its config cannot be read.
        if state and state["state"] == "fail" and not state["failed"]:
            problems.append({"text": f"{node['label']}: not readable", "title": f"{node['label']}: {state['line']}", "look": "bad", "href": None})
    unfinished = {}
    for cell in (progress or {}).values():
        if cell["unfinished"] and cell["unfinished"]["writing"] is not True:
            unfinished[cell["unfinished"]["writing"]] = unfinished.get(cell["unfinished"]["writing"], 0) + cell["unfinished"]["count"]
    problems += [{"text": unfinished_words(count, writes), "title": unfinished_words(count, writes), "look": "warn", "href": None} for writes, count in unfinished.items()]
    problems += [{"text": line, "title": line, "look": "", "href": None} for line in unread]

    platform, detail = origin_parts(settings["settings"]) if settings else (None, None)
    left = [step["left"] for step in states.values() if step["left"] is not None]
    return {
        "name": name, "href": row["href"], "key": cell_key(name) if row["href"] else None, "platform": platform, "detail": detail, "size": size, "dumps": management._dumps_files(answers.get("size")),
        "steps": step_cells(nodes, states, row["href"]), "left": sum(left) if left else None, "last": last_run(runs, name), "run_files": {run["id"]: run_files(run, nodes, states) for run in alive["rows"] if run["source"] == name}, "problems": problems,
    }


def source_rows(listed, answers, runs):
    """The rows of the sources table (`source_row`) for the rows of `sources_block`, the largest on disk first and those whose size is not known last; `answers` holds, by its name, what is known of each source. A source whose name is not plain is not read and says so."""
    rows = []
    for row in listed:
        made = source_row(row, answers.get(row["name"], {}) if row["href"] else {}, runs)
        if not row["href"]:
            line = "Not read: its name is not a plain name."
            made["problems"].append({"text": line, "title": line, "look": "", "href": None})
        rows.append(made)
    return sorted(rows, key=lambda row: (row["size"] is None, -row["size"]["bytes"] if row["size"] else 0, row["name"].lower()))


def total_size(listed, answers):
    """The sources' size on disk together (`size_view`), from `answers` as `source_rows` takes them: "at least" when the read of a source's size failed, or did not read it whole; None while the size of a source with a plain name was not asked, and when none could be read."""
    listed, sizes = [row for row in listed if row["href"]], []
    if any("size" not in answers.get(row["name"], {}) for row in listed):
        return None
    for row in listed:
        kind, value = answers[row["name"]]["size"]
        try:
            if kind == "ok" and size_figure(value) is not None:
                sizes.append((value["data"]["sources"][0]["total_bytes"], value["data"]["sources"][0]["complete"]))
        except Exception:
            continue
    return size_view(sum(total for total, _ in sizes), len(sizes) == len(listed) and all(complete for _, complete in sizes)) if sizes else None


def kept_answers(listed, find):
    """What is kept of the sources of `sources_block`'s rows, in the shape `source_rows` takes, without asking anything: `find(verb, **fields)` gives a kept answer or None."""
    return {row["name"]: {key: answer for key, verb in SOURCE_READS if (answer := find(verb, name=row["name"])) is not None} for row in listed if row["href"]}


def kept_rows(listed, find, runs):
    """(the rows of the sources table, `source_rows`; the sources' size together, `total_size`) from what is kept: `listed`, `find` and `runs` as `kept_answers` and `source_rows` take them."""
    known = kept_answers(listed, find)
    return source_rows(listed, known, runs), total_size(listed, known)


def can_be_shown(verb, name, answer):
    """Whether an answer of `source.list` (`name` None) or of one of a source's reads (`SOURCE_READS`, `name` a plain name), one that was saved, has the shape the pages read. Settings that cannot be used count as none: they are read again."""
    from social_data_pipeline.webui import management, pages  # here, not at the top: both import this module

    if (name is None) != (verb == "source.list") or (name is not None and link("", name) is None):
        return False
    try:
        block = {
            "source.list": sources_block, "source.settings": lambda value: management._graph_block(value, name), "source.pending": pending_steps, "source.progress": lambda value: progress_cells(value, lambda profile: None),
            "source.status": pages.source_status_block, "source.size": size_figure,
        }[verb](answer)
        return not (verb == "source.settings" and "unusable" in block)
    except Exception:
        return False


class LiveSessionEnded:
    """What `read_live` returns when the broker has ended the session: the broker's error."""

    def __init__(self, error):
        self.error = error


def _ended(answer):
    return answer[0] == "error" and getattr(answer[1], "code", None) in SESSION_ENDING_CODES


def reads_of(name, settings):
    """The reads (`SOURCE_READS`) a source needs, its `source.settings` answer known (None: not yet): with settings that cannot be used, only these and its size."""
    from social_data_pipeline.webui import management  # here, not at the top: it imports this module

    try:
        usable = settings is None or (settings[0] == "ok" and "unusable" not in management._graph_block(settings[1], name))
    except Exception:
        usable = False
    return SOURCE_READS if usable else tuple(read for read in SOURCE_READS if read[0] in ("settings", "size"))


def read_source(name, ask):
    """The answers of a source's reads (`SOURCE_READS`, in their order) as `source_row` takes them, asked with `ask(verb, fields)`: only those it needs once its settings are known (`reads_of`); or `LiveSessionEnded`."""
    answers = {}
    for key, verb in SOURCE_READS:
        if key != "settings" and (key, verb) not in reads_of(name, answers["settings"]):
            continue
        answers[key] = ask(verb, {"name": name})
        if _ended(answers[key]):
            return LiveSessionEnded(answers[key][1])
    return answers


def read_row(session_error, name, ask, fresh, find):
    """One source's row read again: {"row": its `source_row`, "running": the runs alive (`running_rows`), "total": the sources' size together from what is kept (`total_size`)}; None when that failed as a whole (the broker did not confirm the session, the sources or the runs could not be read, `name` is not one of them): the page keeps what it shows; or `LiveSessionEnded`. `session_error()` is the broker's check of the session, asked first; `ask(verb, fields)` reads the sources, which can be kept ones, and the runs, `fresh(verb, fields)` this source's figures again; `find` is as in `kept_answers`, for the other sources."""
    from social_data_pipeline.webui import pages  # here, not at the top: it imports this module

    error = session_error()
    if error is not None:
        return LiveSessionEnded(error) if getattr(error, "code", None) in SESSION_ENDING_CODES else None
    made = {}
    for key, verb, block in (("list", "source.list", sources_block), ("runs", "run.list", pages.runs_block)):
        answer = ask(verb, {})
        if _ended(answer):
            return LiveSessionEnded(answer[1])
        made[key] = pages.build({key: answer}, {key: block})[key]
        if not made[key]["ok"]:
            return None
        if key == "list" and name not in [row["name"] for row in made["list"]["rows"] if row["href"]]:
            return None
    listed = [row for row in made["list"]["rows"] if row["href"]]
    answers = read_source(name, fresh)
    if isinstance(answers, LiveSessionEnded):
        return answers
    known = {**kept_answers(listed, find), name: answers}
    rows = {row["name"]: source_row(row, known[row["name"]], made["runs"]) for row in listed}
    return {"row": rows[name], "running": running_rows(made["runs"], rows.values()), "total": total_size(listed, known)}


def read_live(session_error, scheduler, ask):
    """The live figures of the Overview: {"broker": None or the sentence of a broker that did not confirm the session (then nothing else is asked), "queue": None (not set up, or nothing asked) or {"pending"} or {"failed", "why": None or a sentence}, "sources": None or the sentence of a failed `source.list`, "listed": None (that read failed, or nothing asked) or the sources (`sources_block`'s rows), "runs": None (nothing asked) or the block of `run.list` (`pages.runs_block`; when it failed no step says running, and unfinished files are not called "being written"), "workers": None (nothing asked) or the GPU workers' block (`pages.workers_block`) of `worker.list` with a ping}, or `LiveSessionEnded`. `session_error()` is the broker's check of the session, `scheduler` the way to the scheduler, `ask(verb, fields, timeout=LIVE_SECONDS)` a read of the broker. The workers are pinged in a thread of their own, with LIVE_WORKERS_SECONDS, while the rest is read."""
    from social_data_pipeline.webui import pages  # here, not at the top: it imports this module
    from social_data_pipeline.webui.scheduler import SchedulerUnavailable  # here, not at the top: `scheduler` imports `actions`, which imports this module

    model = {"broker": None, "queue": None, "sources": None, "listed": None, "runs": None, "workers": None}
    error = session_error()
    if error is not None:
        if getattr(error, "code", None) in SESSION_ENDING_CODES:
            return LiveSessionEnded(error)
        model["broker"] = words.sentence(error)
        return model

    # The GPU workers are pinged in a thread of their own while the rest is read: one that does not answer takes up to 10 s.
    pinged = {}
    pinger = threading.Thread(target=lambda: pinged.update(answer=ask("worker.list", {"ping": True}, LIVE_WORKERS_SECONDS)), daemon=True)
    pinger.start()

    kind, value = call_broker(lambda: scheduler, lambda made: made.call("queue.counts", {}, timeout=LIVE_SECONDS))
    if kind == "error" and isinstance(value, SchedulerUnavailable) and value.reason == "no_settings":
        pass
    elif kind == "error":
        model["queue"] = {"failed": "The scheduler did not answer.", "why": words.door_sentence(value)}
    elif not (isinstance(value, dict) and isinstance(value.get("pending"), int) and not isinstance(value["pending"], bool) and value["pending"] >= 0):
        model["queue"] = {"failed": "The scheduler's answer did not have the expected shape.", "why": None}
    else:
        model["queue"] = {"pending": value["pending"]}

    answers = {verb: ask(verb, {}) for verb in ("source.list", "run.list")}
    pinger.join(LIVE_WORKERS_SECONDS)
    if "answer" in pinged:
        answers["worker.list"] = pinged["answer"]
    ended = next((answer[1] for answer in answers.values() if _ended(answer)), None)
    if ended is not None:
        return LiveSessionEnded(ended)
    listed = build_block("source.list", answers["source.list"])
    model["sources"], model["listed"] = (None, listed["rows"]) if listed["ok"] else (listed["sentence"], None)
    model["runs"] = build_block("run.list", answers["run.list"])
    model["workers"] = pages.build({"workers": answers["worker.list"]}, {"workers": pages.workers_block})["workers"] if "worker.list" in answers else {"ok": False, "sentence": LIVE_TIME_OUT}
    return model
