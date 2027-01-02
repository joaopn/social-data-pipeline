"""The data of the Management pages besides the Overview, made from the answers of the read verbs: a source's ingestion state, finished files and error logs, the databases' status and checks, the runs, one run's facts, the broker's greeting and the audit log.

As in `overview`, each block is made on its own from one answer: a failed read, or an answer of a shape this module does not read, becomes that block's sentence and leaves the other blocks of the page. Every text that came from the broker is cleaned (`cleaning.clean_log_text`, one line for a value, whole lines for an error text) and escaped by the template; a value that is not text (a number, a list, an object from a state file) is shown as its JSON, cut to `VALUE_MAX_CHARS`; a name becomes a link only when it is a plain name. Standard library and this package only.
"""

import json
import re

from social_data_pipeline.webui import actions, assistant, words
from social_data_pipeline.webui.cleaning import clean_log_text
from social_data_pipeline.webui.overview import ALIVE_STATES, SHAPE_SENTENCE, STAGE_PROFILES, ShapeError, failure, link, text, unfinished_words

VALUE_MAX_CHARS = 300
# The line of the settings box's "This deployment" when the page could not ask the broker (its bound was full).
QUERY_LIMIT_BUSY = "The current limit could not be asked now: close the box and open it on the next page."
AUTO_TITLE_BUSY = "The current setting could not be asked now: close the box and open it on the next page."
CLAUDE_CODE_BUSY = "The installed version could not be asked now: close the box and open it on the next page."
# A Claude Code version as `chat.settings` names it (`chat.claude.VERSION`, the web UI's own copy).
CLAUDE_CODE_VERSION = re.compile(r"[0-9]{1,6}\.[0-9]{1,6}\.[0-9]{1,6}")
ERROR_TEXT_MAX_CHARS = 4000
DATABASE_NAMES = {"postgres": "PostgreSQL", "mongo": "MongoDB", "starrocks": "StarRocks"}
INGESTION_NAMES = {"postgres": "PostgreSQL", "mongo": "MongoDB", "sr_ingest": "StarRocks", "sr_ml": "StarRocks classifiers"}
# Where the loads of each database profile are in a `source.status` answer: the database view (its name in `source_status_block`) and the start of its state files' labels.
LOAD_VIEWS = {"sr_ingest": ("StarRocks", ""), "sr_ml": ("StarRocks classifiers", ""), "mongo_ingest": ("MongoDB", "ingest_"), "postgres_ingest": ("PostgreSQL", "ingest_"), "postgres_ml": ("PostgreSQL", "ml_")}


def _need(condition):
    if not condition:
        raise ShapeError()


def _string(value):
    _need(isinstance(value, str))
    return value


def _list(value):
    _need(isinstance(value, list))
    return value


def _dict(value):
    _need(isinstance(value, dict))
    return value


def _data(result):
    _need(isinstance(result, dict) and "data" in result)
    return result["data"]


def value_text(value):
    """Any JSON value as one line of text fit to show: a text cleaned, None as `-`, anything else as its compact JSON; at most VALUE_MAX_CHARS characters."""
    if value is None:
        return "-"
    if isinstance(value, str):
        shown = text(value)
    else:
        try:
            shown = text(json.dumps(value, ensure_ascii=False, separators=(",", ":")))
        except (TypeError, ValueError):
            shown = "-"
    return shown if len(shown) <= VALUE_MAX_CHARS else shown[:VALUE_MAX_CHARS] + "..."


def lines_text(value, max_chars=ERROR_TEXT_MAX_CHARS):
    """A text of several lines fit to show: cleaned, its end kept when it is longer than `max_chars`. A value that is not text is shown as `value_text` shows it."""
    if not isinstance(value, str):
        return value_text(value)
    cleaned = clean_log_text(value)
    return cleaned if len(cleaned) <= max_chars else "..." + cleaned[-max_chars:]


def _one_source(result):
    data = _dict(_data(result))
    sources = _list(data.get("sources"))
    _need(len(sources) == 1)
    entry = _dict(sources[0])
    _need(isinstance(entry.get("found"), bool))
    return entry, [text(_string(warning)) for warning in _list(entry.get("warnings", []))]


def source_status_block(result):
    """`found`, `warnings`, `platform`, `data_types`, `profiles` (as shown), `run_profiles` (the source's profiles that can be run, in the registry's order), `paths`, `hf_dataset` (None for a source without one) and `hf_downloaded`, and `ingestion` (per database view: `name`, `has_state_files`, `entries`) from a `source.status` answer for one source. Raises ShapeError."""
    entry, warnings = _one_source(result)
    block = {"found": entry["found"], "warnings": warnings}
    if not entry["found"]:
        return block
    profiles = [_string(profile) for profile in _list(entry.get("profiles"))]
    block["profiles"] = [text(profile) for profile in profiles]
    block["run_profiles"] = [profile for profile in actions.VALID_PROFILES if profile in profiles]
    block["platform"] = value_text(entry.get("platform"))
    block["data_types"] = [value_text(item) for item in _list(entry.get("data_types", []))]
    block["paths"] = [(text(_string(key)), value_text(value)) for key, value in _dict(entry.get("paths", {})).items()]
    # A Hugging Face source's dataset, and whether it was downloaded (its page offers Download until it was).
    block["hf_dataset"] = value_text(entry["hf_dataset"]) if isinstance(entry.get("hf_dataset"), str) else None
    block["hf_downloaded"] = entry.get("hf_downloaded") is True
    block["ingestion"] = []
    for view in _list(entry.get("ingestion", [])):
        _dict(view)
        _need(isinstance(view.get("has_state_files"), bool))
        db_type = _string(view.get("db_type"))
        rows = []
        for state in _list(view.get("entries", [])):
            _dict(state)
            rows.append({key: value_text(state.get(key)) for key in ("label", "count", "latest", "in_progress", "failed_count", "last_updated")})
        block["ingestion"].append({"name": INGESTION_NAMES.get(db_type, text(db_type)), "has_state_files": view["has_state_files"], "entries": rows})
    return block


def _number(value):
    """A count of the ingestion state as the page shows it (text), or None when it is no plain count."""
    return int(value) if isinstance(value, str) and value.isdigit() and len(value) <= 12 else None


def load_figure(status, profile):
    """The loads of a database profile (a key of LOAD_VIEWS) from the `source_status_block` of a source that was found: None when the profile has no state file; else `labels` (its state files' labels), `loaded` and `failed` (the files loaded and failed, summed over its state files; both None when a count is not a plain number)."""
    view_name, prefix = LOAD_VIEWS[profile]
    view = {view["name"]: view for view in status["ingestion"]}.get(view_name)
    entries = [entry for entry in view["entries"] if entry["label"].startswith(prefix)] if view else []
    if not entries:
        return None
    loaded = [_number(entry["count"]) for entry in entries]
    failed = [_number(entry["failed_count"]) for entry in entries]
    labels = [entry["label"] for entry in entries]
    if None in loaded or None in failed:
        return {"labels": labels, "loaded": None, "failed": None}
    return {"labels": labels, "loaded": sum(loaded), "failed": sum(failed)}


def source_progress_block(result, writing):
    """`found`, `warnings`, `not_readable`, `stages` (each with `stage`, `path`, `not_readable` and `data_types`: `data_type`, `state` as text, `count` (the finished files as text, None when not counted) and `note` (the rest of `state`, or None), `unfinished` (True when that text names files a run left unfinished, or whose run cannot be told), `newest`, and its parts `newest_name` and `newest_when`) and `output` from a `source.progress` answer for one source. `writing(profile)` says whether a run may be writing that stage's files now (`overview.writing_of`): the `.temp` files of a stage are "being written" only then. Raises ShapeError."""
    entry, warnings = _one_source(result)
    block = {"found": entry["found"], "warnings": warnings, "not_readable": value_text(entry["not_readable"]) if entry.get("not_readable") else None, "stages": [], "output": None}
    for stage in _list(entry.get("stages", [])):
        _dict(stage)
        profile = STAGE_PROFILES.get(stage.get("kind"))
        items = []
        for item in _list(stage.get("data_types", [])):
            _dict(item)
            unfinished = False
            finished, note = None, None
            if item.get("not_readable"):
                state = note = "not readable (" + value_text(item["not_readable"]) + ")"
            elif item.get("exists") is not True:
                state = note = "no folder yet"
            else:
                finished = value_text(item.get("finished"))
                state = finished + " finished"
                count = item.get("being_written")
                if count:
                    written = writing(profile) if profile else None
                    shown = count if isinstance(count, int) and not isinstance(count, bool) and count > 0 else value_text(count)
                    note = unfinished_words(shown, written)
                    state += ", " + note
                    unfinished = written is not True
            newest = item.get("newest")
            newest_text = newest_name = newest_when = None
            if isinstance(newest, dict):
                newest_name, newest_when = value_text(newest.get("name")), value_text(newest.get("modified"))
                newest_text = newest_name + " (" + newest_when + ")"
            items.append({"data_type": value_text(item.get("data_type")), "state": state, "count": finished, "note": note, "unfinished": unfinished, "newest": newest_text, "newest_name": newest_name, "newest_when": newest_when})
        block["stages"].append({"stage": value_text(stage.get("stage")), "path": value_text(stage.get("path")), "not_readable": value_text(stage["not_readable"]) if stage.get("not_readable") else None, "data_types": items})
    output = entry.get("output")
    if isinstance(output, dict):
        block["output"] = {"path": value_text(output.get("path")), "not_readable": value_text(output["not_readable"]) if output.get("not_readable") else None}
    return block


def error_logs_block(result, profile):
    """`found`, `warnings`, `files` (`label`, `failed`: `filename`, `timestamp`, `error`) and `sections` (`log_file`, `header`, `output`) of one profile from a `source.error_logs` answer for one source and that profile. Raises ShapeError."""
    entry, warnings = _one_source(result)
    block = {"found": entry["found"], "warnings": warnings, "files": [], "sections": []}
    if not entry["found"]:
        return block
    for checked in _list(entry.get("profiles", [])):
        _dict(checked)
        if checked.get("profile") != profile:
            continue
        for state_file in _list(checked.get("files", [])):
            _dict(state_file)
            failed = [{"filename": value_text(item.get("filename")), "timestamp": value_text(item.get("timestamp")), "error": lines_text(item.get("error"))} for item in (_dict(item) for item in _list(state_file.get("failed", [])))]
            block["files"].append({"label": value_text(state_file.get("label")), "failed": failed})
        for section in _list(checked.get("mongoimport_sections", [])):
            _dict(section)
            header = "\n".join(text(line) if isinstance(line, str) else value_text(line) for line in _list(section.get("header", [])))
            output = "\n".join(text(line) if isinstance(line, str) else value_text(line) for line in _list(section.get("output", [])))
            block["sections"].append({"log_file": value_text(section.get("log_file")), "header": lines_text(header), "output": lines_text(output)})
    return block


def databases_status_block(result):
    """`configured` and `rows` (per database: `name`, `db`, `title`, `running`, `ports`, `path`, `admin_user`), `mcp` (`name`, `port`, `running`, `read_only`) and `jobs` (`port`, `running`, or None) from a `db.status` answer. Raises ShapeError."""
    data = _dict(_data(result))
    configured = [_string(name) for name in _list(data.get("configured"))]
    block = {"configured": [db for db in actions.DATABASES if db in configured], "rows": [], "mcp": [], "jobs": None}
    if not configured:
        return block
    auth = _dict(data.get("auth"))
    _need(isinstance(auth.get("enabled"), bool))
    admins = {}
    for user in _list(auth.get("rw_users", [])):
        _dict(user)
        admins[_string(user.get("db"))] = value_text(user.get("user"))
    for entry in _list(data.get("databases")):
        _dict(entry)
        _need(isinstance(entry.get("running"), bool))
        name = _string(entry.get("db"))
        ports = [value_text(entry.get("port"))]
        if name == "starrocks":
            ports.append(value_text(entry.get("fe_http_port")))
        block["rows"].append({
            "db": name if name in actions.DATABASES else None,
            "name": text(name),
            "title": DATABASE_NAMES.get(name, text(name)),
            "running": entry["running"],
            "ports": ports,
            "path": value_text(entry.get("path")),
            "admin_user": admins.get(name) if auth["enabled"] else None,
        })
    for entry in _list(data.get("mcp") or []):
        _dict(entry)
        _need(isinstance(entry.get("running"), bool))
        block["mcp"].append({"name": text(_string(entry.get("db"))) + "-mcp", "port": value_text(entry.get("port")), "running": entry["running"], "read_only": entry.get("read_only") is True})
    jobs = data.get("jobs")
    if jobs is not None:
        _dict(jobs)
        _need(isinstance(jobs.get("running"), bool))
        block["jobs"] = {"port": value_text(jobs.get("port")), "running": jobs["running"]}
    return block


def databases_verify_block(result):
    """`clean` (no drift anywhere), `message`, `warnings` and `results` (by name: `ok`, `findings` with `category`, `message`, `fix`) from a `db.verify` answer. Raises ShapeError."""
    data = _dict(_data(result))
    report = _dict(data.get("report"))
    _need(isinstance(report.get("ok"), bool))
    results = {}
    for name, outcome in _dict(report.get("results", {})).items():
        _string(name)
        _dict(outcome)
        _need(isinstance(outcome.get("ok"), bool))
        findings = []
        for finding in _list(outcome.get("findings", [])):
            _dict(finding)
            findings.append({key: value_text(finding.get(key)) for key in ("category", "message", "fix")})
        results[name] = {"name": text(name), "ok": outcome["ok"], "findings": findings}
    return {"clean": report["ok"], "message": value_text(report["message"]) if "message" in report else None, "warnings": [value_text(warning) for warning in _list(data.get("warnings", []))], "results": results}


def run_row(run):
    """One run of a `run.list` answer as a row: every value as text, the id a link when it has the form of a run id, the source a link when it is a plain name. A task (kind `task`: a CLI action started as a run) has `label` and `task` (its verb), shown where a pipeline run shows its profile; both are None for any other run. `raw_choice` is its classifier and its file filter as recorded (an empty one is None), only to compare runs by (`overview.failed_run`): never shown. Raises ShapeError."""
    _dict(run)
    flags = run["flags"] if isinstance(run.get("flags"), dict) else {}
    run_id, source, state, kind = run.get("id"), run.get("source"), run.get("state"), run.get("kind")
    return {
        "id": value_text(run_id),
        "raw_id": run_id if actions.is_run_id(run_id) else None,
        "href": "/runs/" + run_id if actions.is_run_id(run_id) else None,
        "kind": value_text(kind),
        "profile": value_text(run.get("profile")),
        "label": value_text(run.get("label")) if kind == "task" else None,
        "task": value_text(run.get("task")) if kind == "task" else None,
        "source": value_text(source),
        "source_href": link("/sources/", source),
        "state": value_text(state),
        "started": value_text(run.get("started")),
        "ended": value_text(run.get("ended")),
        "exit_code": value_text(run.get("exit_code")),
        "started_by": value_text(run.get("started_by")),
        "flags": [(text(key), value_text(value)) for key, value in flags.items() if isinstance(key, str)],
        "raw_choice": [None if flags.get(key) == "" else flags.get(key) for key in ("classifier", "filter")],
        "alive": state in ALIVE_STATES,
    }


def runs_block(result):
    """`docker_available` and `rows` (every run, as `run_row` makes it) from a `run.list` answer. Raises ShapeError."""
    data = _dict(_data(result))
    _need(isinstance(data.get("docker_available"), bool))
    return {"docker_available": data["docker_available"], "rows": [run_row(run) for run in _list(data.get("runs"))]}


def run_facts_block(result, run_id):
    """`docker_available` and `run` (the row of the run of this id, or None when the list does not hold it) from a `run.list` answer. Raises ShapeError."""
    data = _dict(_data(result))
    _need(isinstance(data.get("docker_available"), bool))
    found = next((run for run in _list(data.get("runs")) if isinstance(run, dict) and run.get("id") == run_id), None)
    return {"docker_available": data["docker_available"], "run": run_row(found) if found is not None else None}


# What the Services page says of a worker's GPU image (`worker.protocol.IMAGE_STATES`).
IMAGE_WORDS = {"built": "built", "building": "being built", "missing": "not built yet: the worker builds it when it takes its first classifier run"}


def workers_block(result):
    """`sdp_version` (this deployment's) and `rows` (one per GPU worker, in the answer's order) from a `worker.list` answer (`sdp.get_worker_list`, wrapped as `{"data": ...}`), read with a ping or without one. A row: `name`, `raw_name` (the name for a form, None when it is not a plain name), `key` (the name in hexadecimal, for an element id), `shared_folder`, `gpus` (the GPU ids as one text, None for a worker added before GPUs were a worker setting), `folder_present`, `start_line` (the command that starts it on the GPU machine), `state` (`unasked`: read without a ping; `responding`; `silent`: it did not answer) and `problem` (why it did not answer, or that it was not asked), `version` (the worker's, None unless it answered) and `version_differs`, `image` (what is said of its GPU image) and `image_tag`, `run` (the run id in hand, None for none) and `run_id` (that id when it has a run id's form), `attention` (it did not answer, or runs another SDP version). Raises ShapeError."""
    data = _dict(_data(result))
    rows = []
    for worker in _list(data.get("workers")):
        _dict(worker)
        name, responding, matches = _string(worker.get("name")), worker.get("responding"), worker.get("version_matches")
        _need(responding is None or isinstance(responding, bool))
        _need(matches is None or isinstance(matches, bool))
        state = "unasked" if responding is None else "responding" if responding else "silent"
        image, run, gpus = worker.get("image"), worker.get("run"), worker.get("gpus")
        answered = state == "responding"
        rows.append({
            "name": text(name), "raw_name": name if actions.is_plain_name(name) else None, "key": name.encode("utf-8", "replace").hex(),
            "shared_folder": value_text(worker.get("shared_folder")), "gpus": None if gpus is None else ", ".join(value_text(gpu) for gpu in _list(gpus)), "folder_present": worker.get("folder_present") is not False,
            "start_line": value_text(worker.get("start_line")),
            "state": state, "problem": None if answered else value_text(worker.get("problem")),
            "version": value_text(worker.get("sdp_version")) if answered else None, "version_differs": answered and matches is False,
            "image": IMAGE_WORDS.get(image, value_text(image)) if answered else None, "image_tag": value_text(worker.get("image_tag")) if answered else None,
            "run": None if run is None or not answered else value_text(run), "run_id": run if answered and actions.is_run_id(run) else None,
            "attention": state == "silent" or (answered and matches is False),
        })
    return {"sdp_version": value_text(data.get("sdp_version")), "rows": rows}


def hello_block(result):
    """`protocol` and `password_set` (as text) from the broker's `hello`. Raises ShapeError."""
    _dict(result)
    password_set = result.get("password_set")
    return {"protocol": value_text(result.get("protocol")), "password_set": {True: "yes", False: "no", None: "cannot be told (the password file cannot be used)"}.get(password_set, value_text(password_set))}


# The events of the audit log that are no call of an action, in words (`control.audit.EVENTS`).
AUDIT_EVENTS = {
    "broker_start": "The broker started", "broker_stop": "The broker stopped", "login": "Logged in", "logout": "Logged out", "session_end": "The session ended",
    "step_up_failed": "A wrong management password was given", "password_checked": "The management password was checked", "counts": "Reads and refused logins counted",
    "tail_changed": "The end of the log was changed from outside", "repaired": "A cut-off line of the log was closed",
}
# The fields of a call that say what it was about, in the order the row names them.
AUDIT_SUBJECT = ("profile", "source", "name", "service", "db", "database", "file", "run_id", "worker")


def _audit_outcome(line):
    """The outcome of a line of the audit log as (a class of the kit's `.st`, the words, a refused call's sentence as their title or None)."""
    event, value, exit_code = line.get("event"), next((line[key] for key in ("outcome", "code", "reason") if line.get(key) is not None), None), line.get("exit_code")
    if event == "call_accepted":
        return "", "accepted", None
    if event == "call_refused":
        return "bad", "refused \u00b7 " + value_text(value), words.CODE_SENTENCES.get(value) if isinstance(value, str) else None
    if event == "call_ended" and value == "exited" and exit_code is not None:
        return ("ok", "done", None) if exit_code == 0 else ("bad", "failed \u00b7 exit " + value_text(exit_code), None)
    said = value_text(value) + (" \u00b7 exit " + value_text(exit_code) if exit_code is not None else "")
    return ("ok" if value == "started" else "bad") if event == "call_ended" else "", said, None


def audit_block(result):
    """`rows`, newest first, from an `audit.list` answer, every value text: `time`, `what` (the title of the action a call was for, else the event in words), `subject` (what the call was about: its source, service, file..., or None), `session` (or None), `action` (the call's verb, else the event's name) and `cls`, `outcome` and `hint` (`_audit_outcome`). A line the log could not read and the mark of older lines left out are rows of their own. Raises ShapeError."""
    rows = []
    for line in reversed(_list(_data(result))):
        _dict(line)
        aside = "A line the log could not read" if line.get("unreadable") is True else "Older lines left out: too large to send" if line.get("truncated") is True else None
        if aside:
            rows.append({"time": "-", "what": aside, "subject": None, "session": None, "action": "-", "cls": "", "outcome": "-", "hint": None})
            continue
        event, verb, fields = line.get("event"), line.get("verb"), line.get("fields")
        if event in ("call_accepted", "call_ended", "call_refused"):
            what = actions.TABLE[verb].title if isinstance(verb, str) and verb in actions.TABLE else value_text(verb)
        else:
            what = AUDIT_EVENTS.get(event, value_text(event)) if isinstance(event, str) else value_text(event)
        subject = ", ".join(value_text(fields[key]) for key in AUDIT_SUBJECT if isinstance(fields.get(key), str)) if isinstance(fields, dict) else ""
        cls, outcome, hint = _audit_outcome(line)
        rows.append({
            "time": value_text(line.get("t")), "what": what, "subject": subject or None, "session": None if line.get("session") is None else value_text(line["session"]),
            "action": value_text(event if verb is None else verb), "cls": cls, "outcome": outcome, "hint": hint,
        })
    return {"rows": rows}


def build(answers, makers):
    """Blocks from answers: `answers` maps a key to `("ok", result)` or `("error", error)`, `makers` maps the same key to the function that makes its block from the result. Each block is `{"ok": True, ...}` or `{"ok": False, "sentence", "errors", "code"}`; a key without an answer is left out."""
    blocks = {}
    for key, make in makers.items():
        if key not in answers:
            continue
        outcome, value = answers[key]
        if outcome == "ok":
            try:
                blocks[key] = {"ok": True, **make(value)}
            # Any exception, as in `overview.build`: one block must never fail the page.
            except Exception:
                blocks[key] = {"ok": False, "sentence": SHAPE_SENTENCE, "errors": None, "code": "shape"}
            continue
        blocks[key] = {"ok": False, "code": getattr(value, "code", None), **failure(value)}
    return blocks



def connections_model(kind, value):
    """Only the broker can report connections or supply a sign-in link. Older brokers omit this section."""
    if kind != "ok":
        return None
    try:
        data = _dict(_data(value))
        state = _dict(data.get("connections"))
        _need(all(isinstance(state.get(key), bool) for key in ("claude", "api", "codex")))
        models = state.get("models")
        _need(isinstance(models, list) and len(models) <= assistant.MODELS_MAX and all(assistant.is_model(name) for name in models))
    except ShapeError:
        return None
    url = state.get("login_url")
    return {
        **{key: state[key] for key in ("claude", "api", "codex")},
        "login_url": url if isinstance(url, str) and url.startswith("https://auth.openai.com/") else None,
        "claude_models": [name for name in models if name in ("opus", "sonnet", "haiku")],
        **{key + "_models": [name.split(":", 1)[1] for name in models if name.startswith(key + ":")] for key in ("codex", "api", "compatible")},
    }


def query_limit_model(kind, value):
    """The settings box's section "This deployment" from the answer of `chat.settings` (`kind`, `value` as `call_broker` gives them; the broker answers this read with `{"data": <what sdp.get_chat_settings returns>}`): `seconds` (the limit in force, or None), `default` (whether .env sets none), `default_seconds`, `max_seconds` (the form's bound, the web side's own copy), `problem` (the CLI's sentence why there is no limit to show, cleaned) and `failure` (the sentence of a failed read or of an answer of another shape). Without a failure the form is shown, with the limit in force as its value when there is one."""
    model = {"seconds": None, "default": False, "default_seconds": None, "max_seconds": actions.CHAT_QUERY_SECONDS_MAX, "problem": None, "failure": None}
    if kind != "ok":
        model["failure"] = words.sentence(value)
        return model
    try:
        data = _data(value)
        _need(isinstance(data, dict))
        limit = data.get("query_limit")
        _need(isinstance(limit, dict))
        seconds, default, default_seconds, problem = limit.get("seconds"), limit.get("default"), limit.get("default_seconds"), limit.get("problem")
        _need(isinstance(default, bool) and _is_seconds(default_seconds))
        _need((seconds is None and isinstance(problem, str)) or (_is_seconds(seconds) and problem is None))
    except ShapeError:
        model["failure"] = SHAPE_SENTENCE
        return model
    model.update(seconds=seconds, default=default, default_seconds=default_seconds, problem=None if problem is None else text(problem[:ERROR_TEXT_MAX_CHARS]))
    return model


def auto_title_model(kind, value):
    """The switch of generated chat titles in the settings box's section "This deployment", from the same answer of `chat.settings` (`kind`, `value` as `call_broker` gives them; the broker answers this read with `{"data": <what sdp.get_chat_settings returns>}`): `on` (True, False, or None when there is no setting to show), `default` (whether .env sets none), `problem` (the CLI's sentence why there is no setting to show, cleaned) and `failure` (the sentence of a failed read or of an answer of another shape, a broker without the switch included). Without a failure the form is shown, with the setting in force selected when there is one. A failure here leaves the query limit's part alone."""
    model = {"on": None, "default": False, "problem": None, "failure": None}
    if kind != "ok":
        model["failure"] = words.sentence(value)
        return model
    try:
        data = _data(value)
        _need(isinstance(data, dict))
        setting = data.get("auto_title")
        _need(isinstance(setting, dict))
        on, default, problem = setting.get("on"), setting.get("default"), setting.get("problem")
        _need(isinstance(default, bool))
        _need((on is None and isinstance(problem, str)) or (isinstance(on, bool) and problem is None))
    except ShapeError:
        model["failure"] = SHAPE_SENTENCE
        return model
    model.update(on=on, default=default, problem=None if problem is None else text(problem[:ERROR_TEXT_MAX_CHARS]))
    return model


def claude_code_model(kind, value):
    """Claude Code in the settings box's section "This deployment", from the same answer of `chat.settings` (`kind`, `value` as `call_broker` gives them; the broker answers this read with `{"data": <what sdp.get_chat_settings returns>}`): `installed` (the installed version, or None), `tested` (the version the gateway's lists were measured with), `differs` (both known and not equal), `problem` (the CLI's sentence why the installed version cannot be told, cleaned) and `failure` (the sentence of a failed read or of an answer of another shape, a broker without Claude Code's part included). Without a failure the install form is shown. A failure here leaves the other parts alone."""
    model = {"installed": None, "tested": None, "differs": False, "problem": None, "failure": None}
    if kind != "ok":
        model["failure"] = words.sentence(value)
        return model
    try:
        data = _data(value)
        _need(isinstance(data, dict))
        setting = data.get("claude_code")
        _need(isinstance(setting, dict))
        installed, tested, problem = setting.get("installed"), setting.get("tested"), setting.get("problem")
        _need(isinstance(tested, str) and CLAUDE_CODE_VERSION.fullmatch(tested) is not None)
        _need((installed is None and (problem is None or isinstance(problem, str))) or (isinstance(installed, str) and CLAUDE_CODE_VERSION.fullmatch(installed) is not None and problem is None))
    except ShapeError:
        model["failure"] = SHAPE_SENTENCE
        return model
    model.update(installed=installed, tested=tested, differs=installed is not None and installed != tested, problem=None if problem is None else text(problem[:ERROR_TEXT_MAX_CHARS]))
    return model


def _is_seconds(value):
    return isinstance(value, int) and not isinstance(value, bool) and 1 <= value <= actions.CHAT_QUERY_SECONDS_MAX
