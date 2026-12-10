"""The files through which the main deployment and a GPU worker talk: the folder layout under the shared folder, the formats of the files, and their bounded readers and atomic writers. Both sides import this module; it uses the standard library only (and the run store's id helpers, which do too).

One worker's exchange lives in `<shared folder>/.sdp-workers/<worker name>/`:

| Path | Writer | Content |
|---|---|---|
| `ping.json` | main | a random token: the main deployment asks whether the worker answers |
| `pong.json` | worker | the token of the last ping it read, its SDP version, image state and tag, the run in hand |
| `tasks/<run id>.json` | main | one classifier run to do (nothing secret) |
| `cancel/<run id>` | main | empty; its presence asks the worker to stop that run |
| `runs/<run id>/state.json` | worker | where the run is: accepted, refused, building image, running, cancelling, ended, cancelled, failed |
| `runs/<run id>/log` | worker | the run's output, appended in pieces |
| `runs/<run id>/config/` | main | the snapshot of the configuration the `ml` stage reads, written before the task; mounted read-only at `/app/config` |

Liveness is asked on demand: the main deployment writes `ping.json` when it needs to know (a listing of the workers, the check before a run, a run whose log and state have been quiet for a while) and waits up to PING_WAIT_SECONDS for `pong.json` to change; the worker, which looks at its folder every few seconds and otherwise writes nothing while idle, answers a ping it has not answered yet on its next look. No time from one machine is compared with the other's clock.

Each file has one writer. Every write other than an append to a log goes to a temporary file in the same folder that is then renamed into place (`os.replace`), so a reader on either machine sees the old content or the new and never a part of either, and no lock has to cross machines. Files are created with mode 0644 and folders with 0755 (less what the umask removes): the two sides may read each other's files as different users, and nothing here is secret.

Readers never raise on a file's content: they open without following a link and without blocking, accept only a regular file under a size cap, parse strict JSON (no duplicate keys, no NaN or Infinity) and check every field, and answer `(value, None)` or `(None, why)`. Path builders raise ValueError for a worker name or run id of the wrong shape, before any path is built.
"""

import contextlib
import json
import os
import re
import secrets
import stat
import unicodedata
from datetime import datetime, timezone

from social_data_pipeline import runstore

# Run ids have the shape of the run store's recorded runs, so a worker run can be a recorded run of the main deployment under the same id.
RUN_ID_PATTERN = runstore.RUN_ID_PATTERN
new_run_id = runstore.new_run_id

# Version 3: liveness by ping and pong instead of a heartbeat. Version 2: the task's paths are relative to the shared folder (version 1 had absolute paths, the same on both machines).
PROTOCOL_VERSION = 3

WORKERS_FOLDER = ".sdp-workers"
PING_NAME = "ping.json"
PONG_NAME = "pong.json"
TASKS_FOLDER = "tasks"
TASK_SUFFIX = ".json"
CANCEL_FOLDER = "cancel"
RUNS_FOLDER = "runs"
STATE_NAME = "state.json"
LOG_NAME = "log"

CONFIG_FOLDER = "config"

# The worker looks at `ping.json` at least this often, whatever its task poll setting.
PING_LOOK_SECONDS = 2
# How long the main deployment waits for the answer to a ping: twice the worker's look plus a margin for a shared folder over NFS, which can hold a new file back for a few seconds. Measured on the main deployment's own monotonic clock.
PING_WAIT_SECONDS = 10
# A run followed by the main deployment whose log and state have not changed for this long is pinged; an unanswered ping is said, and the run is still followed.
QUIET_SECONDS = 300
# How long the main deployment waits, after it wrote a cancel file, for the worker to report the run cancelled: the worker looks for the file about once a second, stops the container with the interrupt signal and up to 30 s of grace, and a shared folder over NFS can hold a new file back for a few seconds.
CANCEL_WAIT_SECONDS = 90

# A worker's name is a folder name under .sdp-workers/. Checked with re.fullmatch: re.match with "$" accepts a trailing newline.
WORKER_NAME_PATTERN = r"[a-z0-9][a-z0-9_-]{0,31}"
_TIME_PATTERN = r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"
_VERSION_PATTERN = r"[0-9A-Za-z][0-9A-Za-z.+_-]{0,63}"
_TOKEN_PATTERN = r"[0-9a-f]{32}"

TASK_MAX_BYTES = 16384
PING_MAX_BYTES = 1024
PONG_MAX_BYTES = 4096
STATE_MAX_BYTES = 8192
REASON_MAX_CHARS = 1000
PATH_MAX_CHARS = 4096
IMAGE_TAG_MAX_CHARS = 256

IMAGE_MISSING = "missing"
IMAGE_BUILDING = "building"
IMAGE_BUILT = "built"
IMAGE_STATES = (IMAGE_MISSING, IMAGE_BUILDING, IMAGE_BUILT)

STATE_ACCEPTED = "accepted"
STATE_REFUSED = "refused"
STATE_BUILDING_IMAGE = "building_image"
STATE_RUNNING = "running"
STATE_CANCELLING = "cancelling"
STATE_ENDED = "ended"
STATE_CANCELLED = "cancelled"
STATE_FAILED = "failed"
RUN_STATES = (STATE_ACCEPTED, STATE_REFUSED, STATE_BUILDING_IMAGE, STATE_RUNNING, STATE_CANCELLING, STATE_ENDED, STATE_CANCELLED, STATE_FAILED)
# After one of these a run's state no longer changes.
FINAL_STATES = (STATE_REFUSED, STATE_ENDED, STATE_CANCELLED, STATE_FAILED)
# The states that carry a reason, and those that carry an exit code (a run cancelled before its container started has none).
_REASON_STATES = (STATE_REFUSED, STATE_FAILED)
_EXIT_CODE_STATES = (STATE_ENDED, STATE_CANCELLED)

# protocol, sdp_version, run_id: who wrote it and for which run. source, classifier (None: every configured classifier), file_filter (None: every file): what the stage gets as SOURCE, CLASSIFIER, FILE_FILTER. parsed, output, config: the source's parsed/ and output/ folders and the configuration folder mounted at /app/config, as paths relative to the shared folder (each machine joins them to the path at which it mounts the shared folder).
TASK_FIELDS = ("protocol", "sdp_version", "run_id", "source", "classifier", "file_filter", "parsed", "output", "config")
# token: 32 lower-case hex digits, new for every ping.
PING_FIELDS = ("protocol", "token")
# token: the ping's it answers. image: one of IMAGE_STATES, for image_tag (the image the worker runs classifiers from). run: the run id in hand, or None.
PONG_FIELDS = ("protocol", "token", "sdp_version", "image", "image_tag", "run")
# state: one of RUN_STATES. reason: why, for refused and failed only. exit_code: the container's, for ended and cancelled (None for a run cancelled before its container started). taken: when the worker took the task; started: when its container started (None before); ended: when the state became final (None before); time: when this state was written.
STATE_FIELDS = ("protocol", "run_id", "state", "reason", "exit_code", "taken", "started", "ended", "time")

# What a reader answers instead of a value. None of them holds the file's content.
NOT_FOUND = "the file does not exist"
NOT_USABLE = "the file is not a regular file, is a link or cannot be read"
TOO_LARGE = "the file is larger than such a file may be"
NOT_JSON = "the file is not a JSON object (it may be half-written or damaged)"

_FILE_MODE = 0o644
_FOLDER_MODE = 0o755


# ── names, times and paths ──────────────────────────────────────────────────


def now():
    """The current UTC time as the files hold it: `YYYY-MM-DDTHH:MM:SSZ`."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def is_worker_name(name):
    return isinstance(name, str) and re.fullmatch(WORKER_NAME_PATTERN, name) is not None


def is_run_id(run_id):
    return isinstance(run_id, str) and re.fullmatch(RUN_ID_PATTERN, run_id) is not None


def _require_run_id(run_id):
    if not is_run_id(run_id):
        raise ValueError("not a run id")


def worker_folder(shared_root, name):
    """`<shared root>/.sdp-workers/<name>`. Raises ValueError for a name of the wrong shape."""
    if not is_worker_name(name):
        raise ValueError("a worker name is 1 to 32 characters from a-z, 0-9, '_' and '-', starting with a letter or digit")
    return os.path.join(os.fspath(shared_root), WORKERS_FOLDER, name)


def task_path(folder, run_id):
    _require_run_id(run_id)
    return os.path.join(folder, TASKS_FOLDER, run_id + TASK_SUFFIX)


def cancel_path(folder, run_id):
    _require_run_id(run_id)
    return os.path.join(folder, CANCEL_FOLDER, run_id)


def run_folder(folder, run_id):
    _require_run_id(run_id)
    return os.path.join(folder, RUNS_FOLDER, run_id)


def state_path(folder, run_id):
    return os.path.join(run_folder(folder, run_id), STATE_NAME)


def log_path(folder, run_id):
    return os.path.join(run_folder(folder, run_id), LOG_NAME)


def ping_path(folder):
    return os.path.join(folder, PING_NAME)


def pong_path(folder):
    return os.path.join(folder, PONG_NAME)


def config_folder(folder, run_id):
    """`runs/<run id>/config`: the run's configuration snapshot, which the main deployment writes before the task."""
    return os.path.join(run_folder(folder, run_id), CONFIG_FOLDER)


# ── field checks ────────────────────────────────────────────────────────────


def has_line_break_or_control(value):
    """True when value holds a control character or a line or paragraph separator (Unicode Cc, Zl, Zp); the same test as `control.names`, which this module cannot import (it needs PyYAML)."""
    return any(unicodedata.category(ch) in ("Cc", "Zl", "Zp") for ch in value)


def _is_text(value, max_chars, *, optional=False):
    if value is None:
        return optional
    return isinstance(value, str) and 0 < len(value) <= max_chars and not has_line_break_or_control(value)


def _is_time(value, *, optional=False):
    if value is None:
        return optional
    return isinstance(value, str) and re.fullmatch(_TIME_PATTERN, value) is not None


def _is_version(value):
    return isinstance(value, str) and re.fullmatch(_VERSION_PATTERN, value) is not None


def _is_relative_path(value):
    """A normalized relative path: plain names joined by '/', none of them empty, '.' or '..'."""
    return _is_text(value, PATH_MAX_CHARS) and all(part not in ("", ".", "..") for part in value.split("/"))


def _is_int(value):
    # bool is an int in Python; a file saying `true` is not an exit code.
    return isinstance(value, int) and not isinstance(value, bool)


def _shape_refusal(value, fields, what):
    if not isinstance(value, dict):
        return f"the {what} is not a JSON object"
    if set(value) != set(fields):
        return f"the {what} does not have exactly the fields {', '.join(fields)}"
    if value["protocol"] != PROTOCOL_VERSION or not _is_int(value["protocol"]):
        return f"the {what} is of another protocol version than {PROTOCOL_VERSION}: run the same SDP version on both machines"
    return None


def task_refusal(task, run_id):
    """None when task is a well-formed task of run_id, else why not. Only the shape is checked here: the worker also compares the version, joins the paths to its shared folder and resolves them."""
    why = _shape_refusal(task, TASK_FIELDS, "task")
    if why:
        return why
    if task["run_id"] != run_id:
        return "the task's run id differs from its file name"
    if not _is_version(task["sdp_version"]):
        return "the task's sdp_version is not a version"
    if not _is_text(task["source"], 255):
        return "the task's source is not a name"
    if not _is_text(task["classifier"], 64, optional=True):
        return "the task's classifier is neither a name nor null"
    if not _is_text(task["file_filter"], 128, optional=True):
        return "the task's file_filter is neither a pattern nor null"
    for key in ("parsed", "output", "config"):
        if not _is_relative_path(task[key]):
            return f"the task's {key} is not a path relative to the shared folder (no leading '/', no empty, '.' or '..' part)"
    return None


def _is_token(value):
    return isinstance(value, str) and re.fullmatch(_TOKEN_PATTERN, value) is not None


def ping_refusal(ping):
    why = _shape_refusal(ping, PING_FIELDS, "ping")
    if why:
        return why
    if not _is_token(ping["token"]):
        return "the ping's token is not 32 hex digits"
    return None


def pong_refusal(pong):
    why = _shape_refusal(pong, PONG_FIELDS, "pong")
    if why:
        return why
    if not _is_token(pong["token"]):
        return "the pong's token is not 32 hex digits"
    if not _is_version(pong["sdp_version"]):
        return "the pong's sdp_version is not a version"
    if pong["image"] not in IMAGE_STATES or not _is_text(pong["image_tag"], IMAGE_TAG_MAX_CHARS):
        return "the pong's image state or tag is not valid"
    if pong["run"] is not None and not is_run_id(pong["run"]):
        return "the pong's run is neither a run id nor null"
    return None


def state_refusal(state, run_id):
    why = _shape_refusal(state, STATE_FIELDS, "state")
    if why:
        return why
    if state["run_id"] != run_id:
        return "the state's run id differs from its folder"
    name = state["state"]
    if name not in RUN_STATES:
        return "the state's state is not one of " + ", ".join(RUN_STATES)
    if not _is_text(state["reason"], REASON_MAX_CHARS, optional=name not in _REASON_STATES) or (name not in _REASON_STATES and state["reason"] is not None):
        return "the state's reason must be given for refused and failed, and only for them"
    if name == STATE_ENDED and not _is_int(state["exit_code"]):
        return "an ended state needs an exit code"
    if state["exit_code"] is not None and (name not in _EXIT_CODE_STATES or not _is_int(state["exit_code"])):
        return "only ended and cancelled states carry an exit code"
    if not _is_time(state["taken"]) or not _is_time(state["time"]):
        return "the state's taken or time is not a time"
    if not _is_time(state["started"], optional=True):
        return "the state's started is neither a time nor null"
    if not _is_time(state["ended"], optional=name not in FINAL_STATES) or (name not in FINAL_STATES and state["ended"] is not None):
        return "the state's ended must be a time for a final state and null otherwise"
    return None


# ── constructors (the writers check what they write with the same rules) ────


def make_task(*, sdp_version, run_id, source, classifier, file_filter, parsed, output, config):
    return {"protocol": PROTOCOL_VERSION, "sdp_version": sdp_version, "run_id": run_id, "source": source, "classifier": classifier, "file_filter": file_filter, "parsed": parsed, "output": output, "config": config}


def make_ping():
    """A ping with a new random token."""
    return {"protocol": PROTOCOL_VERSION, "token": secrets.token_hex(16)}


def make_pong(*, token, sdp_version, image, image_tag, run):
    return {"protocol": PROTOCOL_VERSION, "token": token, "sdp_version": sdp_version, "image": image, "image_tag": image_tag, "run": run}


def make_state(*, run_id, state, taken, reason=None, exit_code=None, started=None, ended=None):
    """A run state written now. A reason longer than a state may hold is cut, so a long Docker message cannot make the write fail."""
    if isinstance(reason, str) and len(reason) > REASON_MAX_CHARS:
        reason = reason[: REASON_MAX_CHARS - 3] + "..."
    if state in FINAL_STATES and ended is None:
        ended = now()
    return {"protocol": PROTOCOL_VERSION, "run_id": run_id, "state": state, "reason": reason, "exit_code": exit_code, "taken": taken, "started": started, "ended": ended, "time": now()}


# ── reading ─────────────────────────────────────────────────────────────────


def _read_bounded(path, max_bytes):
    """(bytes, None) of a regular file of at most max_bytes, or (None, why). Never follows a link in the last step, never blocks on a planted pipe."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None, NOT_FOUND
    except OSError:
        return None, NOT_USABLE
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            return None, NOT_USABLE
        if info.st_size > max_bytes:
            return None, TOO_LARGE
        chunks, total = [], 0
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                return b"".join(chunks), None
            total += len(chunk)
            if total > max_bytes:
                return None, TOO_LARGE
            chunks.append(chunk)
    except OSError:
        return None, NOT_USABLE
    finally:
        os.close(fd)


def _no_duplicate_keys(pairs):
    keys = [key for key, _ in pairs]
    if len(set(keys)) != len(keys):
        raise ValueError("duplicate key")
    return dict(pairs)


def _refuse_constant(_name):
    raise ValueError("NaN and Infinity are not JSON")


def _list_folder(path):
    """List the folder of a file the other machine replaces, before opening it: an SMB (CIFS) client keeps serving the old file under a name renamed over until its folder is listed. A failed listing is ignored so the read reports its own problem."""
    try:
        os.listdir(path)
    except OSError:
        pass


def _read_json(path, max_bytes):
    _list_folder(os.path.dirname(path))
    raw, why = _read_bounded(path, max_bytes)
    if raw is None:
        return None, why
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_no_duplicate_keys, parse_constant=_refuse_constant)
    except (ValueError, RecursionError):
        return None, NOT_JSON
    if not isinstance(value, dict):
        return None, NOT_JSON
    return value, None


def read_task(folder, run_id):
    """(task, None) or (None, why) for `tasks/<run id>.json`."""
    task, why = _read_json(task_path(folder, run_id), TASK_MAX_BYTES)
    if task is None:
        return None, why
    why = task_refusal(task, run_id)
    return (None, why) if why else (task, None)


def read_ping(folder):
    ping, why = _read_json(ping_path(folder), PING_MAX_BYTES)
    if ping is None:
        return None, why
    why = ping_refusal(ping)
    return (None, why) if why else (ping, None)


def read_pong(folder):
    pong, why = _read_json(pong_path(folder), PONG_MAX_BYTES)
    if pong is None:
        return None, why
    why = pong_refusal(pong)
    return (None, why) if why else (pong, None)


def read_state(folder, run_id):
    state, why = _read_json(state_path(folder, run_id), STATE_MAX_BYTES)
    if state is None:
        return None, why
    why = state_refusal(state, run_id)
    return (None, why) if why else (state, None)


def read_log(folder, run_id, offset, max_bytes):
    """(bytes, None) of at most max_bytes of a run's log from offset on (empty at its end), or (None, why). The next offset is offset + len(bytes)."""
    if not (_is_int(offset) and offset >= 0 and _is_int(max_bytes) and max_bytes > 0):
        raise ValueError("offset and max_bytes must be a non-negative and a positive integer")
    _list_folder(run_folder(folder, run_id))
    try:
        fd = os.open(log_path(folder, run_id), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None, NOT_FOUND
    except OSError:
        return None, NOT_USABLE
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return None, NOT_USABLE
        return os.pread(fd, max_bytes, offset), None
    except OSError:
        return None, NOT_USABLE
    finally:
        os.close(fd)


def pending_task_ids(folder):
    """The run ids of `tasks/<run id>.json` that have no `runs/<run id>/state.json` yet, oldest first (run ids sort by time). Entries of any other name are ignored; a missing tasks folder has none."""
    try:
        names = os.listdir(os.path.join(folder, TASKS_FOLDER))
    except FileNotFoundError:
        return []
    ids = sorted(name[: -len(TASK_SUFFIX)] for name in names if name.endswith(TASK_SUFFIX) and is_run_id(name[: -len(TASK_SUFFIX)]))
    return [run_id for run_id in ids if not os.path.lexists(state_path(folder, run_id))]


def run_ids_with_state(folder):
    """The run ids that have a folder under `runs/`, oldest first."""
    try:
        names = os.listdir(os.path.join(folder, RUNS_FOLDER))
    except FileNotFoundError:
        return []
    return sorted(name for name in names if is_run_id(name))


def cancel_requested(folder, run_id):
    path = cancel_path(folder, run_id)
    # The main machine makes this file: list its folder first, or an SMB client may keep answering "not there" from its cache.
    _list_folder(os.path.dirname(path))
    return os.path.lexists(path)


# ── writing ─────────────────────────────────────────────────────────────────


@contextlib.contextmanager
def _open_folder(path, *, create):
    """A descriptor of the folder `path`, its last step opened without following a link; with `create` it is made first (its parents too)."""
    if create:
        os.makedirs(path, _FOLDER_MODE, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        yield fd
    finally:
        os.close(fd)


def _write_all(fd, payload):
    view = memoryview(payload)
    while view:
        view = view[os.write(fd, view):]


def _replace(path, payload, *, create_folder=True):
    """Put payload at path in one step: a temporary file in the same folder, renamed over the old file."""
    folder, name = os.path.split(path)
    with _open_folder(folder, create=create_folder) as dir_fd:
        temporary = f".{name}.{secrets.token_hex(4)}.tmp"
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, _FILE_MODE, dir_fd=dir_fd)
        try:
            try:
                _write_all(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(temporary, name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(temporary, dir_fd=dir_fd)
            raise


def _payload(value, max_bytes):
    payload = json.dumps(value, indent=1, allow_nan=False).encode("utf-8") + b"\n"
    if len(payload) > max_bytes:
        raise ValueError("the file would be larger than such a file may be")
    return payload


def write_task(folder, task):
    """Main side. Raises ValueError, before anything is written, for a task its reader would refuse."""
    run_id = task.get("run_id") if isinstance(task, dict) else None
    _require_run_id(run_id)
    why = task_refusal(task, run_id)
    if why:
        raise ValueError(why)
    _replace(task_path(folder, run_id), _payload(task, TASK_MAX_BYTES))


def write_cancel(folder, run_id):
    """Main side: ask the worker to stop a run."""
    _replace(cancel_path(folder, run_id), b"")


def make_worker_folders(folder):
    """Main side, when a worker is added: the worker's folder with `tasks/`, `cancel/` and `runs/`. Raises FileExistsError when the worker's folder exists already (another deployment may use it), OSError for anything else."""
    os.makedirs(os.path.dirname(folder), _FOLDER_MODE, exist_ok=True)
    os.mkdir(folder, _FOLDER_MODE)
    for sub in (TASKS_FOLDER, CANCEL_FOLDER, RUNS_FOLDER):
        os.mkdir(os.path.join(folder, sub), _FOLDER_MODE)


def write_config_file(folder, run_id, relative, payload):
    """Main side: put one file of the run's configuration snapshot at `runs/<run id>/config/<relative>` (made with its folders when missing). `relative` is a path of plain names such as `ml/pipeline.yaml`; ValueError for anything else."""
    parts = relative.split("/") if isinstance(relative, str) else []
    if not parts or any(part in ("", ".", "..") or has_line_break_or_control(part) for part in parts):
        raise ValueError("a snapshot file's path must be plain names joined by '/'")
    _replace(os.path.join(config_folder(folder, run_id), *parts), payload)


def write_ping(folder, ping):
    """Main side. The worker's folder must exist."""
    why = ping_refusal(ping)
    if why:
        raise ValueError(why)
    _replace(ping_path(folder), _payload(ping, PING_MAX_BYTES), create_folder=False)


def write_pong(folder, pong):
    """Worker side. The worker's folder must exist (the main deployment makes it when the worker is added)."""
    why = pong_refusal(pong)
    if why:
        raise ValueError(why)
    _replace(pong_path(folder), _payload(pong, PONG_MAX_BYTES), create_folder=False)


def write_state(folder, state):
    """Worker side; makes the run's folder when it is missing."""
    run_id = state.get("run_id") if isinstance(state, dict) else None
    _require_run_id(run_id)
    why = state_refusal(state, run_id)
    if why:
        raise ValueError(why)
    _replace(state_path(folder, run_id), _payload(state, STATE_MAX_BYTES))


def open_log(folder, run_id):
    """Worker side: a descriptor that appends to the run's log (made when missing; the run's folder too), for the worker's own lines and as the output of a Docker process. Raises OSError for anything but a regular file."""
    path = log_path(folder, run_id)
    os.makedirs(os.path.dirname(path), _FOLDER_MODE, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, _FILE_MODE)
    try:
        regular = stat.S_ISREG(os.fstat(fd).st_mode)
    except BaseException:
        os.close(fd)
        raise
    if not regular:
        os.close(fd)
        raise OSError("the run's log is not a regular file")
    return fd


def append_log(fd, text):
    """Append one line of text to a log opened with open_log."""
    _write_all(fd, (text.rstrip("\n") + "\n").encode("utf-8", "replace"))
