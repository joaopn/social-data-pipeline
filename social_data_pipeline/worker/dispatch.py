"""The main deployment's side of a GPU worker: the record of the workers added here, the command that starts one on its machine, the ping that asks whether it answers, the checks before a run is sent, the configuration snapshot a run takes with it, and the follower that turns the worker's state and log into this side's output and exit code.

The workers are recorded in `<root>/.sdp/workers.json` (`{"workers": {<name>: {"shared_folder": <absolute path>, "gpu_shared_folder": <absolute path>, "gpus": [<GPU id>, ...], "added": <time>}}}`; a record written before `gpu_shared_folder` existed has none, and its GPU machine's path is the shared folder; one written before `gpus` existed has none, and no run is sent to it), written with the broker's file rules (`control.files`: folder 0700, file 0600, replaced in one step). The shared folder is kept as it was given, not resolved: it is the path at which this machine mounts it; `gpu_shared_folder` is the path at which the GPU machine mounts it, which goes into the line that starts the worker there. The worker's machine may mount it at another path, so every path a task carries is relative to the shared folder (a folder of a source is resolved with `os.path.realpath`, checked to be inside the resolved shared folder and written relative to it); the worker joins it to its own path of the shared folder.

A run sent to a worker takes a snapshot of exactly the configuration the `ml` stage reads (`core.config.load_profile_config("ml", ...)` and `load_platform_config`): `config/ml/pipeline.yaml`, `config/ml/gpu_classifiers.yaml`, `config/ml/user.yaml` when it exists (the stage's fallback when a source has no `ml.yaml`), and the source's `platform.yaml` and `ml.yaml`. Nothing else of `config/` is copied (no database settings, no other source) and nothing of `.env`: the worker's Hugging Face token is its own setting. The one change: the snapshot's copy of the source's `ml.yaml` has `gpu_classifiers.gpu_ids` set to the worker's GPUs (a setting of the worker, given when it was added), whatever the source's own says; the source's file is not changed.

Standard library and this package, plus PyYAML where the snapshot's `ml.yaml` is written (imported there).
"""

import json
import os
import shlex
import time

import social_data_pipeline
from social_data_pipeline.control import files
from social_data_pipeline.worker import protocol

SDP_VERSION = social_data_pipeline.__version__

REGISTRY_FOLDER = ".sdp"
REGISTRY_NAME = "workers.json"
REGISTRY_MAX_BYTES = 262144

# The most GPUs a worker is given.
GPUS_MAX = 16

# How long `worker remove` waits for a worker's answer before it removes it: one look of a running worker at its folder (`protocol.PING_LOOK_SECONDS`) plus a margin, so that removing a worker that is not running does not wait the full `protocol.PING_WAIT_SECONDS`.
REMOVE_PING_WAIT_SECONDS = 5

WORKER_IMAGE = "sdp-worker"
CONTAINER_PREFIX = "sdp-worker-"
# The files of the snapshot, relative to `config/`: (path, whether it must exist). `{source}` is the source's name.
SNAPSHOT_FILES = (
    ("ml/pipeline.yaml", True),
    ("ml/gpu_classifiers.yaml", True),
    ("ml/user.yaml", False),
    ("sources/{source}/platform.yaml", True),
    ("sources/{source}/ml.yaml", True),
)
SNAPSHOT_FILE_MAX_BYTES = 4 * 1024 * 1024

# The follower's exit codes besides the run's own: the worker refused or failed it; the run was cancelled (as a shell reports Ctrl-C).
EXIT_FAILED = 1
EXIT_CANCELLED = 130
LOG_PIECE_BYTES = 65536
# The most of the worker's log the follower copies in one look, so a long log does not hold back the look at the state.
LOG_BYTES_PER_LOOK = 16 * LOG_PIECE_BYTES

# Characters a shared folder may not hold: a `-v` value is split at ':' and a `--mount` value at ',' (the worker mounts folders below it that way), and a quote or a line break has no place in a path that is printed into a shell line.
_PATH_REFUSED_CHARACTERS = ':,"\''


class DispatchError(Exception):
    """Something was refused or could not be done; `message` says what and how to recover."""

    def __init__(self, message):
        super().__init__(message)
        self.message = message


class WorkerNotAdded(DispatchError):
    """No worker of that name was added here."""


# ── the record of the workers ───────────────────────────────────────────────


def _is_absolute_path(value):
    return isinstance(value, str) and value.startswith("/") and not protocol.has_line_break_or_control(value)


def is_gpu_ids(value):
    """Whether `value` can be a worker's GPUs: a list of 1 to `GPUS_MAX` distinct integers from 0 to 255 (the numbers nvidia-smi gives the GPUs on the GPU machine)."""
    return isinstance(value, list) and 1 <= len(value) <= GPUS_MAX and all(type(item) is int and 0 <= item <= 255 for item in value) and len(set(value)) == len(value)


def _is_record(value):
    keys = {"shared_folder", "added"}
    return isinstance(value, dict) and set(value) in (keys, keys | {"gpu_shared_folder"}, keys | {"gpu_shared_folder", "gpus"}) and _is_absolute_path(value["shared_folder"]) and _is_absolute_path(value.get("gpu_shared_folder", "/")) and isinstance(value["added"], str) and ("gpus" not in value or is_gpu_ids(value["gpus"]))


def gpu_shared_folder(record):
    """The path at which the GPU machine mounts the shared folder, from a worker's record: the shared folder itself for a record written before that path was kept."""
    return record.get("gpu_shared_folder", record["shared_folder"])


def read_workers(root):
    """The workers added here: {name: {"shared_folder", "added", "gpu_shared_folder", "gpus"}}, empty when none was ever added; a record written before `gpu_shared_folder` existed has neither of the last two, one written before `gpus` existed has no `gpus`. Raises DispatchError for a file that cannot be read or is not such a record."""
    path = os.path.join(os.fspath(root), REGISTRY_FOLDER, REGISTRY_NAME)
    unusable = f"the list of workers {path} cannot be used: correct it, or remove it and add the workers again (sdp worker add)"
    try:
        with files.folder(os.path.join(os.fspath(root), REGISTRY_FOLDER)) as fd:
            raw = None if fd is None else files.read_file(fd, REGISTRY_NAME, REGISTRY_MAX_BYTES)
    except files.BrokerFileError:
        raise DispatchError(unusable) from None
    if raw is None:
        return {}
    try:
        value = json.loads(raw.decode("utf-8"))
    except ValueError:
        raise DispatchError(unusable) from None
    workers = value.get("workers") if isinstance(value, dict) and set(value) == {"workers"} else None
    if not isinstance(workers, dict) or not all(protocol.is_worker_name(name) and _is_record(record) for name, record in workers.items()):
        raise DispatchError(unusable)
    return workers


def write_workers(root, workers):
    """Replace the record of the workers in one step. Raises DispatchError when the state folder or the file cannot be used."""
    payload = (json.dumps({"workers": dict(sorted(workers.items()))}, indent=2) + "\n").encode("utf-8")
    try:
        with files.folder(os.path.join(os.fspath(root), REGISTRY_FOLDER), create=True) as fd:
            files.replace_file(fd, REGISTRY_NAME, payload)
    except files.BrokerFileError as error:
        raise DispatchError(f"the list of workers could not be written ({error.message})") from None


def worker_record(root, name):
    """(record, the worker's folder in the shared folder) of a worker added here. Raises DispatchError for a name of the wrong shape or one not added here."""
    if not protocol.is_worker_name(name):
        raise DispatchError("a worker name is 1 to 32 characters from a-z, 0-9, '_' and '-', starting with a letter or digit")
    record = read_workers(root).get(name)
    if record is None:
        raise WorkerNotAdded(f"no worker named {name} was added here: add it with `sdp worker add {name} --shared-folder <path> --gpus <ids>` (`sdp worker list` shows the workers)")
    return record, protocol.worker_folder(record["shared_folder"], name)


def _path_refusal(path, what, where):
    if not isinstance(path, str) or not path.startswith("/"):
        return f"{what} must be given as an absolute path, the path at which {where} mounts it"
    if protocol.has_line_break_or_control(path) or any(ch in path for ch in _PATH_REFUSED_CHARACTERS):
        return f"{what}'s path must hold no ':', ',', quote or control character (Docker's mount options cannot take them)"
    return None


def gpu_shared_folder_refusal(path):
    """None when `path` can be the GPU machine's path of the shared folder: absolute and holding none of the characters a mount line cannot take (it is not looked at here: it is a path on the other machine); else why not."""
    return _path_refusal(path, "the GPU machine's shared folder", "the GPU machine")


def shared_folder_refusal(path):
    """None when `path` can be a worker's shared folder here: absolute, holding none of the characters a mount line cannot take, an existing folder this user can write; else why not."""
    why = _path_refusal(path, "the shared folder", "this machine")
    if why:
        return why
    if not os.path.isdir(path):
        return f"the shared folder {path} does not exist here (or is not a folder): mount it first"
    if not os.access(path, os.W_OK | os.X_OK):
        return f"the shared folder {path} is not writable by this user"
    return None


# ── the line that starts a worker ───────────────────────────────────────────


def start_line(name, gpu_shared_folder):
    """The command to run on the GPU machine, in a clone of SDP at this version, that starts the worker `name`: `python sdp.py worker start <name> --shared-folder <gpu_shared_folder>`, the path shell-quoted when it needs it."""
    return f"python sdp.py worker start {name} --shared-folder {shlex.quote(gpu_shared_folder)}"


# ── ping ────────────────────────────────────────────────────────────────────


def ping_workers(folders, *, wait_seconds=protocol.PING_WAIT_SECONDS, clock=time.monotonic, sleep=time.sleep, look_seconds=0.2):
    """Ask the workers whose folders are `folders` whether they answer: write a new `ping.json` into each, then wait up to `wait_seconds` (all of them at once) for each worker's `pong.json` to change. Returns {folder: answer}; an answer is `{"responding": True, "pong": <the pong's fields>}` or `{"responding": False, "why": <why not, a sentence>}`.

    A worker answers when its pong carries the token of the ping, or any token other than the pong's before the ping was written: only the worker writes the pong, so a change proves it wrote one after this call began (two processes here pinging at once replace each other's ping, and the worker answers the newest). No time of the other machine is compared with this one's.
    """
    answers, waiting = {}, {}
    for folder in folders:
        if not os.path.isdir(folder):
            answers[folder] = {"responding": False, "why": "the worker's folder is missing here: is the shared folder mounted?"}
            continue
        before, _ = protocol.read_pong(folder)
        ping = protocol.make_ping()
        try:
            protocol.write_ping(folder, ping)
        except OSError as error:
            answers[folder] = {"responding": False, "why": f"the ping could not be written into the worker's folder ({error.strerror or type(error).__name__})"}
            continue
        waiting[folder] = before["token"] if before else None
    deadline = clock() + wait_seconds
    while waiting:
        for folder, before in list(waiting.items()):
            pong, _ = protocol.read_pong(folder)
            # The ping's own token differs from `before` too.
            if pong is not None and pong["token"] != before:
                answers[folder] = {"responding": True, "pong": pong}
                del waiting[folder]
        if not waiting or clock() >= deadline:
            break
        sleep(look_seconds)
    for folder in waiting:
        answers[folder] = {"responding": False, "why": f"no answer within {wait_seconds} s: is the worker started on the GPU machine?"}
    return answers


def ping_refusal(name, answer, gpu_shared_folder):
    """None when a run may be sent to the worker `name` after this answer of `ping_workers`, else why not, with what to do (`gpu_shared_folder`: the GPU machine's path of the shared folder, for the start line)."""
    if not answer["responding"]:
        return f"the worker {name} does not answer ({answer['why']}). On the GPU machine, `{start_line(name, gpu_shared_folder)}` starts it"
    version = answer["pong"]["sdp_version"]
    if version != SDP_VERSION:
        return f"the worker {name} runs SDP {version} and this deployment SDP {SDP_VERSION}: run the same version on both machines"
    return None


# ── paths and the snapshot ──────────────────────────────────────────────────


def path_in_shared_folder(path, shared_folder):
    """`path` (absolute) resolved with `os.path.realpath`, as a path relative to the resolved `shared_folder` (the form a task carries), when it lies inside it (not the folder itself); None otherwise."""
    resolved = os.path.realpath(path)
    root = os.path.realpath(shared_folder)
    if resolved == root or os.path.commonpath([root, resolved]) != root:
        return None
    return os.path.relpath(resolved, root)


def snapshot_sources(config_dir, source):
    """[(relative path, file path)] of the snapshot's files that exist under `config_dir`. Raises DispatchError for a required one that is missing."""
    found = []
    for relative, required in SNAPSHOT_FILES:
        relative = relative.format(source=source)
        path = os.path.join(os.fspath(config_dir), *relative.split("/"))
        if os.path.isfile(path):
            found.append((relative, path))
        elif required:
            raise DispatchError(f"config/{relative} is missing, and the ml stage needs it")
    return found


def _with_gpu_ids(payload, relative, gpus):
    """The source's `ml.yaml` (`payload`, bytes) with `gpu_classifiers.gpu_ids` set to `gpus`, the key the ml stage reads (`load_profile_config` merges the file's `gpu_classifiers` over `ml/gpu_classifiers.yaml`). Raises DispatchError for a file that is not such a mapping."""
    import yaml

    unusable = f"config/{relative} cannot be read as the ml configuration: correct it (sdp source configure)"
    try:
        data = yaml.safe_load(payload)
    except yaml.YAMLError:
        raise DispatchError(unusable) from None
    data = {} if data is None else data
    if not isinstance(data, dict) or not isinstance(data.setdefault("gpu_classifiers", {}), dict):
        raise DispatchError(unusable)
    data["gpu_classifiers"]["gpu_ids"] = list(gpus)
    return yaml.safe_dump(data, sort_keys=False).encode("utf-8")


def write_snapshot(config_dir, source, folder, run_id, gpus):
    """Copy the snapshot's files into `runs/<run id>/config/` of the worker's folder, the source's `ml.yaml` with `gpu_classifiers.gpu_ids` set to the worker's GPUs `gpus`; the snapshot's folder. Raises DispatchError for a file that cannot be read or written."""
    ml_file = f"sources/{source}/ml.yaml"
    for relative, path in snapshot_sources(config_dir, source):
        try:
            with open(path, "rb") as handle:
                payload = handle.read(SNAPSHOT_FILE_MAX_BYTES + 1)
        except OSError as error:
            raise DispatchError(f"config/{relative} cannot be read ({error.strerror or type(error).__name__})") from None
        if len(payload) > SNAPSHOT_FILE_MAX_BYTES:
            raise DispatchError(f"config/{relative} is larger than {SNAPSHOT_FILE_MAX_BYTES} bytes")
        if relative == ml_file:
            payload = _with_gpu_ids(payload, relative, gpus)
        try:
            protocol.write_config_file(folder, run_id, relative, payload)
        except OSError as error:
            raise DispatchError(f"the configuration snapshot could not be written into the shared folder ({error.strerror or type(error).__name__})") from None
    return protocol.config_folder(folder, run_id)


# ── following a run ─────────────────────────────────────────────────────────

_STATE_TEXT = {
    protocol.STATE_ACCEPTED: "the worker took the run",
    protocol.STATE_BUILDING_IMAGE: "the worker builds its GPU image (the first run on that machine; this takes a while)",
    protocol.STATE_RUNNING: "the classifier container runs on the worker",
    protocol.STATE_CANCELLING: "the worker stops the run",
}


def _copy_log(folder, run_id, offset, write):
    """Copy what the worker's log holds from `offset` on, up to LOG_BYTES_PER_LOOK and up to its first NUL byte; the next offset."""
    copied = 0
    while copied < LOG_BYTES_PER_LOOK:
        data, _ = protocol.read_log(folder, run_id, offset, LOG_PIECE_BYTES)
        # A share over SMB shows a file's new size a few seconds before its bytes, which read as NUL bytes until then: stop at the first one, so the next look reads those bytes again.
        nul = data.find(b"\x00") if data else -1
        if nul >= 0:
            data = data[:nul]
        if data:
            write(data)
            offset += len(data)
            copied += len(data)
        if not data or nul >= 0:
            break
    return offset


def _outcome(name, state, say):
    """The exit code of a run in a final state, after one line that says how it ended."""
    kind, code = state["state"], state["exit_code"]
    if kind == protocol.STATE_ENDED:
        say(f"the run ended on the worker {name} with exit code {code}")
        return code if 0 <= code <= 255 else EXIT_FAILED
    if kind == protocol.STATE_CANCELLED:
        say(f"the run was cancelled on the worker {name}" + ("" if code is None else f" (its container ended with exit code {code})"))
        return EXIT_CANCELLED
    if kind == protocol.STATE_REFUSED:
        say(f"the worker {name} refused the run: {state['reason']}")
    else:
        say(f"the run failed on the worker {name}: {state['reason']}")
    return EXIT_FAILED


def follow(folder, run_id, *, name, write, say, signals, clock=time.monotonic, sleep=time.sleep, poll_seconds=1.0, quiet_seconds=protocol.QUIET_SECONDS, cancel_wait_seconds=protocol.CANCEL_WAIT_SECONDS):
    """Follow a run sent to the worker `name` (its folder `folder`) until it ends, and return the exit code: the run's own when it ended (1 when it is no exit code), EXIT_CANCELLED when it was cancelled, and EXIT_FAILED when the worker refused it or it failed. When the run's log and state do not change for `quiet_seconds`, the worker is pinged; an unanswered ping is said once (until a later ping is answered) and the run is still followed: it ends only when the worker reports its end, or by a cancel.

    `write(bytes)` gets the worker's log as it grows, `say(text)` a line of this side's own; `signals()` answers how many times this process was told to stop. At the first, the cancel file is written and the follower waits for the worker to report the end, at most `cancel_wait_seconds`; at the second it stops following at once. The cancel file stays in either case, so the worker stops the run when it reads it. `clock` is this machine's monotonic clock in seconds, `sleep` waits between looks (both are handed to the ping too).
    """
    offset = 0
    shown = None
    last_state = None
    changed_at = clock()
    cancel_at = None
    signals_seen = 0
    silent = False
    while True:
        before = offset
        offset = _copy_log(folder, run_id, offset, write)
        state, _ = protocol.read_state(folder, run_id)
        if state is not None and state["state"] in protocol.FINAL_STATES:
            _copy_log(folder, run_id, offset, write)
            return _outcome(name, state, say)
        if state is not None and state["state"] != shown:
            shown = state["state"]
            say(_STATE_TEXT.get(shown, shown))
        if offset != before or state != last_state:
            last_state = state
            changed_at = clock()
        elif clock() - changed_at >= quiet_seconds:
            answer = ping_workers([folder], clock=clock, sleep=sleep)[folder]
            if not answer["responding"] and not silent:
                say(f"the worker {name} has not answered for {quiet_seconds} s ({answer['why']}); the run is still followed: it ends when the worker reports its end, and a cancel stops it")
            silent = not answer["responding"]
            changed_at = clock()
        count = signals()
        if count > signals_seen:
            signals_seen = count
            if cancel_at is None:
                protocol.write_cancel(folder, run_id)
                cancel_at = clock()
                say(f"cancel asked: the worker stops the run (waiting up to {cancel_wait_seconds} s for its report; interrupt again to stop waiting)")
            else:
                say("stopped following at a second interrupt: the cancel file stays in the shared folder and the worker stops the run when it reads it")
                return EXIT_CANCELLED
        if cancel_at is not None and clock() - cancel_at > cancel_wait_seconds:
            say(f"the worker {name} has not reported the run as cancelled within {cancel_wait_seconds} s: the cancel file stays in the shared folder and the worker stops the run when it reads it (sdp worker list shows whether it still has it)")
            return EXIT_CANCELLED
        sleep(poll_seconds)
