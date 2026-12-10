"""The main deployment's side of a GPU worker: the record of the workers added here, the `docker run` line that starts one on its machine, the checks before a run is sent, the configuration snapshot a run takes with it, and the follower that turns the worker's state and log into this side's output and exit code.

The workers are recorded in `<root>/.sdp/workers.json` (`{"workers": {<name>: {"shared_folder": <absolute path>, "added": <time>}}}`), written with the broker's file rules (`control.files`: folder 0700, file 0600, replaced in one step). The shared folder is kept as it was given, not resolved: it is the path at which this machine mounts it. The worker's machine may mount it at another path, so every path a task carries is relative to the shared folder (a folder of a source is resolved with `os.path.realpath`, checked to be inside the resolved shared folder and written relative to it); the worker joins it to its own path of the shared folder.

A run sent to a worker takes a snapshot of exactly the configuration the `ml` stage reads (`core.config.load_profile_config("ml", ...)` and `load_platform_config`): `config/ml/pipeline.yaml`, `config/ml/gpu_classifiers.yaml`, `config/ml/user.yaml` when it exists (the stage's fallback when a source has no `ml.yaml`), and the source's `platform.yaml` and `ml.yaml`. Nothing else of `config/` is copied (no database settings, no other source) and nothing of `.env`: the worker's Hugging Face token is its own setting.

Standard library and this package only.
"""

import json
import os
import shlex
import time
from datetime import datetime, timezone

import social_data_pipeline
from social_data_pipeline import images
from social_data_pipeline.control import files
from social_data_pipeline.worker import protocol

SDP_VERSION = social_data_pipeline.__version__

REGISTRY_FOLDER = ".sdp"
REGISTRY_NAME = "workers.json"
REGISTRY_MAX_BYTES = 262144

WORKER_IMAGE = "sdp-worker"
CONTAINER_PREFIX = "sdp-worker-"
# Suggested on the worker's machine; the operator's shell there expands it.
HF_CACHE_SUGGESTION = "$HOME/.cache/huggingface"
# The value of the printed `SHARED=` line, which the operator replaces with the worker machine's path of the shared folder.

# The files of the snapshot, relative to `config/`: (path, whether it must exist). `{source}` is the source's name.
SNAPSHOT_FILES = (
    ("ml/pipeline.yaml", True),
    ("ml/gpu_classifiers.yaml", True),
    ("ml/user.yaml", False),
    ("sources/{source}/platform.yaml", True),
    ("sources/{source}/ml.yaml", True),
)
SNAPSHOT_FILE_MAX_BYTES = 4 * 1024 * 1024

# The follower's exit codes besides the run's own: the worker refused or failed it, or contact was lost; the run was cancelled (as a shell reports Ctrl-C).
EXIT_FAILED = 1
EXIT_CANCELLED = 130
LOG_PIECE_BYTES = 65536
# The most of the worker's log the follower copies in one look, so a long log does not hold back the look at the state and the heartbeat.
LOG_BYTES_PER_LOOK = 16 * LOG_PIECE_BYTES

# Characters a shared folder may not hold: a `-v` value is split at ':' and a `--mount` value at ',' (the worker mounts folders below it that way), and a quote or a line break has no place in a path that is printed into a shell line.
_PATH_REFUSED_CHARACTERS = ':,"\''


class DispatchError(Exception):
    """Something was refused or could not be done; `message` says what and how to recover."""

    def __init__(self, message):
        super().__init__(message)
        self.message = message


# ── the record of the workers ───────────────────────────────────────────────


def _is_record(value):
    return isinstance(value, dict) and set(value) == {"shared_folder", "added"} and isinstance(value["shared_folder"], str) and value["shared_folder"].startswith("/") and not protocol.has_line_break_or_control(value["shared_folder"]) and isinstance(value["added"], str)


def read_workers(root):
    """The workers added here: {name: {"shared_folder", "added"}}, empty when none was ever added. Raises DispatchError for a file that cannot be read or is not such a record."""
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
        raise DispatchError(f"no worker named {name} was added here: add it with `sdp worker add {name} --shared-folder <path>` (`sdp worker list` shows the workers)")
    return record, protocol.worker_folder(record["shared_folder"], name)


def shared_folder_refusal(path):
    """None when `path` can be a worker's shared folder here: absolute, holding none of the characters a mount line cannot take, an existing folder this user can write; else why not."""
    if not isinstance(path, str) or not path.startswith("/"):
        return "the shared folder must be given as an absolute path, the path at which this machine mounts it"
    if protocol.has_line_break_or_control(path) or any(ch in path for ch in _PATH_REFUSED_CHARACTERS):
        return "the shared folder's path must hold no ':', ',', quote or control character (Docker's mount options cannot take them)"
    if not os.path.isdir(path):
        return f"the shared folder {path} does not exist here (or is not a folder): mount it first"
    if not os.access(path, os.W_OK | os.X_OK):
        return f"the shared folder {path} is not writable by this user"
    return None


# ── the line that starts a worker ───────────────────────────────────────────


def start_lines(name, shared_folder, image_tag):
    """The lines to run on the worker's machine, as a list of text lines: set `SHARED` to the path at which that machine mounts the shared folder (this deployment's path by default; the operator edits it when the machine mounts the share elsewhere), make the Hugging Face cache, (on a checkout that is not a release) build the worker image from a clone at the same version, then `docker run`, which binds `"$SHARED"` at the same path in the worker's container. `shared_folder` is the path at which this deployment mounts it, named in the comment. `image_tag` is `images.image_tag` of this deployment: a version, or `images.LOCAL_TAG` for a checkout that is not a release."""
    lines = [
        "# The path at which this GPU machine mounts the shared folder: this deployment's path, edit it if the GPU machine mounts the share elsewhere",
        f"SHARED={shlex.quote(shared_folder)}",
        f'mkdir -p "{HF_CACHE_SUGGESTION}"',
    ]
    if image_tag == images.LOCAL_TAG:
        image = f"{WORKER_IMAGE}:{images.LOCAL_TAG}"
        lines += [
            f"# This deployment is not a release checkout, so no worker image is published for it: in a clone of SDP {SDP_VERSION} on that machine, first",
            f"docker build -f Dockerfile.worker -t {image} .",
        ]
    else:
        image = images.published(WORKER_IMAGE, image_tag)
    lines += [
        f"docker run -d --name {CONTAINER_PREFIX}{name} --restart unless-stopped \\",
        '  --user "$(id -u):$(id -g)" --group-add "$(stat -c %g /var/run/docker.sock)" \\',
        "  -v /var/run/docker.sock:/var/run/docker.sock \\",
        '  -v "$SHARED":"$SHARED" \\',
        '  -e SDP_WORKER_SHARED_FOLDER="$SHARED" \\',
        f"  -e SDP_WORKER_NAME={name} \\",
        f'  -e SDP_WORKER_HF_CACHE="{HF_CACHE_SUGGESTION}" \\',
        "  -e SDP_WORKER_HF_TOKEN \\",
        f"  {image} \\",
        f'  "$SHARED"/{protocol.WORKERS_FOLDER}/{name}',
    ]
    return lines


# ── heartbeat ───────────────────────────────────────────────────────────────


def heartbeat_status(folder, now=None):
    """What the worker's heartbeat says: `heartbeat` (the file's fields, or None), `why` (why there is none: never checked in, damaged), `age` (whole seconds, or None) and `alive` (a heartbeat not older than HEARTBEAT_STALE_SECONDS)."""
    heartbeat, why = protocol.read_heartbeat(folder)
    if heartbeat is None:
        return {"heartbeat": None, "why": "never checked in" if why == protocol.NOT_FOUND else why, "age": None, "alive": False}
    now = datetime.now(timezone.utc).timestamp() if now is None else now
    age = max(0, int(now - protocol.parse_time(heartbeat["time"]).timestamp()))
    return {"heartbeat": heartbeat, "why": None, "age": age, "alive": age <= protocol.HEARTBEAT_STALE_SECONDS}


def heartbeat_refusal(name, status):
    """None when a run may be sent to the worker with this heartbeat status, else why not, with what to do."""
    if status["heartbeat"] is None:
        if status["why"] == "never checked in":
            return f"the worker {name} has never checked in: start it on its machine with the lines `sdp worker add` printed"
        return f"the worker {name}'s heartbeat cannot be read ({status['why']}): look at the worker on its machine (docker logs {CONTAINER_PREFIX}{name})"
    if not status["alive"]:
        return f"the worker {name} last checked in {status['age']} s ago (more than {protocol.HEARTBEAT_STALE_SECONDS} s): is its container running on its machine? (docker ps; docker logs {CONTAINER_PREFIX}{name})"
    version = status["heartbeat"]["sdp_version"]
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


def write_snapshot(config_dir, source, folder, run_id):
    """Copy the snapshot's files into `runs/<run id>/config/` of the worker's folder; the snapshot's folder. Raises DispatchError for a file that cannot be read or written."""
    for relative, path in snapshot_sources(config_dir, source):
        try:
            with open(path, "rb") as handle:
                payload = handle.read(SNAPSHOT_FILE_MAX_BYTES + 1)
        except OSError as error:
            raise DispatchError(f"config/{relative} cannot be read ({error.strerror or type(error).__name__})") from None
        if len(payload) > SNAPSHOT_FILE_MAX_BYTES:
            raise DispatchError(f"config/{relative} is larger than {SNAPSHOT_FILE_MAX_BYTES} bytes")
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
    """Copy what the worker's log holds from `offset` on, up to LOG_BYTES_PER_LOOK; the next offset."""
    copied = 0
    while copied < LOG_BYTES_PER_LOOK:
        data, _ = protocol.read_log(folder, run_id, offset, LOG_PIECE_BYTES)
        if not data:
            break
        write(data)
        offset += len(data)
        copied += len(data)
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


def follow(folder, run_id, *, name, write, say, signals, clock=time.time, sleep=time.sleep, poll_seconds=1.0, stale_seconds=protocol.HEARTBEAT_STALE_SECONDS, cancel_wait_seconds=protocol.CANCEL_WAIT_SECONDS):
    """Follow a run sent to the worker `name` (its folder `folder`) until it ends, and return the exit code: the run's own when it ended (1 when it is no exit code), EXIT_CANCELLED when it was cancelled, EXIT_FAILED when the worker refused it or it failed, and EXIT_FAILED when contact was lost (the heartbeat got older than `stale_seconds` before the run ended: the worker may still finish it).

    `write(bytes)` gets the worker's log as it grows, `say(text)` a line of this side's own; `signals()` answers how many times this process was told to stop. At the first, the cancel file is written and the follower waits for the worker to report the end, at most `cancel_wait_seconds`; at the second it stops following at once. The cancel file stays in either case, so the worker stops the run when it reads it. `clock` is the wall clock in seconds since the epoch (compared with the heartbeat's time), `sleep` waits between looks.
    """
    beat = clock()
    offset = 0
    shown = None
    busy_said = False
    cancel_at = None
    signals_seen = 0
    while True:
        offset = _copy_log(folder, run_id, offset, write)
        state, _ = protocol.read_state(folder, run_id)
        if state is not None and state["state"] in protocol.FINAL_STATES:
            _copy_log(folder, run_id, offset, write)
            return _outcome(name, state, say)
        if state is not None and state["state"] != shown:
            shown = state["state"]
            say(_STATE_TEXT.get(shown, shown))
        heartbeat, _ = protocol.read_heartbeat(folder)
        if heartbeat is not None:
            beat = protocol.parse_time(heartbeat["time"]).timestamp()
            if state is None and heartbeat["run"] not in (None, run_id) and not busy_said:
                busy_said = True
                say(f"the worker {name} is busy with the run {heartbeat['run']}; this run waits for it")
        if clock() - beat > stale_seconds:
            say(f"lost contact: the worker {name} has not checked in for more than {stale_seconds} s and the run has not ended. The worker may still finish it: its outputs count, and a new run skips the files already classified. Look at the worker on its machine (docker logs {CONTAINER_PREFIX}{name}).")
            return EXIT_FAILED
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
