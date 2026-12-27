"""The worker's loop: it answers pings, takes one task at a time from its folder in the shared folder, refuses what it must not run, builds the GPU image at the first task after it started (so updated classifier code reaches it; Docker's build cache makes this quick when nothing changed), runs the classifier container on this machine's Docker, streams its output into the run's log and stops it on a cancel file.

Settings come from the worker's environment:

| Variable | Meaning |
|---|---|
| `SDP_WORKER_SHARED_FOLDER` | The shared folder, as an absolute path on this machine, mounted in this container at the same path; the main deployment may mount it at another path (required) |
| `SDP_WORKER_NAME` | The worker's name; its folder is `<shared folder>/.sdp-workers/<name>` (required) |
| `SDP_WORKER_HF_CACHE` | The Hugging Face cache on this machine, a host path mounted at `/root/.cache/huggingface` (required; it must exist) |
| `SDP_WORKER_HF_TOKEN` | The Hugging Face token handed to the classifier container (optional) |
| `SDP_WORKER_POLL_SECONDS` | How often the tasks folder is looked at, 0.5 to 60 (optional, 2); `ping.json` is looked at at least every `protocol.PING_LOOK_SECONDS` whatever this is |
| `SDP_WORKER_TEST_IMAGE` | For checks only: an image to run instead of building `sdp-gpu:<version>` |
| `SDP_WORKER_TEST_NO_GPUS` | For checks only: `1` runs the container without `--gpus all` |

While idle the worker only reads its folder: it writes `pong.json` when it finds a ping it has not answered yet, and nothing else. The token is removed from the worker's own environment at start and reaches only the environment of the `docker run` call (never an argument list or a file). Every Docker call is an argument list, never a shell line. When the worker is stopped (SIGTERM, SIGINT) during a run, the container keeps running; the next start of the worker finds it by its label and follows it again rather than starting the run twice.
"""

import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import social_data_pipeline
from social_data_pipeline.control import names
from social_data_pipeline.control.types import FileFilter, Name
from social_data_pipeline.worker import container, protocol

SDP_VERSION = social_data_pipeline.__version__
# The folder holding docker/Dockerfile.gpu, docker/requirements-gpu.txt, social_data_pipeline/ and config/: /app in the worker image, the repository in a checkout.
BUILD_FOLDER = str(Path(social_data_pipeline.__file__).resolve().parent.parent)

SHARED_FOLDER_ENV = "SDP_WORKER_SHARED_FOLDER"
NAME_ENV = "SDP_WORKER_NAME"
HF_CACHE_ENV = "SDP_WORKER_HF_CACHE"
HF_TOKEN_ENV = "SDP_WORKER_HF_TOKEN"
POLL_ENV = "SDP_WORKER_POLL_SECONDS"
TEST_IMAGE_ENV = "SDP_WORKER_TEST_IMAGE"
TEST_NO_GPUS_ENV = "SDP_WORKER_TEST_NO_GPUS"

_POLL_DEFAULT = 2.0
_TICK = 1.0
_DOCKER_TIMEOUT = 60
_DOCKER_RUN_TIMEOUT = 120
_CONTAINER_ID = r"[0-9a-f]{64}"
_LOG_PREFIX = "[sdp-worker] "


class SettingsError(Exception):
    """A setting is missing or not valid; the message names it."""


class DockerUnavailable(Exception):
    """Docker could not be asked: the binary is missing, the daemon does not answer, or the call ran out of time."""


@dataclass(frozen=True)
class Settings:
    shared_root: str
    name: str
    folder: str
    hf_cache: str
    hf_token: str
    poll_seconds: float
    test_image: str | None
    gpus: bool


def settings_from_environment(folder_argument, environ):
    """The worker's settings, or SettingsError naming the one that is wrong."""
    root = environ.get(SHARED_FOLDER_ENV, "")
    if not root.startswith("/") or not os.path.isdir(root):
        raise SettingsError(f"{SHARED_FOLDER_ENV} must be the absolute path of the shared folder on this machine, mounted in this container at the same path")
    root = os.path.realpath(root)
    name = environ.get(NAME_ENV, "")
    try:
        folder = protocol.worker_folder(root, name)
    except ValueError as error:
        raise SettingsError(f"{NAME_ENV}: {error}") from None
    if os.path.realpath(folder_argument) != os.path.realpath(folder):
        raise SettingsError(f"the folder given ({folder_argument}) is not {folder}, the folder of the worker {name} in {SHARED_FOLDER_ENV}")
    if not os.path.isdir(folder):
        raise SettingsError(f"{folder} does not exist: add the worker on the main deployment first (sdp worker add {name})")
    hf_cache = environ.get(HF_CACHE_ENV, "")
    if not hf_cache.startswith("/"):
        raise SettingsError(f"{HF_CACHE_ENV} must be the absolute path of the Hugging Face cache on this machine")
    poll = environ.get(POLL_ENV, "")
    try:
        poll_seconds = float(poll) if poll else _POLL_DEFAULT
    except ValueError:
        poll_seconds = -1.0
    if not 0.5 <= poll_seconds <= 60:
        raise SettingsError(f"{POLL_ENV} must be a number of seconds from 0.5 to 60")
    test_image = environ.get(TEST_IMAGE_ENV) or None
    if test_image is not None and (protocol.has_line_break_or_control(test_image) or test_image.startswith("-")):
        raise SettingsError(f"{TEST_IMAGE_ENV} must be an image name")
    no_gpus = environ.get(TEST_NO_GPUS_ENV, "")
    if no_gpus not in ("", "0", "1"):
        raise SettingsError(f"{TEST_NO_GPUS_ENV} must be 1 or unset")
    return Settings(shared_root=root, name=name, folder=folder, hf_cache=hf_cache, hf_token=environ.get(HF_TOKEN_ENV, ""), poll_seconds=poll_seconds, test_image=test_image, gpus=no_gpus != "1")


def check_task(task, *, shared_root, sdp_version):
    """(folders, None) for a task this worker may run, folders being its parsed, output and config paths joined to `shared_root` and resolved with `os.path.realpath`; (None, why) otherwise. The task has passed the protocol's shape check (its paths are relative); one that leaves the shared folder (through '..' or a link) is refused here."""
    if task["sdp_version"] != sdp_version:
        return None, f"the task is for SDP {task['sdp_version']} and this worker runs SDP {sdp_version}: run the same version on both machines"
    if not names.is_source_name_component(task["source"]):
        return None, "the source name is not a single folder name"
    for key, kind in (("classifier", Name()), ("file_filter", FileFilter())):
        if task[key] is not None:
            try:
                kind.validate(task[key])
            except ValueError as error:
                return None, f"the {key.replace('_', ' ')} {error}"
    root = os.path.realpath(shared_root)
    folders = {}
    for key in ("parsed", "output", "config"):
        resolved = os.path.realpath(os.path.join(root, task[key]))
        if resolved == root or os.path.commonpath([root, resolved]) != root:
            return None, f"the task's {key} folder is not inside the shared folder {root}"
        if not os.path.isdir(resolved):
            return None, f"the task's {key} folder does not exist"
        folders[key] = resolved
    return folders, None


def _docker(args, *, timeout=_DOCKER_TIMEOUT, env=None):
    """Run one short Docker command; raises DockerUnavailable when it cannot be run or does not end in time."""
    try:
        return subprocess.run(args, capture_output=True, stdin=subprocess.DEVNULL, timeout=timeout, env=env)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise DockerUnavailable(f"`{' '.join(args[:2])}` could not be run or did not end in time ({type(error).__name__})") from None


def _last_line(data):
    lines = data.decode("utf-8", "replace").strip().splitlines()
    return lines[-1] if lines else ""


def labelled_containers(run_id):
    """The full ids of every container, in any state, labelled with the run id."""
    result = _docker(["docker", "ps", "--all", "--no-trunc", "--filter", f"label={container.run_label(run_id)}", "--format", "{{.ID}}"])
    ids = result.stdout.decode("utf-8", "replace").split()
    if result.returncode != 0 or not all(re.fullmatch(_CONTAINER_ID, cid) for cid in ids):
        raise DockerUnavailable(f"listing the containers failed: {_last_line(result.stderr)}")
    return ids


def _end_process(process, timeout=10):
    if process is None:
        return
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def say(text):
    print(f"sdp-worker: {text}", flush=True)


class Worker:
    def __init__(self, settings, stop):
        self.settings = settings
        self.folder = settings.folder
        self.stop = stop
        self.image_tag = settings.test_image or container.gpu_image_tag(SDP_VERSION)
        self.image = protocol.IMAGE_MISSING
        self.run_id = None
        # Whether the GPU image was built since this worker started: it is built at the first task, then not again until the next start.
        self._built_this_start = False
        # The token of the last ping answered, so that a ping is answered once.
        self._answered = None
        # What every Docker process gets: the worker's environment, which no longer holds the token.
        self.environment = dict(os.environ)

    # ── ping and states ──

    def answer_ping(self):
        """Answer a ping not answered yet with `pong.json`; a ping that cannot be read is left alone."""
        ping, _ = protocol.read_ping(self.folder)
        if ping is None or ping["token"] == self._answered:
            return
        try:
            protocol.write_pong(self.folder, protocol.make_pong(token=ping["token"], sdp_version=SDP_VERSION, image=self.image, image_tag=self.image_tag, run=self.run_id))
        except OSError as error:
            say(f"could not answer the ping: {error.strerror or type(error).__name__}")
            return
        self._answered = ping["token"]

    def set_state(self, run_id, state, taken, **fields):
        protocol.write_state(self.folder, protocol.make_state(run_id=run_id, state=state, taken=taken, **fields))
        say(f"run {run_id}: {state}" + (f" ({fields['reason']})" if fields.get("reason") else ""))

    def refresh_image(self):
        present = _docker(["docker", "image", "inspect", "--format", "{{.Id}}", self.image_tag]).returncode == 0
        self.image = protocol.IMAGE_BUILT if present else protocol.IMAGE_MISSING
        return present

    def wait_tick(self, seconds=_TICK):
        self.answer_ping()
        self.stop.wait(seconds)

    # ── the loop ──

    def serve(self):
        say(f"SDP {SDP_VERSION}, folder {self.folder}, image {self.image_tag}")
        self.refresh_image()
        self.recover()
        while not self.stop.is_set():
            pending = protocol.pending_task_ids(self.folder)
            if pending:
                self.take(pending[0])
            else:
                self.wait_tick(min(self.settings.poll_seconds, protocol.PING_LOOK_SECONDS))

    def recover(self):
        """Follow again the container of a run that had not ended when the worker last stopped; a run without a container is recorded as failed."""
        for run_id in protocol.run_ids_with_state(self.folder):
            state, _ = protocol.read_state(self.folder, run_id)
            if state is None or state["state"] in protocol.FINAL_STATES:
                continue
            ids = labelled_containers(run_id)
            if not ids:
                self.set_state(run_id, protocol.STATE_FAILED, state["taken"], started=state["started"], reason="the worker stopped while it had this run and found no container of it when it started again")
                continue
            cid = ids[0]
            status = _docker(["docker", "inspect", "--format", "{{.State.Status}}", cid]).stdout.decode("utf-8", "replace").strip()
            if status == "created":
                _docker(["docker", "start", cid])
            log = protocol.open_log(self.folder, run_id)
            try:
                since = int(os.fstat(log).st_mtime)
                protocol.append_log(log, f"{_LOG_PREFIX}the worker started again and follows the run's container (output from {since} on, Unix time)")
                self.run_id = run_id
                self.follow(run_id, state["taken"], state["started"] or protocol.now(), cid, log, since=since, cancelling=state["state"] == protocol.STATE_CANCELLING)
            finally:
                os.close(log)
                self.run_id = None

    def take(self, run_id):
        taken = protocol.now()
        task, why = protocol.read_task(self.folder, run_id)
        if task is None:
            self.set_state(run_id, protocol.STATE_REFUSED, taken, reason=f"the task file cannot be used: {why}")
            return
        folders, why = check_task(task, shared_root=self.settings.shared_root, sdp_version=SDP_VERSION)
        if why is None:
            try:
                args = container.run_args(task, image=self.image_tag, hf_cache=self.settings.hf_cache, gpus=self.settings.gpus, **folders)
            except ValueError as error:
                why = str(error)
        if why is not None:
            self.set_state(run_id, protocol.STATE_REFUSED, taken, reason=why)
            return
        self.run_id = run_id
        log = protocol.open_log(self.folder, run_id)
        try:
            if protocol.cancel_requested(self.folder, run_id):
                self.set_state(run_id, protocol.STATE_CANCELLED, taken)
                return
            self.set_state(run_id, protocol.STATE_ACCEPTED, taken)
            protocol.append_log(log, f"{_LOG_PREFIX}took the run: source {task['source']}, classifier {task['classifier'] or '(all)'}, file filter {task['file_filter'] or '(none)'}, image {self.image_tag}")
            if not self.ensure_image(run_id, taken, log):
                return
            if protocol.cancel_requested(self.folder, run_id):
                self.set_state(run_id, protocol.STATE_CANCELLED, taken)
                return
            cid = self.start(run_id, taken, args, log)
            if cid is not None:
                self.follow(run_id, taken, protocol.now(), cid, log)
        except DockerUnavailable as error:
            # A Docker call that did not answer does not tell whether the container exists: the worker ends, and its next start follows the container or records the run as failed.
            protocol.append_log(log, f"{_LOG_PREFIX}{error}")
            raise
        finally:
            os.close(log)
            self.run_id = None

    def ensure_image(self, run_id, taken, log):
        if self.refresh_image() and (self.settings.test_image or self._built_this_start):
            return True
        if self.settings.test_image:
            self.set_state(run_id, protocol.STATE_FAILED, taken, reason=f"the image {self.image_tag} named by {TEST_IMAGE_ENV} does not exist on this machine")
            return False
        self.set_state(run_id, protocol.STATE_BUILDING_IMAGE, taken)
        self.image = protocol.IMAGE_BUILDING
        args = container.build_args(BUILD_FOLDER, self.image_tag)
        protocol.append_log(log, f"{_LOG_PREFIX}building the GPU image {self.image_tag} (at the first run after the worker started; quick when nothing changed, it takes a while the first time on this machine)")
        try:
            process = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=log, stderr=log, env=self.environment)
        except OSError as error:
            self.refresh_image()
            self.set_state(run_id, protocol.STATE_FAILED, taken, reason=f"docker build could not be started ({type(error).__name__})")
            return False
        outcome = self.wait_process(process, run_id)
        self.refresh_image()
        if outcome == "cancelled":
            self.set_state(run_id, protocol.STATE_CANCELLED, taken)
            return False
        if outcome == "stopped":
            self.set_state(run_id, protocol.STATE_FAILED, taken, reason="the worker was stopped while it built the GPU image")
            return False
        if process.returncode != 0 or self.image != protocol.IMAGE_BUILT:
            self.set_state(run_id, protocol.STATE_FAILED, taken, reason=f"the GPU image could not be built (docker build ended with exit code {process.returncode}); its output is in the run's log")
            return False
        self._built_this_start = True
        return True

    def wait_process(self, process, run_id):
        """Wait for a process while answering pings: "done" when it ended, "cancelled" or "stopped" when it was ended for a cancel file or a stop of the worker."""
        while process.poll() is None:
            if self.stop.is_set():
                _end_process(process)
                return "stopped"
            if protocol.cancel_requested(self.folder, run_id):
                _end_process(process)
                return "cancelled"
            self.wait_tick()
        return "done"

    def start(self, run_id, taken, args, log):
        """Start the classifier container; its id, or None after recording why it could not be started."""
        result = _docker(args, timeout=_DOCKER_RUN_TIMEOUT, env=container.docker_environment(self.environment, self.settings.hf_token))
        cid = result.stdout.decode("utf-8", "replace").strip()
        if result.returncode != 0 or not re.fullmatch(_CONTAINER_ID, cid):
            protocol.append_log(log, f"{_LOG_PREFIX}docker run failed:")
            protocol.append_log(log, result.stderr.decode("utf-8", "replace"))
            self.set_state(run_id, protocol.STATE_FAILED, taken, reason=f"docker run ended with exit code {result.returncode}: {_last_line(result.stderr)}")
            return None
        protocol.append_log(log, f"{_LOG_PREFIX}started the container {cid[:12]}")
        return cid

    def follow(self, run_id, taken, started, cid, log, *, since=None, cancelling=False):
        """Stream the container's output into the log until it ends, stop it on a cancel file, record its end with its exit code and remove it. Returns early, leaving the container running, when the worker is stopped."""
        self.set_state(run_id, protocol.STATE_CANCELLING if cancelling else protocol.STATE_RUNNING, taken, started=started)
        logs = subprocess.Popen(["docker", "logs", "--follow", *(["--since", str(since)] if since is not None else []), cid], stdin=subprocess.DEVNULL, stdout=log, stderr=log, env=self.environment)
        waiter = subprocess.Popen(["docker", "wait", cid], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=self.environment)
        stoppers = []
        stop_sent = False
        try:
            while True:
                if waiter.poll() is not None:
                    answer = waiter.stdout.read().decode("utf-8", "replace").strip()
                    if waiter.returncode == 0 and re.fullmatch(r"-?[0-9]{1,10}", answer):
                        exit_code = int(answer)
                        break
                    # A Docker call that failed does not mean the container is gone: ask the listing.
                    ids = labelled_containers_or_none(run_id)
                    if ids == []:
                        self.set_state(run_id, protocol.STATE_FAILED, taken, started=started, reason="the container went away without an exit code")
                        return
                    self.wait_tick()
                    waiter = subprocess.Popen(["docker", "wait", cid], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=self.environment)
                    continue
                if self.stop.is_set():
                    say(f"run {run_id}: the worker stops and leaves the container running; it is followed again at the next start")
                    return
                if not stop_sent and (cancelling or protocol.cancel_requested(self.folder, run_id)):
                    if not cancelling:
                        cancelling = True
                        self.set_state(run_id, protocol.STATE_CANCELLING, taken, started=started)
                    ids = labelled_containers_or_none(run_id)
                    if ids is not None:
                        protocol.append_log(log, f"{_LOG_PREFIX}cancel asked: stopping the container with the interrupt signal")
                        # The stage runs Python with no init: only the interrupt signal ends it at once (TERM is ignored and ends in a kill after the grace time).
                        stoppers = [subprocess.Popen(["docker", "stop", "--signal", "INT", "-t", "30", found], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log, env=self.environment) for found in ids]
                        stop_sent = True
                self.wait_tick()
        finally:
            _end_process(waiter)
            if self.stop.is_set():
                _end_process(logs)
            else:
                # The follower ends by itself with the container; give it a moment to write the last lines.
                try:
                    logs.wait(10)
                except subprocess.TimeoutExpired:
                    _end_process(logs)
            for stopper in stoppers:
                _end_process(stopper, timeout=40)
        final = protocol.STATE_CANCELLED if cancelling else protocol.STATE_ENDED
        protocol.append_log(log, f"{_LOG_PREFIX}the container ended with exit code {exit_code}")
        self.set_state(run_id, final, taken, started=started, exit_code=exit_code)
        removed = _docker(["docker", "rm", cid])
        if removed.returncode != 0:
            protocol.append_log(log, f"{_LOG_PREFIX}the container could not be removed: {_last_line(removed.stderr)}")


def labelled_containers_or_none(run_id):
    """labelled_containers, or None when Docker could not be asked."""
    try:
        return labelled_containers(run_id)
    except DockerUnavailable:
        return None


def main(folder_argument, environ, stop):
    """Run the worker until stop is set; the process's exit code."""
    try:
        settings = settings_from_environment(folder_argument, environ)
    except SettingsError as error:
        print(f"sdp-worker: refusing to start: {error}", file=sys.stderr)
        return 2
    # From here on only the `docker run` call of a classifier container gets the token.
    environ.pop(HF_TOKEN_ENV, None)
    try:
        Worker(settings, stop).serve()
    except DockerUnavailable as error:
        print(f"sdp-worker: Docker cannot be asked: {error}", file=sys.stderr)
        return 1
    return 0
