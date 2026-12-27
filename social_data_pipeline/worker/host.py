"""The GPU machine's side of a worker: `sdp worker start <name> --shared-folder <path>` and `sdp worker stop <name>`, run in a clone of SDP on that machine. They act on this machine's Docker only and contact no other machine: the main deployment and the worker talk through files in the shared folder.

`start` checks Docker, the shared folder and the worker's folder in it (made by `worker add` on the main machine), gets the worker image (pulled at a release checkout, else built as `sdp-worker:local` from this clone's `docker/Dockerfile.worker`), replaces a running worker container whose image is another one (so that running `start` again after updating the clone runs the updated code), makes the Hugging Face cache, starts the container `sdp-worker-<name>` and checks that it runs. Every Docker call is an argument list, never a shell line; the Hugging Face token is passed to the container by name only (`--env SDP_WORKER_HF_TOKEN`), so its value stays in the environment of the `docker` process and never reaches an argument list or the shared folder.
"""

import os
import subprocess
import time

from social_data_pipeline import images
from social_data_pipeline.worker import protocol, run
from social_data_pipeline.worker.dispatch import CONTAINER_PREFIX, WORKER_IMAGE

DOCKER_SOCKET = "/var/run/docker.sock"
HF_CACHE = "~/.cache/huggingface"
# The worker's settings passed by name when they are set in this command's environment: the token, the task poll interval, and the two settings for checks only.
PASSED_BY_NAME = (run.HF_TOKEN_ENV, run.POLL_ENV, run.TEST_IMAGE_ENV, run.TEST_NO_GPUS_ENV)
# How long after `docker run` the container must still run for the start to count.
SETTLE_SECONDS = 3
# Characters a shared folder's path may not hold: `-v` splits its value at ':', and the worker mounts folders below it with `--mount`, which splits at ','.
_PATH_REFUSED_CHARACTERS = ':,"\''


class Refused(Exception):
    """The command cannot go on; `message` is one sentence that says what to do."""

    def __init__(self, message):
        super().__init__(message)
        self.message = message


def _docker(arguments, *, capture=True, timeout=60, env=None):
    """Run a Docker command: a CompletedProcess (text). Raises Refused when Docker cannot be run at all or does not answer in time."""
    try:
        return subprocess.run(arguments, capture_output=capture, text=True, timeout=timeout, stdin=subprocess.DEVNULL, env=env)
    except (OSError, subprocess.TimeoutExpired):
        raise Refused("Docker does not answer on this machine: start it (and check that this user may use it, with `docker info`), then run this again.") from None


def _last_line(result):
    lines = [line.strip() for line in ((result.stderr or "") + "\n" + (result.stdout or "")).splitlines() if line.strip()]
    return (lines or ["(Docker printed nothing)"])[-1]


def container_name(name):
    return f"{CONTAINER_PREFIX}{name}"


def container_args(*, name, shared_folder, image, hf_cache, uid, gid, socket_group, passed):
    """`docker run` of the worker container: restarted unless stopped, as this user with the Docker socket's group, the socket and the shared folder bound (the share at the same path inside), its settings, the names in `passed` by name only, and its folder as the argument."""
    args = [
        "docker", "run", "--detach", "--name", container_name(name), "--restart", "unless-stopped",
        "--user", f"{uid}:{gid}", "--group-add", str(socket_group),
        "-v", f"{DOCKER_SOCKET}:{DOCKER_SOCKET}",
        "-v", f"{shared_folder}:{shared_folder}",
        "--env", f"{run.SHARED_FOLDER_ENV}={shared_folder}",
        "--env", f"{run.NAME_ENV}={name}",
        "--env", f"{run.HF_CACHE_ENV}={hf_cache}",
    ]
    for variable in passed:
        args += ["--env", variable]
    return [*args, image, protocol.worker_folder(shared_folder, name)]


def _container_state(name):
    """`running`, another state Docker names (`exited`, `restarting`, ...), or None when there is no such container."""
    result = _docker(["docker", "container", "inspect", "--format", "{{.State.Status}}", container_name(name)])
    return result.stdout.strip() if result.returncode == 0 else None


def _worker_image(root):
    """The worker image for this clone: at a release checkout the published one (pulled when it is not here yet), else `sdp-worker:local`, built from this clone."""
    tag = images.image_tag(str(root))
    if tag != images.LOCAL_TAG:
        image = images.published(WORKER_IMAGE, tag)
        if _docker(["docker", "image", "inspect", "--format", "{{.Id}}", image]).returncode != 0:
            print(f"  Pulling the worker image {image} ...", flush=True)
            if _docker(["docker", "pull", image], capture=False, timeout=3600).returncode != 0:
                raise Refused(f"The worker image {image} could not be pulled: check this machine's access to ghcr.io, then run this again.")
        return image
    image = f"{WORKER_IMAGE}:{images.LOCAL_TAG}"
    print(f"  Building the worker image {image} from this clone ...", flush=True)
    built = _docker(["docker", "build", "-f", os.path.join(str(root), "docker/Dockerfile.worker"), "-t", image, str(root)], capture=False, timeout=3600)
    if built.returncode != 0:
        raise Refused(f"The worker image could not be built (docker build ended with exit code {built.returncode}, its output is above): fix what it says, then run this again.")
    return image


# What makes two worker images the same: their layers and their configuration. Not the image ID: with Docker's containerd image store a rebuild of an unchanged tree gets a new ID every time (its build attestation differs).
_IMAGE_CONTENT = "{{json .RootFS.Layers}}{{json .Config}}"


def _image_content(image):
    """The layers and configuration of `image` (a name or an ID) as one text, or None when Docker cannot say."""
    result = _docker(["docker", "image", "inspect", "--format", _IMAGE_CONTENT, image])
    return result.stdout.strip() or None if result.returncode == 0 else None


def _running_image_content(name):
    """`_image_content` of the image the container `sdp-worker-<name>` runs, or None. Read before the image is built again: a rebuild that moves the tag can remove the old image, after which its ID can no longer be inspected."""
    running = _docker(["docker", "container", "inspect", "--format", "{{.Image}}", container_name(name)])
    return _image_content(running.stdout.strip()) if running.returncode == 0 and running.stdout.strip() else None


def start(root, name, shared_folder, environ, *, sleep=time.sleep):
    """`sdp worker start`: start the worker `name` on this machine's Docker, the shared folder being at `shared_folder` here; `root` is this clone. A worker running already is left alone when it runs the image just got, else stopped, removed and started again with it. Prints what it does and returns 0; raises Refused, with one sentence, at the first check that fails."""
    if not protocol.is_worker_name(name):
        raise Refused("A worker name is 1 to 32 characters from a-z, 0-9, '_' and '-', starting with a letter or digit: use the name the worker was added with on the main machine.")
    info = _docker(["docker", "info", "--format", "{{range $name, $_ := .Runtimes}}{{$name}} {{end}}"])
    if info.returncode != 0:
        raise Refused("Docker does not answer on this machine: start it (and check that this user may use it, with `docker info`), then run this again.")
    if not isinstance(shared_folder, str) or not shared_folder.startswith("/") or not os.path.isdir(shared_folder):
        raise Refused("The shared folder must be the absolute path of an existing folder, where this machine mounts the share: mount it, then run this again with that path.")
    if protocol.has_line_break_or_control(shared_folder) or any(ch in shared_folder for ch in _PATH_REFUSED_CHARACTERS):
        raise Refused("The shared folder's path must hold no ':', ',', quote or control character (Docker's mount options cannot take them): mount the share at another path.")
    shared_folder = os.path.normpath(shared_folder)
    folder = protocol.worker_folder(shared_folder, name)
    if not os.path.isdir(folder):
        raise Refused(f"The worker {name} is not added yet ({folder} does not exist): add the worker on the main machine first, in its web UI (Management → Workers) or with `python sdp.py worker add {name} --shared-folder <path>` there, then run this again.")
    if "nvidia" not in (info.stdout or "").split():
        print("  Warning: Docker on this machine lists no NVIDIA runtime (docker info): classifier runs need the NVIDIA Container Toolkit. Starting the worker anyway.", flush=True)
    state = _container_state(name)
    running_content = _running_image_content(name) if state == "running" else None
    image = _worker_image(root)
    if state == "running":
        if running_content is not None and running_content == _image_content(image):
            print(f"\n  Worker {name} is running already (container {container_name(name)}); `python sdp.py worker stop {name}` stops it.\n")
            return 0
        print(f"  Worker {name} runs another image: replacing it with the updated one.", flush=True)
        # As `stop` does; a classifier container of a run in progress keeps running and the new worker follows it again.
        _docker(["docker", "stop", "-t", "30", container_name(name)])
    elif state is not None:
        print(f"  Removing the container {container_name(name)} left from before ({state}).", flush=True)
    if state is not None:
        removed = _docker(["docker", "rm", "--force", container_name(name)])
        if removed.returncode != 0:
            raise Refused(f"The old container {container_name(name)} could not be removed ({_last_line(removed)}): remove it with `docker rm -f {container_name(name)}`, then run this again.")
    try:
        socket_group = os.stat(DOCKER_SOCKET).st_gid
    except OSError:
        raise Refused(f"This machine's Docker socket {DOCKER_SOCKET} cannot be found, and the worker needs it to start classifier containers: run this where Docker listens on that socket.") from None
    hf_cache = os.path.expanduser(HF_CACHE)
    try:
        os.makedirs(hf_cache, exist_ok=True)
    except OSError as error:
        raise Refused(f"The Hugging Face cache {hf_cache} could not be made ({error.strerror or type(error).__name__}): make it, then run this again.") from None
    passed = [variable for variable in PASSED_BY_NAME if environ.get(variable)]
    args = container_args(name=name, shared_folder=shared_folder, image=image, hf_cache=hf_cache, uid=os.getuid(), gid=os.getgid(), socket_group=socket_group, passed=passed)
    started = _docker(args, timeout=120, env=dict(environ))
    if started.returncode != 0:
        raise Refused(f"The worker container could not be started ({_last_line(started)}): fix what Docker says, then run this again.")
    sleep(SETTLE_SECONDS)
    state = _container_state(name)
    if state != "running":
        logs = _docker(["docker", "logs", "--tail", "5", container_name(name)])
        raise Refused(f"The worker container stopped right after it started ({_last_line(logs)}): `docker logs {container_name(name)}` shows the rest; `python sdp.py worker stop {name}` removes it.")
    print(f"\n  Worker {name} is running. Start classifier runs from the main machine: Run on: {name} in its web UI.\n")
    return 0


def stop(name):
    """`sdp worker stop`: stop and remove the container `sdp-worker-<name>` of this machine's Docker. Returns 0; raises Refused when Docker does not answer or the container cannot be removed."""
    if not protocol.is_worker_name(name):
        raise Refused("A worker name is 1 to 32 characters from a-z, 0-9, '_' and '-', starting with a letter or digit.")
    if _container_state(name) is None:
        if _docker(["docker", "info", "--format", "{{.ID}}"]).returncode != 0:
            raise Refused("Docker does not answer on this machine: start it (and check that this user may use it, with `docker info`), then run this again.")
        print(f"\n  There is no worker container {container_name(name)} on this machine: nothing to stop.\n")
        return 0
    # The worker ends on TERM; a classifier container it had started keeps running and is followed again at the next start.
    _docker(["docker", "stop", "-t", "30", container_name(name)])
    removed = _docker(["docker", "rm", "--force", container_name(name)])
    if removed.returncode != 0:
        raise Refused(f"The container {container_name(name)} could not be removed ({_last_line(removed)}): remove it with `docker rm -f {container_name(name)}`.")
    print(f"\n  Worker {name} stopped and its container {container_name(name)} removed. A classifier run it had in hand goes on; the next `worker start` follows it again.\n")
    return 0
