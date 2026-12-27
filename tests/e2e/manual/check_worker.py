#!/usr/bin/env python3
"""A check of the GPU worker against a real Docker, run by hand: `python tests/e2e/manual/check_worker.py` (an interpreter with PyYAML, a Docker that can build images and reach Docker Hub and download.docker.com for the two builds; Linux only).

It is not collected by pytest. It needs no GPU and no second machine: the "GPU machine" is a throwaway copy of this tree (standing in for a clone there; an empty `.git` file makes it read as no release checkout, so `worker start` builds `sdp-worker:local` from it) whose `python sdp.py worker start` starts the worker as a container on the same Docker, with a throwaway shared folder that the worker sees at another path (a symlink to it, standing in for the GPU machine's own mount point: the worker's setting and bind use that path, the tasks' paths are relative). A stand-in classifier image takes the place of `sdp-gpu`: the CPU image of `docker/Dockerfile` with a tiny `social_data_pipeline.orchestrators.ml` that writes one output file per parsed file and prints a few lines (with the classifier `slow` it prints a line every second until it gets the interrupt signal, then exits with code 3). `worker start` passes it to the worker through `SDP_WORKER_TEST_IMAGE`, with `SDP_WORKER_TEST_NO_GPUS=1`, both set in its environment. Tasks are written by hand with the protocol module; liveness is asked with `dispatch.ping_workers`. What it shows:

1. `worker start` refuses a worker that was not added (its folder is missing), then starts the added one: it ends with "Worker <name> is running", the container got the two settings for checks by name and not the token's value on its argument list; a second `worker start` says it is running already.
2. A ping is answered: the worker's version, the stand-in image as built, and no run.
3. A task goes accepted, running, ended with exit code 0; every parsed file has its output; the log holds the worker's lines and the stand-in's, which saw PROFILE=ml, the source, a read-only parsed folder and the token's length (never its value); the container is gone.
4. A long run is cancelled with the cancel file: it ends as cancelled with exit code 3 (the stage saw the interrupt) within a few seconds, and its container is gone.
5. A task whose parsed folder is a link inside the shared folder pointing outside it and one written for another SDP version are refused, each with its reason, and start no container.
6. A made-up Hugging Face token is in no file of the shared folder; an idle worker writes nothing into its folder; a ping is still answered.
7. `worker stop` stops and removes the container; a ping then goes unanswered; a second `worker stop` says there is none.

Everything it makes is removed in `finally`, also when the check is interrupted: the worker's container and any container labelled with one of its runs, the two images it built by throwaway names and `sdp-worker:local` when it was not there before, the temp folders and the symlink; nothing is pruned.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT))

from social_data_pipeline import __version__ as SDP_VERSION
from social_data_pipeline.worker import container, dispatch, protocol

MARK = os.urandom(4).hex()
# What `worker start` builds in a clone that is not a release checkout.
WORKER_IMAGE = f"{dispatch.WORKER_IMAGE}:local"
CPU_IMAGE = f"sdp-cpu-check-{MARK}:1"
STANDIN_IMAGE = f"sdp-gpu-standin-check-{MARK}:1"
WORKER_NAME = f"check-{MARK}"
WORKER_CONTAINER = f"{dispatch.CONTAINER_PREFIX}{WORKER_NAME}"
PLANTED_TOKEN = "hf_planted-made-up-token-7e2a"

STANDIN = """import os, sys, time
from pathlib import Path
print("standin: profile", os.environ.get("PROFILE"), "source", os.environ.get("SOURCE"), flush=True)
print("standin: hf token length", len(os.environ.get("HF_TOKEN", "")), flush=True)
try:
    open("/data/parsed/probe", "w")
    print("standin: parsed read-only False", flush=True)
except OSError:
    print("standin: parsed read-only True", flush=True)
try:
    if os.environ.get("CLASSIFIER") == "slow":
        n = 0
        while True:
            print("standin: working", n, flush=True)
            n += 1
            time.sleep(1)
    time.sleep(3)
    parsed, out = Path("/data/parsed"), Path("/data/output/standin")
    for f in sorted(p for p in parsed.rglob("*") if p.is_file()):
        target = out / (str(f.relative_to(parsed)) + ".out")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("classified\\n")
        print("standin: wrote", target.relative_to(out), flush=True)
    print("standin: config folder", os.path.isdir("/app/config/ml"), flush=True)
except KeyboardInterrupt:
    print("standin: interrupted", flush=True)
    sys.exit(3)
"""


def check(condition, what):
    if not condition:
        raise AssertionError(what)
    print(f"  ok: {what}")


def docker(*args, check_exit=True, env=None):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, env=env)
    if check_exit and result.returncode != 0:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()}")
    return result


def build(tag, dockerfile, context):
    print(f"building {tag} (this takes a while the first time)")
    result = subprocess.run(["docker", "build", "-f", str(dockerfile), "-t", tag, str(context)], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"building {tag} failed:\n{result.stderr[-3000:]}")


def run_containers(run_id):
    return docker("ps", "--all", "--quiet", "--filter", f"label={container.run_label(run_id)}").stdout.split()


def wait_for(what, predicate, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError(f"timed out after {timeout} s waiting for {what}")


def gpu_clone():
    """A throwaway copy of this tree standing in for a clone on the GPU machine: what `worker start` and its image build read. The empty `.git` file makes it read as no release checkout (git fails on it), so `worker start` builds `sdp-worker:local` from it."""
    clone = Path(tempfile.mkdtemp(prefix="sdp-worker-gpu-clone-")).resolve()
    shutil.copy(REPO_ROOT / "sdp.py", clone / "sdp.py")
    shutil.copytree(REPO_ROOT / "social_data_pipeline", clone / "social_data_pipeline", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(REPO_ROOT / "config", clone / "config", ignore=shutil.ignore_patterns("sources", "db", "*.local.*"))
    (clone / "docker").mkdir()
    for name in ("docker/Dockerfile.worker", "docker/Dockerfile.gpu", "docker/requirements-gpu.txt"):
        shutil.copy(REPO_ROOT / name, clone / name)
    (clone / ".git").write_text("")
    return clone


def gpu_cli(clone, *argv, env=None):
    """`python sdp.py <argv>` in the GPU machine's clone: (exit code, output)."""
    result = subprocess.run([sys.executable, str(clone / "sdp.py"), *argv], cwd=clone, env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1", **(env or {})}, capture_output=True, text=True, timeout=1800, stdin=subprocess.DEVNULL)
    return result.returncode, result.stdout + result.stderr


def worker_start_environment(token=None):
    """The environment `worker start` passes on to the worker by name: the stand-in image, no GPUs, a short poll, and the token when given."""
    env = {"SDP_WORKER_TEST_IMAGE": STANDIN_IMAGE, "SDP_WORKER_TEST_NO_GPUS": "1", "SDP_WORKER_POLL_SECONDS": "0.5"}
    if token:
        env["SDP_WORKER_HF_TOKEN"] = token
    return env


def image_exists(image):
    return docker("image", "inspect", image, check_exit=False).returncode == 0


def ping(folder):
    return dispatch.ping_workers([folder])[folder]


def folder_files(folder):
    """{path: (size, mtime)} of every file under folder."""
    found = {}
    for path in Path(folder).rglob("*"):
        if path.is_file() and not path.is_symlink():
            info = path.stat()
            found[str(path)] = (info.st_size, info.st_mtime_ns)
    return found


def follow_states(folder, run_id, timeout):
    """The distinct states seen while polling, until a final one."""
    seen = []
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state, _ = protocol.read_state(folder, run_id)
        if state is not None and (not seen or seen[-1] != state["state"]):
            seen.append(state["state"])
        if state is not None and state["state"] in protocol.FINAL_STATES:
            return seen, state
        time.sleep(0.1)
    raise AssertionError(f"run {run_id} did not end within {timeout} s (states seen: {seen})")


def log_text(folder, run_id):
    data, _ = protocol.read_log(folder, run_id, 0, 1 << 20)
    return (data or b"").decode("utf-8", "replace")


def task(run_id, **changes):
    fields = dict(sdp_version=SDP_VERSION, run_id=run_id, source="demo", classifier=None, file_filter=None, parsed="parsed/demo", output="output/demo", config="config")
    return protocol.make_task(**{**fields, **changes})


def main():
    # The main side's path of the shared folder (a real folder) and the worker's (a symlink to it, as if the GPU machine mounted it elsewhere).
    # Both under a private parent folder: in a sticky, world-writable folder such as /tmp the kernel's protected-symlinks rule stops the Docker daemon (root) from following this user's symlink.
    paths = Path(tempfile.mkdtemp(prefix="sdp-worker-check-paths-")).resolve()
    shared = paths / "main"
    shared.mkdir()
    gpu = paths / "gpu"
    outside = Path(tempfile.mkdtemp(prefix="sdp-worker-outside-")).resolve()
    standin_context = Path(tempfile.mkdtemp(prefix="sdp-worker-standin-")).resolve()
    clone = gpu_clone()
    worker_image_was_there = image_exists(WORKER_IMAGE)
    run_ids = []
    try:
        gpu.symlink_to(shared)
        folder = protocol.worker_folder(shared, WORKER_NAME)
        for sub in (protocol.TASKS_FOLDER, protocol.CANCEL_FOLDER):
            os.makedirs(os.path.join(folder, sub))
        for name in ("parsed/demo/submissions", "output/demo", "config/ml"):
            (shared / name).mkdir(parents=True)
        for name in ("RS_2024-01.parquet", "RS_2024-02.parquet"):
            (shared / "parsed/demo/submissions" / name).write_text("stand-in\n")
        (shared / "config/ml/pipeline.yaml").write_text("stand-in: true\n")
        (outside / "submissions").mkdir()
        (shared / "outside-link").symlink_to(outside)

        build(CPU_IMAGE, REPO_ROOT / "docker/Dockerfile", REPO_ROOT)
        (standin_context / "ml.py").write_text(STANDIN)
        (standin_context / "Dockerfile").write_text(f"FROM {CPU_IMAGE}\nCOPY ml.py /app/social_data_pipeline/orchestrators/ml.py\n")
        build(STANDIN_IMAGE, standin_context / "Dockerfile", standin_context)

        print("1. worker start")
        code, out = gpu_cli(clone, "worker", "start", "not-added", "--shared-folder", str(gpu))
        check(code == 1 and "The worker not-added is not added yet" in out and "add the worker on the main machine first" in out, "a worker that was not added is refused with one sentence")
        # The token reaches the worker by name from the command's environment.
        print(f"building {WORKER_IMAGE} through worker start (this takes a while the first time)")
        code, out = gpu_cli(clone, "worker", "start", WORKER_NAME, "--shared-folder", str(gpu), env=worker_start_environment(PLANTED_TOKEN))
        check(code == 0 and f"Worker {WORKER_NAME} is running. Start classifier runs from the main machine: Run on: {WORKER_NAME} in its web UI." in out, f"worker start ends with the worker running (exit {code}):\n{out[-2000:]}")
        inspected = docker("inspect", "--format", "{{json .Config.Env}} {{json .Path}} {{json .Args}} {{.HostConfig.RestartPolicy.Name}}", WORKER_CONTAINER).stdout
        check(f"SDP_WORKER_TEST_IMAGE={STANDIN_IMAGE}" in inspected and "SDP_WORKER_TEST_NO_GPUS=1" in inspected and f"SDP_WORKER_SHARED_FOLDER={gpu}" in inspected, "the container got the settings for checks and the GPU machine's path of the share")
        check("unless-stopped" in inspected and PLANTED_TOKEN not in docker("inspect", "--format", "{{json .Path}} {{json .Args}}", WORKER_CONTAINER).stdout, "it restarts unless stopped, and the token is not on its argument list")
        code, out = gpu_cli(clone, "worker", "start", WORKER_NAME, "--shared-folder", str(gpu), env=worker_start_environment(PLANTED_TOKEN))
        check(code == 0 and "is running already" in out, "a second worker start says it is running already")

        print("2. ping")
        answer = wait_for("an answer to a ping", lambda: (lambda a: a if a["responding"] else None)(ping(folder)), 60)
        pong = answer["pong"]
        check(pong["sdp_version"] == SDP_VERSION, "the pong names this version")
        check((pong["image"], pong["image_tag"], pong["run"]) == (protocol.IMAGE_BUILT, STANDIN_IMAGE, None), "the stand-in image is built and no run is in hand")

        print("3. a run that ends")
        run_id = protocol.new_run_id()
        run_ids.append(run_id)
        protocol.write_task(folder, task(run_id))
        seen, state = follow_states(folder, run_id, 120)
        check(seen[-2:] == [protocol.STATE_RUNNING, protocol.STATE_ENDED] and set(seen) <= {protocol.STATE_ACCEPTED, protocol.STATE_RUNNING, protocol.STATE_ENDED}, f"states seen in order: {seen}")
        check(state["exit_code"] == 0 and state["started"] and state["ended"], "it ended with exit code 0, with its start and end times")
        outputs = sorted(p.name for p in (shared / "output/demo/standin/submissions").iterdir())
        check(outputs == ["RS_2024-01.parquet.out", "RS_2024-02.parquet.out"], "every parsed file has its output")
        log = log_text(folder, run_id)
        check("[sdp-worker] took the run" in log and "standin: profile ml source demo" in log, "the log holds the worker's lines and the stand-in's")
        check("standin: parsed read-only True" in log and "standin: config folder True" in log, "parsed is mounted read-only and the config folder at /app/config")
        check(f"standin: hf token length {len(PLANTED_TOKEN)}" in log, "the container got the token (its length only is printed)")
        check(wait_for("the container's removal", lambda: run_containers(run_id) == [] or None, 15), "its container is gone")

        print("4. a cancelled run")
        run_id = protocol.new_run_id()
        run_ids.append(run_id)
        protocol.write_task(folder, task(run_id, classifier="slow"))
        wait_for("the slow run's output", lambda: "standin: working 2" in log_text(folder, run_id), 60)
        answer = ping(folder)
        check(answer["responding"] and answer["pong"]["run"] == run_id, "a ping during the run names the run in hand")
        protocol.write_cancel(folder, run_id)
        cancelled_at = time.monotonic()
        seen, state = follow_states(folder, run_id, 60)
        took = time.monotonic() - cancelled_at
        check(state["state"] == protocol.STATE_CANCELLED and state["exit_code"] == 3, f"it ended as cancelled with exit code 3 (states seen: {seen})")
        check(took < 15, f"within a few seconds ({took:.1f} s)")
        check("standin: interrupted" in log_text(folder, run_id), "the stage saw the interrupt")
        check(wait_for("the container's removal", lambda: run_containers(run_id) == [] or None, 15), "its container is gone")

        print("5. refusals")
        outside_id = protocol.new_run_id()
        run_ids.append(outside_id)
        protocol.write_task(folder, task(outside_id, parsed="outside-link"))
        _, state = follow_states(folder, outside_id, 30)
        check(state["state"] == protocol.STATE_REFUSED and "not inside the shared folder" in state["reason"], f"a link inside the shared folder to a folder outside it is refused: {state['reason']}")
        version_id = protocol.new_run_id()
        run_ids.append(version_id)
        protocol.write_task(folder, task(version_id, sdp_version="0.0.0"))
        _, state = follow_states(folder, version_id, 30)
        check(state["state"] == protocol.STATE_REFUSED and "this worker runs SDP" in state["reason"], f"another version is refused: {state['reason']}")
        check(run_containers(outside_id) == [] and run_containers(version_id) == [], "neither started a container")

        print("6. the token, an idle worker, the ping")
        files = [p for p in shared.rglob("*") if p.is_file() and not p.is_symlink()]
        check(not [p for p in files if PLANTED_TOKEN.encode() in p.read_bytes()], f"the token is in none of the {len(files)} files of the shared folder")
        before = folder_files(folder)
        time.sleep(4 * protocol.PING_LOOK_SECONDS)
        check(folder_files(folder) == before, f"an idle worker wrote nothing into its folder in {4 * protocol.PING_LOOK_SECONDS} s")
        answer = ping(folder)
        check(answer["responding"] and answer["pong"]["run"] is None, "a ping is still answered, with no run in hand")

        print("7. worker stop")
        code, out = gpu_cli(clone, "worker", "stop", WORKER_NAME)
        check(code == 0 and f"Worker {WORKER_NAME} stopped" in out and docker("container", "inspect", WORKER_CONTAINER, check_exit=False).returncode != 0, "worker stop stops and removes the container")
        answer = ping(folder)
        check(not answer["responding"] and "no answer within" in answer["why"], f"a ping now goes unanswered: {answer.get('why')}")
        code, out = gpu_cli(clone, "worker", "stop", WORKER_NAME)
        check(code == 0 and "There is no worker container" in out, "a second worker stop says there is none")
        print("all checks passed")
        return 0
    finally:
        logs = docker("logs", WORKER_CONTAINER, check_exit=False)
        if logs.returncode == 0:
            print("--- the worker's own output ---")
            print((logs.stdout + logs.stderr).strip()[-4000:])
        docker("rm", "--force", WORKER_CONTAINER, check_exit=False)
        for run_id in run_ids:
            for cid in docker("ps", "--all", "--quiet", "--filter", f"label={container.run_label(run_id)}", check_exit=False).stdout.split():
                docker("rm", "--force", cid, check_exit=False)
        for image in (STANDIN_IMAGE, CPU_IMAGE) + (() if worker_image_was_there else (WORKER_IMAGE,)):
            docker("rmi", image, check_exit=False)
        # The stand-in wrote its outputs as root with umask 0000, so this user can remove them.
        if gpu.is_symlink():
            gpu.unlink()
        for path in (paths, outside, standin_context, clone):
            shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
