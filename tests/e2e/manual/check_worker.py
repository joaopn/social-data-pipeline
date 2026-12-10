#!/usr/bin/env python3
"""A check of the GPU worker against a real Docker, run by hand: `python tests/e2e/manual/check_worker.py` (an interpreter with PyYAML, a Docker that can build images and reach Docker Hub and download.docker.com for the two builds; Linux only).

It is not collected by pytest. It needs no GPU and no second machine: the worker runs as a container on the same Docker, with a throwaway shared folder under /tmp that the worker sees at another path (a symlink to it, standing in for the GPU machine's own mount point: the worker's setting and bind use that path, the tasks' paths are relative), and a stand-in classifier image takes the place of `sdp-gpu`: the CPU image of `Dockerfile` with a tiny `social_data_pipeline.orchestrators.ml` that writes one output file per parsed file and prints a few lines (with the classifier `slow` it prints a line every second until it gets the interrupt signal, then exits with code 3). The worker gets it through `SDP_WORKER_TEST_IMAGE` and runs without GPUs (`SDP_WORKER_TEST_NO_GPUS=1`). Tasks are written by hand with the protocol module. What it shows:

1. The worker's heartbeat is fresh, names the worker, its version and the stand-in image as built, and no run.
2. A task goes accepted, running, ended with exit code 0; every parsed file has its output; the log holds the worker's lines and the stand-in's, which saw PROFILE=ml, the source, a read-only parsed folder and the token's length (never its value); the container is gone.
3. A long run is cancelled with the cancel file: it ends as cancelled with exit code 3 (the stage saw the interrupt) within a few seconds, and its container is gone.
4. A task whose parsed folder is a link inside the shared folder pointing outside it and one written for another SDP version are refused, each with its reason, and start no container.
5. A made-up Hugging Face token is in no file of the shared folder and in no argument list of a container; the heartbeat is still fresh afterwards.

Everything it makes is removed in `finally`, also when the check is interrupted: the worker's container and any container labelled with one of its runs, the three images it built (by their throwaway names), the temp folders and the symlink; nothing is pruned.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT))

from social_data_pipeline import __version__ as SDP_VERSION
from social_data_pipeline.worker import container, protocol

MARK = os.urandom(4).hex()
WORKER_IMAGE = f"sdp-worker-check-{MARK}:1"
CPU_IMAGE = f"sdp-cpu-check-{MARK}:1"
STANDIN_IMAGE = f"sdp-gpu-standin-check-{MARK}:1"
WORKER_CONTAINER = f"sdp-worker-check-{MARK}"
WORKER_NAME = "check"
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


def heartbeat_age(folder):
    heartbeat, why = protocol.read_heartbeat(folder)
    if heartbeat is None:
        return None, why
    return (datetime.now(timezone.utc) - protocol.parse_time(heartbeat["time"])).total_seconds(), heartbeat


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
    run_ids = []
    try:
        gpu.symlink_to(shared)
        folder = protocol.worker_folder(shared, WORKER_NAME)
        for sub in (protocol.TASKS_FOLDER, protocol.CANCEL_FOLDER):
            os.makedirs(os.path.join(folder, sub))
        for name in ("parsed/demo/submissions", "output/demo", "config/ml", "hf"):
            (shared / name).mkdir(parents=True)
        for name in ("RS_2024-01.parquet", "RS_2024-02.parquet"):
            (shared / "parsed/demo/submissions" / name).write_text("stand-in\n")
        (shared / "config/ml/pipeline.yaml").write_text("stand-in: true\n")
        (outside / "submissions").mkdir()
        (shared / "outside-link").symlink_to(outside)

        build(WORKER_IMAGE, REPO_ROOT / "Dockerfile.worker", REPO_ROOT)
        build(CPU_IMAGE, REPO_ROOT / "Dockerfile", REPO_ROOT)
        (standin_context / "ml.py").write_text(STANDIN)
        (standin_context / "Dockerfile").write_text(f"FROM {CPU_IMAGE}\nCOPY ml.py /app/social_data_pipeline/orchestrators/ml.py\n")
        build(STANDIN_IMAGE, standin_context / "Dockerfile", standin_context)

        socket_group = os.stat("/var/run/docker.sock").st_gid
        # The token reaches the worker by name from this process's environment, as `sdp worker add` is to print it.
        env = {**os.environ, "SDP_WORKER_HF_TOKEN": PLANTED_TOKEN}
        docker(
            "run", "--detach", "--name", WORKER_CONTAINER,
            "--user", f"{os.getuid()}:{os.getgid()}", "--group-add", str(socket_group),
            "-v", "/var/run/docker.sock:/var/run/docker.sock",
            "-v", f"{gpu}:{gpu}",
            "-e", f"SDP_WORKER_SHARED_FOLDER={gpu}", "-e", f"SDP_WORKER_NAME={WORKER_NAME}",
            "-e", f"SDP_WORKER_HF_CACHE={gpu / 'hf'}", "-e", "SDP_WORKER_HF_TOKEN",
            "-e", "SDP_WORKER_POLL_SECONDS=0.5",
            "-e", f"SDP_WORKER_TEST_IMAGE={STANDIN_IMAGE}", "-e", "SDP_WORKER_TEST_NO_GPUS=1",
            WORKER_IMAGE, protocol.worker_folder(gpu, WORKER_NAME),
            env=env,
        )

        print("1. heartbeat")
        age, heartbeat = wait_for("the first heartbeat", lambda: protocol.read_heartbeat(folder)[0] is not None and heartbeat_age(folder), 30)
        check(age < 2 * protocol.HEARTBEAT_SECONDS, f"the heartbeat is fresh ({age:.0f} s old)")
        check(heartbeat["worker"] == WORKER_NAME and heartbeat["sdp_version"] == SDP_VERSION, "it names the worker and its version")
        check((heartbeat["image"], heartbeat["image_tag"], heartbeat["run"]) == (protocol.IMAGE_BUILT, STANDIN_IMAGE, None), "the stand-in image is built and no run is in hand")

        print("2. a run that ends")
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

        print("3. a cancelled run")
        run_id = protocol.new_run_id()
        run_ids.append(run_id)
        protocol.write_task(folder, task(run_id, classifier="slow"))
        wait_for("the slow run's output", lambda: "standin: working 2" in log_text(folder, run_id), 60)
        protocol.write_cancel(folder, run_id)
        cancelled_at = time.monotonic()
        seen, state = follow_states(folder, run_id, 60)
        took = time.monotonic() - cancelled_at
        check(state["state"] == protocol.STATE_CANCELLED and state["exit_code"] == 3, f"it ended as cancelled with exit code 3 (states seen: {seen})")
        check(took < 15, f"within a few seconds ({took:.1f} s)")
        check("standin: interrupted" in log_text(folder, run_id), "the stage saw the interrupt")
        check(wait_for("the container's removal", lambda: run_containers(run_id) == [] or None, 15), "its container is gone")

        print("4. refusals")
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

        print("5. the token and the heartbeat")
        files = [p for p in shared.rglob("*") if p.is_file() and not p.is_symlink()]
        check(not [p for p in files if PLANTED_TOKEN.encode() in p.read_bytes()], f"the token is in none of the {len(files)} files of the shared folder")
        args = docker("inspect", "--format", "{{json .Path}} {{json .Args}}", WORKER_CONTAINER).stdout
        check(PLANTED_TOKEN not in args, "nor in the worker container's argument list")
        age, heartbeat = heartbeat_age(folder)
        check(age is not None and age < 2 * protocol.HEARTBEAT_SECONDS and heartbeat["run"] is None, f"the heartbeat is still fresh ({age:.0f} s old) and no run is in hand")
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
        for image in (STANDIN_IMAGE, CPU_IMAGE, WORKER_IMAGE):
            docker("rmi", image, check_exit=False)
        # The stand-in wrote its outputs as root with umask 0000, so this user can remove them.
        if gpu.is_symlink():
            gpu.unlink()
        for path in (paths, outside, standin_context):
            shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
