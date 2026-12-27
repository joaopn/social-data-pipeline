#!/usr/bin/env python3
"""A check of sending classifier runs to a GPU worker from a deployment, against a real Docker, run by hand: `python tests/e2e/manual/check_worker_dispatch.py` (the same needs as `check_worker.py` beside it, whose builds, stand-in classifier and helpers it reuses; Linux only: it reads `/proc`).

It is not collected by pytest. It builds a throwaway deployment in a temp folder (the main machine: a copy of the CLI, the package and the base configuration, and a source `demo` whose parsed and output folders are inside a throwaway shared folder), adds a worker with `sdp worker add`, starts it with `python sdp.py worker start` from a second throwaway copy standing in for a clone on the GPU machine (`check_worker.gpu_clone`), with the stand-in image and no GPUs set in that command's environment and the shared folder at another path than the deployment's (a symlink to it, standing in for the GPU machine's own mount point), and then drives everything through the CLI and `control.runs.start_run`. What it shows:

1. `sdp worker add` (with `--gpu-shared-folder`, the GPU copy's path of the share) makes the worker's folder and prints exactly the finished line to run on the GPU machine, with that machine's path of the share; `worker start` on the GPU copy starts the worker; `sdp worker list` shows it responding, at this version, with the stand-in image built.
2. `sdp run ml --worker` writes a task whose paths are relative to the shared folder and follows the run to its end: exit code 0, the worker's and the stand-in's lines in its output, every parsed file classified, and the snapshot in the run's folder holds only the ml configuration and the source's two files.
3. A source whose parsed folder is outside the shared folder is refused before anything is written (no task, no snapshot); `--worker` on another profile is refused; `--worker` with a name not added here says runs start on the main machine.
4. Ctrl-C (SIGINT) on a terminal run with the slow classifier: the run is cancelled on the worker, the command exits with 130 and the container is gone.
5. A recorded run started with `start_run` and `worker` is listed by `sdp runs list` as running with the worker in its flags, its log follows the worker's; `sdp runs cancel` makes the supervisor TERM the follower, which writes the cancel file; the record ends `cancelled`, the log says so, and no container of the run is left on the worker's Docker.
6. `sdp worker remove` is refused while a recorded run on the worker is alive.
7. `worker stop` on the GPU copy during a slow terminal run: `worker list` shows the worker not responding, a new run is refused, and once the run's log has been quiet for `protocol.QUIET_SECONDS` (5 minutes) and a ping goes unanswered the command says so and keeps following; a Ctrl-C then ends it with 130 after the cancel wait.
8. `sdp worker remove` then removes the record and the worker's folder.

Everything it makes is removed in `finally`, also when the check is interrupted: the processes that run in the deployment folder, the worker container and every container labelled with one of the worker's runs, the two images built by throwaway names and `sdp-worker:local` when it was not there before, the temp folders and the symlink; nothing is pruned.
"""

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(HERE))

import check_worker as base  # noqa: E402

from social_data_pipeline import __version__ as SDP_VERSION  # noqa: E402
from social_data_pipeline.worker import protocol  # noqa: E402

WORKER = base.WORKER_NAME
STARTER = "import json, os, sys\nfrom social_data_pipeline.control import errors, runs\ntry:\n    print(runs.start_run(os.getcwd(), json.load(sys.stdin), started_by='check'))\nexcept errors.RunNotStarted as error:\n    print(error.code)\n    sys.exit(3)\n"
check = base.check
wait_for = base.wait_for


class Deployment:
    def __init__(self, shared):
        self.root = Path(tempfile.mkdtemp(prefix="sdp-worker-dispatch-check-")).resolve()
        shutil.copy(REPO_ROOT / "sdp.py", self.root / "sdp.py")
        shutil.copytree(REPO_ROOT / "social_data_pipeline", self.root / "social_data_pipeline", ignore=shutil.ignore_patterns("__pycache__"))
        shutil.copytree(REPO_ROOT / "config", self.root / "config", ignore=shutil.ignore_patterns("sources", "db", "*.local.*"))
        self.env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
        for name, parsed in (("demo", shared / "parsed/demo"), ("far", self.root / "data/parsed/far")):
            folder = self.root / "config/sources" / name
            folder.mkdir(parents=True)
            paths = {"parsed": str(parsed), "output": str(shared / "output" / name)}
            (folder / "platform.yaml").write_text(json.dumps({"data_types": ["submissions"], "file_format": "parquet", "paths": paths}) + "\n")
            (folder / "ml.yaml").write_text("{}\n")
            (folder / "parse.yaml").write_text("{}\n")
            (parsed / "submissions").mkdir(parents=True)
        for name in ("RS_2024-01.parquet", "RS_2024-02.parquet"):
            (shared / "parsed/demo/submissions" / name).write_text("stand-in\n")
        (self.root / ".env").write_text("HF_TOKEN=made-up-deployment-token\n")

    def cli(self, *argv, timeout=300):
        result = subprocess.run([sys.executable, str(self.root / "sdp.py"), *argv], cwd=self.root, env=self.env, capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL)
        return result.returncode, result.stdout + result.stderr

    def popen(self, *argv):
        return subprocess.Popen([sys.executable, str(self.root / "sdp.py"), *argv], cwd=self.root, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, text=True)

    def start(self, fields):
        result = subprocess.run([sys.executable, "-c", STARTER], cwd=self.root, env=self.env, input=json.dumps(fields), capture_output=True, text=True, timeout=120)
        return result.returncode, result.stdout.strip() + result.stderr

    def record(self, run_id):
        return json.loads((self.root / ".sdp/runs" / run_id / "record.json").read_text())

    def log(self, run_id):
        path = self.root / ".sdp/runs" / run_id / "log"
        return path.read_text(errors="replace") if path.exists() else ""

    def kill_processes(self):
        for name in os.listdir("/proc"):
            if name.isdigit() and int(name) != os.getpid():
                try:
                    if os.readlink(f"/proc/{name}/cwd") == str(self.root):
                        os.kill(int(name), signal.SIGKILL)
                except OSError:
                    pass


def newest_task(folder, known):
    ids = [run_id for run_id in protocol.pending_task_ids(folder) + protocol.run_ids_with_state(folder) if run_id not in known]
    return ids[-1] if ids else None


def main():
    # The deployment's path of the shared folder (a real folder) and the worker's (a symlink to it, as if the GPU machine mounted it elsewhere).
    # Both under a private parent folder: in a sticky, world-writable folder such as /tmp the kernel's protected-symlinks rule stops the Docker daemon (root) from following this user's symlink.
    paths = Path(tempfile.mkdtemp(prefix="sdp-worker-dispatch-paths-")).resolve()
    shared = paths / "main"
    shared.mkdir()
    gpu = paths / "gpu"
    gpu.symlink_to(shared)
    standin_context = Path(tempfile.mkdtemp(prefix="sdp-worker-standin-")).resolve()
    deployment = Deployment(shared)
    clone = base.gpu_clone()
    worker_image_was_there = base.image_exists(base.WORKER_IMAGE)
    folder = protocol.worker_folder(shared, WORKER)
    seen = set()
    try:
        base.build(base.CPU_IMAGE, REPO_ROOT / "docker/Dockerfile", REPO_ROOT)
        (standin_context / "ml.py").write_text(base.STANDIN)
        (standin_context / "Dockerfile").write_text(f"FROM {base.CPU_IMAGE}\nCOPY ml.py /app/social_data_pipeline/orchestrators/ml.py\n")
        base.build(base.STANDIN_IMAGE, standin_context / "Dockerfile", standin_context)

        print("1. worker add and list")
        code, out = deployment.cli("worker", "add", WORKER, "--shared-folder", str(shared), "--gpus", "0", "--gpu-shared-folder", str(gpu))
        check(code == 0 and os.path.isdir(os.path.join(folder, protocol.TASKS_FOLDER)), "the worker is added and its folder made")
        line = f"python sdp.py worker start {WORKER} --shared-folder {gpu}"
        check(out.rstrip().endswith(f"On the GPU machine, in a clone of SDP {SDP_VERSION}, run:\n\n    {line}"), f"it ends with the finished line to run on the GPU machine:\n{out}")
        print(f"building {base.WORKER_IMAGE} through worker start (this takes a while the first time)")
        code, out = base.gpu_cli(clone, "worker", "start", WORKER, "--shared-folder", str(gpu), env=base.worker_start_environment())
        check(code == 0 and f"Worker {WORKER} is running." in out, f"worker start on the GPU copy starts it (exit {code}):\n{out[-2000:]}")
        code, out = deployment.cli("worker", "list")
        check(code == 0 and "Contact:       responding" in out and f"{SDP_VERSION} (matches" in out and f"{base.STANDIN_IMAGE} (built)" in out, f"worker list shows it responding, at this version, with the image built:\n{out}")

        print("2. a terminal run that ends")
        code, out = deployment.cli("run", "ml", "--source", "demo", "--worker", WORKER)
        run_id = newest_task(folder, seen)
        seen.add(run_id)
        check(code == 0 and f"ended on the worker {WORKER} with exit code 0" in out, f"it ends with exit code 0 (exit {code})")
        written, _ = protocol.read_task(folder, run_id)
        check((written["parsed"], written["output"], written["config"]) == ("parsed/demo", "output/demo", f".sdp-workers/{WORKER}/runs/{run_id}/config"), "the task's paths are relative to the shared folder")
        check("[sdp-worker] took the run" in out and "standin: profile ml source demo" in out, "its output holds the worker's and the stand-in's lines")
        outputs = sorted(p.name for p in (shared / "output/demo/standin/submissions").iterdir())
        check(outputs == ["RS_2024-01.parquet.out", "RS_2024-02.parquet.out"], "every parsed file has its output")
        snapshot = Path(protocol.config_folder(folder, run_id))
        files = sorted(str(p.relative_to(snapshot)) for p in snapshot.rglob("*") if p.is_file())
        check(files == ["ml/gpu_classifiers.yaml", "ml/pipeline.yaml", "sources/demo/ml.yaml", "sources/demo/platform.yaml"], f"the snapshot holds only the ml configuration: {files}")

        print("3. refusals")
        before = sorted(str(p) for p in shared.rglob("*"))
        code, out = deployment.cli("run", "ml", "--source", "far", "--worker", WORKER)
        check(code != 0 and "is not inside the shared folder" in out, "a source outside the shared folder is refused")
        code, out = deployment.cli("run", "parse", "--source", "demo", "--worker", WORKER)
        check(code != 0 and "applies only to the profile ml" in out, "--worker on another profile is refused")
        code, out = deployment.cli("run", "ml", "--source", "demo", "--worker", "nosuch")
        check(code != 0 and "Runs on a worker are started from the main machine" in out and "worker start nosuch" in out, "--worker with a name not added here says runs start on the main machine")
        check(sorted(str(p) for p in shared.rglob("*")) == before, "nothing was written into the shared folder")

        print("4. Ctrl-C on a terminal run")
        process = deployment.popen("run", "ml", "--source", "demo", "--classifier", "slow", "--worker", WORKER)
        run_id = wait_for("the slow run's task", lambda: newest_task(folder, seen), 30)
        seen.add(run_id)
        wait_for("the slow run's output", lambda: "standin: working 2" in base.log_text(folder, run_id), 60)
        process.send_signal(signal.SIGINT)
        out, _ = process.communicate(timeout=120)
        check(process.returncode == 130 and f"cancelled on the worker {WORKER}" in out, f"the run is cancelled on the worker and the command exits with 130 (exit {process.returncode})")
        check(wait_for("the container's removal", lambda: base.run_containers(run_id) == [] or None, 30), "its container is gone")

        print("5. a recorded run, cancelled")
        code, run_id = deployment.start({"profile": "ml", "source": "demo", "classifier": "slow", "worker": WORKER})
        check(code == 0 and protocol.is_run_id(run_id), f"start_run started it: {run_id}")
        seen.add(run_id)
        wait_for("the recorded run's output", lambda: "standin: working 2" in deployment.log(run_id), 90)
        code, out = deployment.cli("runs", "list", "--json")
        listed = next(run for run in json.loads(out)["runs"] if run["id"] == run_id)
        check((listed["kind"], listed["profile"], listed["state"], listed["flags"].get("worker")) == ("web", "ml", "running", WORKER), f"runs list shows it running with the worker: {listed['state']}")
        code, out = deployment.cli("runs", "logs", run_id)
        check(code == 0 and "standin: working" in out, "runs logs reads the worker's output from the run's log")

        print("6. worker remove while a run is alive")
        code, out = deployment.cli("worker", "remove", WORKER)
        check(code != 0 and f"the run {run_id} on the worker {WORKER} is alive" in out and os.path.isdir(folder), "it is refused and the folder stays")

        code, out = deployment.cli("runs", "cancel", run_id)
        check(code == 0 and "cancel requested" in out, "runs cancel hands the cancel to the supervisor")
        wait_for("the recorded run's end", lambda: deployment.record(run_id)["state"] in ("finished", "cancelled") or None, 150)
        record = deployment.record(run_id)
        log = deployment.log(run_id)
        check(record["state"] == "cancelled" and record["exit_code"] == 130, f"the record ends cancelled with exit code 130: {record['state']}, {record['exit_code']}")
        check(protocol.cancel_requested(folder, run_id) and f"cancelled on the worker {WORKER}" in log and "[run supervisor] cancelled: the process that follows the run on the GPU worker" in log, "the follower wrote the cancel file and the log says how it ended")
        check(protocol.read_state(folder, run_id)[0]["state"] == protocol.STATE_CANCELLED, "the worker reports it cancelled")
        check(wait_for("the container's removal", lambda: base.run_containers(run_id) == [] or None, 30), "no container of the run is left")

        print("7. a silent worker")
        process = deployment.popen("run", "ml", "--source", "demo", "--classifier", "slow", "--worker", WORKER)
        run_id = wait_for("the slow run's task", lambda: newest_task(folder, seen), 30)
        seen.add(run_id)
        wait_for("the slow run's output", lambda: "standin: working 2" in base.log_text(folder, run_id), 60)
        code, out = base.gpu_cli(clone, "worker", "stop", WORKER)
        check(code == 0 and f"Worker {WORKER} stopped" in out, "worker stop on the GPU copy stops the worker")
        code, out = deployment.cli("worker", "list")
        check(code == 0 and "Contact:       not responding (no answer within" in out and f"worker start {WORKER} --shared-folder" in out, f"worker list shows it not responding, with its start line:\n{out}")
        code, out = deployment.cli("run", "ml", "--source", "demo", "--worker", WORKER)
        check(code != 0 and f"the worker {WORKER} does not answer" in out, "a new run is refused")
        print(f"   waiting for the quiet time ({protocol.QUIET_SECONDS} s) and an unanswered ping")
        try:
            out, _ = process.communicate(timeout=protocol.QUIET_SECONDS + protocol.PING_WAIT_SECONDS + 120)
        except subprocess.TimeoutExpired as error:
            out = (error.output or b"").decode() if isinstance(error.output, bytes) else (error.output or "")
        check(process.poll() is None and f"the worker {WORKER} has not answered for {protocol.QUIET_SECONDS} s" in out, f"the command says the worker does not answer and keeps following (exit {process.returncode})")
        process.send_signal(signal.SIGINT)
        out, _ = process.communicate(timeout=protocol.CANCEL_WAIT_SECONDS + 60)
        check(process.returncode == 130, f"a Ctrl-C ends it with 130 after the cancel wait (exit {process.returncode})")

        print("8. worker remove")
        for cid in base.run_containers(run_id):
            base.docker("rm", "--force", cid, check_exit=False)
        code, out = deployment.cli("worker", "remove", WORKER)
        check(code == 0 and not os.path.lexists(folder), "the worker and its folder are removed")
        code, out = deployment.cli("worker", "list")
        check(code == 0 and "No GPU workers" in out, "worker list shows none")
        print("all checks passed")
        return 0
    finally:
        deployment.kill_processes()
        logs = base.docker("logs", base.WORKER_CONTAINER, check_exit=False)
        if logs.returncode == 0:
            print("--- the worker's own output ---")
            print((logs.stdout + logs.stderr).strip()[-4000:])
        base.docker("rm", "--force", base.WORKER_CONTAINER, check_exit=False)
        for run_id in seen | set(protocol.run_ids_with_state(folder)):
            for cid in base.run_containers(run_id):
                base.docker("rm", "--force", cid, check_exit=False)
        for image in (base.STANDIN_IMAGE, base.CPU_IMAGE) + (() if worker_image_was_there else (base.WORKER_IMAGE,)):
            base.docker("rmi", image, check_exit=False)
        # The stand-in wrote its outputs as root with umask 0000, so this user can remove them.
        if gpu.is_symlink():
            gpu.unlink()
        for path in (paths, standin_context, deployment.root, clone):
            shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
