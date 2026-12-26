"""The main deployment's side of a GPU worker: the configuration a run takes with it, the refusal of a source the worker cannot reach, the ping, and the follower that turns the worker's files into an exit code; and the GPU machine's `worker start`."""

import os
import shutil
import subprocess
import threading
from pathlib import Path

import pytest
import yaml

import sdp
from social_data_pipeline.core.config import load_platform_config, load_profile_config
from social_data_pipeline.setup import utils
from social_data_pipeline.worker import dispatch, host, protocol

REPO_ROOT = Path(__file__).resolve().parents[2]
RUN_ID = "r20261209T120000-abc123"


def _config_tree(config, sources):
    """The repository's base configuration (its gitignored sources/ left out) with the given sources: {name: {file name: YAML value}}."""
    shutil.copytree(REPO_ROOT / "config", config, ignore=shutil.ignore_patterns("sources"))
    for name, source_files in sources.items():
        (config / "sources" / name).mkdir(parents=True)
        for file_name, value in source_files.items():
            (config / "sources" / name / file_name).write_text(yaml.safe_dump(value))


def _cli(*argv):
    args = sdp.build_parser().parse_args(list(argv))
    return args.func(args)


def _tree(folder):
    return sorted(str(path.relative_to(folder)) for path in Path(folder).rglob("*"))


def test_the_snapshot_loads_the_same_ml_configuration_as_the_full_tree_with_the_workers_gpus(tmp_path):
    """Bug class: the worker's classifier container reading a configuration other than the one `sdp run ml` reads here (a base file or the source's override left out of the snapshot), or the snapshot carrying more than the ml stage reads (database settings, another source, .env) into the shared folder; or the run using the source's GPU ids instead of the worker's (the override written where the ml stage does not read it), or the source's own ml.yaml changed by a run on a worker."""
    config = tmp_path / "config"
    demo = {
        "platform.yaml": {"file_format": "parquet", "mandatory_fields": ["id", "created_utc"], "data_types": ["submissions"], "paths": {"parsed": "/s/parsed/demo", "output": "/s/output/demo"}},
        "ml.yaml": {"pipeline": {"processing": {"data_types": ["submissions"]}}, "gpu_classifiers": {"batch_size": 7, "gpu_ids": [1]}},
    }
    other = {"platform.yaml": {"file_format": "csv"}, "ml.yaml": {"gpu_classifiers": {"batch_size": 99}}}
    _config_tree(config, {"demo": demo, "other": other})
    (config / "db").mkdir(exist_ok=True)
    (config / "db" / "postgres.yaml").write_text("password: made-up\n")
    (tmp_path / ".env").write_text("HF_TOKEN=made-up\n")
    folder = protocol.worker_folder(tmp_path / "shared", "gpu")

    source_ml = (config / "sources" / "demo" / "ml.yaml").read_bytes()

    snapshot = dispatch.write_snapshot(config, "demo", folder, RUN_ID, [2, 3])

    assert snapshot == protocol.config_folder(folder, RUN_ID)
    full = load_profile_config("ml", str(config), source="demo", quiet=True)
    assert full["batch_size"] == 7 and full["gpu_ids"] == [1]
    assert load_profile_config("ml", snapshot, source="demo", quiet=True) == {**full, "gpu_ids": [2, 3]}
    assert (config / "sources" / "demo" / "ml.yaml").read_bytes() == source_ml
    assert load_platform_config(snapshot, source="demo") == load_platform_config(str(config), source="demo")
    assert _tree(snapshot) == ["ml", "ml/gpu_classifiers.yaml", "ml/pipeline.yaml", "sources", "sources/demo", "sources/demo/ml.yaml", "sources/demo/platform.yaml"]


def test_worker_add_keeps_the_gpu_machines_path_and_prints_the_finished_line_with_it(tmp_path, monkeypatch, capsys):
    """Bug class: the GPU machine's path of the share lost (not recorded, or the start line built from this machine's path or a placeholder the operator must edit), or no default when it is the same on both machines; a record written before the path was kept must still list."""
    shared = tmp_path / "shared"
    shared.mkdir()
    monkeypatch.setattr(sdp, "ROOT", tmp_path)

    assert sdp.do_worker_add(name="gpu", shared_folder=str(shared), gpus=[0], gpu_shared_folder="/mnt/gpu share/sdp/") == 0
    assert sdp.do_worker_add(name="same", shared_folder=str(shared), gpus=[0]) == 0
    printed = [line.strip() for line in capsys.readouterr().out.splitlines() if line.strip()]
    workers = dispatch.read_workers(tmp_path)
    dispatch.write_workers(tmp_path, {**workers, "old": {"shared_folder": str(shared), "added": workers["gpu"]["added"]}})
    listed = {worker["name"]: worker["start_line"] for worker in sdp.get_worker_list(ping=False)["workers"]}

    assert (workers["gpu"]["shared_folder"], workers["gpu"]["gpu_shared_folder"]) == (str(shared), "/mnt/gpu share/sdp")
    assert workers["same"]["gpu_shared_folder"] == str(shared)
    finished = "python sdp.py worker start gpu --shared-folder '/mnt/gpu share/sdp'"
    assert printed[1:3] == [f"On the GPU machine, in a clone of SDP {dispatch.SDP_VERSION}, run:", finished]
    assert listed == {"gpu": finished, "same": f"python sdp.py worker start same --shared-folder {shared}", "old": f"python sdp.py worker start old --shared-folder {shared}"}


def test_the_worker_list_with_a_name_lists_and_pings_that_worker_only(tmp_path, monkeypatch):
    """Bug class: a check of one worker that pings the others too, or an unknown name answered with an empty list instead of a refusal."""
    shared = tmp_path / "shared"
    shared.mkdir()
    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    for name in ("gpu-01", "gpu-02"):
        assert sdp.do_worker_add(name=name, shared_folder=str(shared), gpus=[0]) == 0
    pinged = []
    monkeypatch.setattr(dispatch, "ping_workers", lambda folders: pinged.extend(folders) or {folder: {"responding": False, "why": "no answer"} for folder in folders})

    assert [worker["name"] for worker in sdp.get_worker_list(name="gpu-02")["workers"]] == ["gpu-02"]
    assert pinged == [protocol.worker_folder(str(shared), "gpu-02")]
    with pytest.raises(sdp.ActionError, match="no worker named gpu-03"):
        sdp.get_worker_list(name="gpu-03")


@pytest.mark.parametrize("parsed_is_a_link", [False, True], ids=["folder-outside", "link-inside-to-outside"])
def test_a_run_on_a_worker_is_refused_before_anything_is_written_when_the_source_is_outside_the_shared_folder(tmp_path, monkeypatch, capsys, parsed_is_a_link):
    """Bug class: a task sent for a source the worker cannot reach (its parsed folder outside the shared folder, also through a link inside it that `realpath` resolves outside), which the worker would only refuse later; or a refusal that leaves a snapshot, an output folder or a task behind in the shared folder."""
    root = tmp_path / "project"
    shared = tmp_path / "shared"
    outside = tmp_path / "outside" / "parsed"
    for path in (root, shared, outside):
        path.mkdir(parents=True)
    parsed = outside
    if parsed_is_a_link:
        parsed = shared / "parsed-demo"
        parsed.symlink_to(outside)
    _config_tree(root / "config", {"demo": {"platform.yaml": {"data_types": ["submissions"], "paths": {"parsed": str(parsed), "output": str(shared / "output" / "demo")}}, "ml.yaml": {}}})
    monkeypatch.setattr(sdp, "ROOT", root)
    monkeypatch.setattr(sdp, "CONFIG_DIR", root / "config")
    monkeypatch.setattr(utils, "ROOT", root)
    monkeypatch.setattr(utils, "CONFIG_DIR", root / "config")
    monkeypatch.setattr(utils, "SOURCES_DIR", root / "config" / "sources")
    assert sdp.do_worker_add(name="gpu", shared_folder=str(shared), gpus=[0]) == 0
    before = _tree(shared)

    with pytest.raises(sdp.ActionError) as refused:
        sdp.do_run_start(profile="ml", source="demo", worker="gpu")

    assert "parsed folder" in refused.value.message and f"is not inside the shared folder {shared}" in refused.value.message
    assert _tree(shared) == before
    assert not (shared / "output").exists()


def test_a_run_on_a_worker_writes_paths_relative_to_the_shared_folder(tmp_path, monkeypatch, capsys):
    """Bug class: a task carrying this machine's absolute paths (which the GPU machine, mounting the shared folder elsewhere, cannot use)."""
    root = tmp_path / "project"
    shared = tmp_path / "shared"
    (shared / "parsed" / "demo").mkdir(parents=True)
    root.mkdir()
    _config_tree(root / "config", {"demo": {"platform.yaml": {"data_types": ["submissions"], "paths": {"parsed": str(shared / "parsed" / "demo"), "output": str(shared / "output" / "demo")}}, "ml.yaml": {}}})
    for module in (sdp, utils):
        monkeypatch.setattr(module, "ROOT", root)
        monkeypatch.setattr(module, "CONFIG_DIR", root / "config")
    monkeypatch.setattr(utils, "SOURCES_DIR", root / "config" / "sources")
    monkeypatch.setattr(dispatch, "follow", lambda *args, **kwargs: 0)
    pong = protocol.make_pong(token=protocol.make_ping()["token"], sdp_version=dispatch.SDP_VERSION, image=protocol.IMAGE_BUILT, image_tag="sdp-gpu:test", run=None)
    monkeypatch.setattr(dispatch, "ping_workers", lambda folders, **kwargs: {folder: {"responding": True, "pong": pong} for folder in folders})
    assert sdp.do_worker_add(name="gpu", shared_folder=str(shared), gpus=[0]) == 0
    printed = [line.strip() for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert printed[-2:] == [f"On the GPU machine, in a clone of SDP {dispatch.SDP_VERSION}, run:", f"python sdp.py worker start gpu --shared-folder {shared}"]
    folder = protocol.worker_folder(shared, "gpu")

    assert sdp.do_run_start(profile="ml", source="demo", worker="gpu", _run_id=RUN_ID) == 0

    task, why = protocol.read_task(folder, RUN_ID)
    assert why is None
    assert (task["parsed"], task["output"], task["config"]) == ("parsed/demo", "output/demo", f".sdp-workers/gpu/runs/{RUN_ID}/config")


def test_worker_add_without_gpus_and_a_run_on_a_worker_without_gpus_are_refused_before_anything_is_written(tmp_path, monkeypatch, capsys):
    """Bug class: a worker added without its GPUs (the run would fall back to the source's GPU ids, numbered on another machine), a malformed --gpus taken, or a worker recorded before GPUs were a worker setting sent a run with the source's GPU ids instead of being refused."""
    root = tmp_path / "project"
    shared = tmp_path / "shared"
    (shared / "parsed" / "demo").mkdir(parents=True)
    root.mkdir()
    _config_tree(root / "config", {"demo": {"platform.yaml": {"data_types": ["submissions"], "paths": {"parsed": str(shared / "parsed" / "demo"), "output": str(shared / "output" / "demo")}}, "ml.yaml": {}}})
    for module in (sdp, utils):
        monkeypatch.setattr(module, "ROOT", root)
        monkeypatch.setattr(module, "CONFIG_DIR", root / "config")
    monkeypatch.setattr(utils, "SOURCES_DIR", root / "config" / "sources")

    for gpus in ([], ["--gpus", "0,x"], ["--gpus", "0,0"], ["--gpus", "256"], ["--gpus", ",".join(str(gpu) for gpu in range(17))]):
        assert _cli("worker", "add", "gpu", "--shared-folder", str(shared), *gpus) == 1
        assert "give the worker's GPU ids, as nvidia-smi numbers them on the GPU machine: --gpus 0,1" in capsys.readouterr().out
    assert _tree(shared) == ["parsed", "parsed/demo"] and not (root / ".sdp").exists()
    assert _cli("worker", "add", "gpu", "--shared-folder", str(shared), "--gpus", "1, 0") == 0
    assert dispatch.read_workers(root)["gpu"]["gpus"] == [1, 0]

    workers = dispatch.read_workers(root)
    dispatch.write_workers(root, {"gpu": {key: value for key, value in workers["gpu"].items() if key != "gpus"}})
    before = _tree(shared)
    with pytest.raises(sdp.ActionError) as refused:
        sdp.do_run_start(profile="ml", source="demo", worker="gpu")
    assert refused.value.message == "the worker gpu has no GPUs set (it was added before GPUs were a worker setting): remove it and add it again with its GPUs"
    assert _tree(shared) == before


def _write_state(folder, state, **fields):
    protocol.write_state(folder, protocol.make_state(run_id=RUN_ID, state=state, taken=protocol.now(), **fields))


def _write_log(folder, text):
    fd = protocol.open_log(folder, RUN_ID)
    try:
        protocol.append_log(fd, text)
    finally:
        os.close(fd)


# What the worker writes between two looks of the follower, one step per look; "interrupt" is this process being told to stop. Then the exit code and a line the follower must say.
SCENARIOS = {
    "ended": ([lambda f: _write_state(f, protocol.STATE_ACCEPTED), lambda f: (_write_state(f, protocol.STATE_RUNNING, started=protocol.now()), _write_log(f, "classifying RS_2024-01")), lambda f: _write_state(f, protocol.STATE_ENDED, exit_code=3, started=protocol.now())], 3, "with exit code 3"),
    "refused": ([lambda f: _write_state(f, protocol.STATE_REFUSED, reason="the task is for SDP 0.0.0")], 1, "refused the run: the task is for SDP 0.0.0"),
    "failed": ([lambda f: _write_state(f, protocol.STATE_ACCEPTED), lambda f: _write_state(f, protocol.STATE_FAILED, reason="docker run ended with exit code 125")], 1, "failed on the worker gpu: docker run ended with exit code 125"),
    "cancelled": ([lambda f: _write_state(f, protocol.STATE_RUNNING, started=protocol.now()), "interrupt", lambda f: _write_state(f, protocol.STATE_CANCELLED, exit_code=3, started=protocol.now()) if protocol.cancel_requested(f, RUN_ID) else None], 130, "cancelled on the worker gpu"),
}


@pytest.mark.parametrize("scenario", sorted(SCENARIOS))
def test_the_follower_turns_the_worker_states_into_the_exit_code(tmp_path, scenario):
    """Bug class: a run on a worker that ends with the wrong exit code here (a refusal or a failure read as success, a cancel not reported), an interrupt that does not reach the worker as a cancel file, or the worker's log not copied to this side's output."""
    steps, expected_code, expected_line = SCENARIOS[scenario]
    folder = protocol.worker_folder(tmp_path, "gpu")
    protocol.make_worker_folders(folder)
    steps = list(steps)
    interrupts = []
    said, written = [], []

    def next_step(_seconds):
        assert steps, f"the follower did not end after every step (it said: {said})"
        step = steps.pop(0)
        if step == "interrupt":
            interrupts.append(1)
        else:
            step(folder)

    code = dispatch.follow(folder, RUN_ID, name="gpu", write=written.append, say=said.append, signals=lambda: len(interrupts), sleep=next_step)

    assert code == expected_code
    assert any(expected_line in line for line in said), said
    if scenario == "ended":
        assert b"classifying RS_2024-01\n" in b"".join(written)
    assert protocol.cancel_requested(folder, RUN_ID) == (scenario == "cancelled")


class _FakeClock:
    """A monotonic clock that moves only when the code under test sleeps."""

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def test_a_ping_is_answered_by_a_worker_that_writes_the_pong_and_not_by_a_silent_one(tmp_path):
    """Bug class: a worker that never answered read as responding (an old pong from before the ping taken for an answer), or one that answered read as not responding; and the pong's facts not handed back."""
    answering, silent = (protocol.worker_folder(tmp_path, name) for name in ("gpu", "quiet"))
    for folder in (answering, silent):
        protocol.make_worker_folders(folder)
    old = protocol.make_pong(token=protocol.make_ping()["token"], sdp_version="0.0.1", image=protocol.IMAGE_MISSING, image_tag="sdp-gpu:old", run=None)
    protocol.write_pong(silent, old)
    stop = threading.Event()

    def worker():
        while not stop.is_set():
            ping, _ = protocol.read_ping(answering)
            if ping is not None:
                protocol.write_pong(answering, protocol.make_pong(token=ping["token"], sdp_version=dispatch.SDP_VERSION, image=protocol.IMAGE_BUILT, image_tag="sdp-gpu:test", run=RUN_ID))
                return
            stop.wait(0.05)

    thread = threading.Thread(target=worker)
    thread.start()
    try:
        answers = dispatch.ping_workers([answering, silent], wait_seconds=1.5)
    finally:
        stop.set()
        thread.join(5)

    assert answers[answering]["responding"] is True
    assert (answers[answering]["pong"]["run"], answers[answering]["pong"]["token"]) == (RUN_ID, protocol.read_ping(answering)[0]["token"])
    assert answers[silent] == {"responding": False, "why": "no answer within 1.5 s: is the worker started on the GPU machine?"}
    assert dispatch.ping_refusal("quiet", answers[silent], "/mnt/shared").startswith("the worker quiet does not answer")


def test_the_follower_keeps_following_a_run_whose_worker_does_not_answer_until_it_reports_the_end(tmp_path):
    """Bug class: a follower that gives up on a run the worker still has in hand (the run recorded as ended here while it goes on there), or one that repeats its line at every unanswered ping."""
    folder = protocol.worker_folder(tmp_path, "gpu")
    protocol.make_worker_folders(folder)
    _write_state(folder, protocol.STATE_RUNNING, started=protocol.now())
    clock = _FakeClock()
    said = []
    silent_line = f"the worker gpu has not answered for {protocol.QUIET_SECONDS} s"

    def sleep(seconds):
        clock.sleep(seconds)
        # Two quiet periods with an unanswered ping each, then the worker reports the end.
        if clock.now - 1000.0 > 2 * (protocol.QUIET_SECONDS + protocol.PING_WAIT_SECONDS) + 10 and protocol.read_state(folder, RUN_ID)[0]["state"] == protocol.STATE_RUNNING:
            _write_state(folder, protocol.STATE_ENDED, exit_code=4, started=protocol.now())

    code = dispatch.follow(folder, RUN_ID, name="gpu", write=lambda data: None, say=said.append, signals=lambda: 0, clock=clock, sleep=sleep, poll_seconds=1.0)

    assert code == 4
    assert [line for line in said if line.startswith(silent_line)] == [said[1]], said
    assert said[-1] == "the run ended on the worker gpu with exit code 4"


def test_the_log_copy_stops_at_bytes_not_written_yet_and_reads_them_again(tmp_path):
    """Bug class: lines of the worker's log missing here because a network share showed the log's new size before its bytes (read as NUL bytes) and the follower moved past them."""
    folder = protocol.worker_folder(tmp_path, "gpu")
    protocol.make_worker_folders(folder)
    os.makedirs(protocol.run_folder(folder, RUN_ID), exist_ok=True)
    log = Path(protocol.log_path(folder, RUN_ID))
    log.write_bytes(b"first\n" + b"\x00" * 7)
    written = []

    offset = dispatch._copy_log(folder, RUN_ID, 0, written.append)

    assert (offset, b"".join(written)) == (6, b"first\n")
    log.write_bytes(b"first\nsecond\n")
    assert dispatch._copy_log(folder, RUN_ID, offset, written.append) == 13
    assert b"".join(written) == b"first\nsecond\n"


def test_worker_start_refuses_a_worker_not_added_with_one_sentence_naming_the_main_machine(tmp_path, monkeypatch):
    """Bug class: `worker start` starting a container for a worker whose folder the main machine never made (it would refuse inside its container, in a restart loop), or a refusal that does not say where to add the worker."""
    calls = []

    def fake_docker(arguments, **kwargs):
        calls.append(arguments)
        assert arguments[:2] == ["docker", "info"], arguments
        return subprocess.CompletedProcess(arguments, 0, stdout="nvidia runc ", stderr="")

    monkeypatch.setattr(host, "_docker", fake_docker)

    with pytest.raises(host.Refused) as refused:
        host.start(tmp_path, "gpu", str(tmp_path), {})

    assert refused.value.message.startswith(f"The worker gpu is not added yet ({tmp_path}/.sdp-workers/gpu does not exist): add the worker on the main machine first, in its web UI (Management → Workers) or with `python sdp.py worker add gpu")
    assert len(calls) == 1


def test_a_run_on_a_worker_not_added_here_says_runs_start_on_the_main_machine(tmp_path, monkeypatch):
    """Bug class: `run ml --worker` typed on the GPU machine answered with "add it here", which sends the operator to add the worker on the wrong machine."""
    monkeypatch.setattr(sdp, "ROOT", tmp_path)

    with pytest.raises(sdp.ActionError) as refused:
        sdp.do_run_start(profile="ml", source="demo", worker="compute")

    assert "Runs on a worker are started from the main machine (the one with the databases and the web UI), in its web UI (Run on) or with this command there. On the GPU machine, `python sdp.py worker start compute --shared-folder <path>` starts the worker." in refused.value.message


@pytest.mark.parametrize("running_image", ["sha256:old", "sha256:new", "sha256:rebuilt"])
def test_worker_start_replaces_a_running_worker_only_when_its_image_differs(tmp_path, monkeypatch, running_image):
    """Bug class: `worker start` after an update of the clone answering "running already" and leaving the worker on its old code, or replacing a worker that already runs the current image (also when a rebuild of the same tree gave it another image ID and removed the old one)."""
    (tmp_path / ".sdp-workers" / "gpu").mkdir(parents=True)
    socket = tmp_path / "docker.sock"
    socket.touch()
    monkeypatch.setattr(host, "DOCKER_SOCKET", str(socket))
    monkeypatch.setattr(host, "HF_CACHE", str(tmp_path / "hf"))
    built = []
    # Building moves the tag: under the containerd image store the old image is gone afterwards.
    monkeypatch.setattr(host, "_worker_image", lambda root: built.append(True) or "sdp-worker:local")
    container = {"image": running_image}
    calls = []

    def fake_docker(arguments, **kwargs):
        calls.append(arguments[:3])

        def done(stdout="", code=0):
            return subprocess.CompletedProcess(arguments, code, stdout=stdout, stderr="")

        if arguments[:2] == ["docker", "info"]:
            return done("nvidia runc ")
        if arguments[:3] == ["docker", "image", "inspect"]:
            # Layers and configuration by image: a rebuild of the same tree gets another ID with the same content.
            if built and arguments[-1] not in ("sdp-worker:local", "sha256:new"):
                return done(code=1)
            return done({"sdp-worker:local": "content-new", "sha256:new": "content-new", "sha256:rebuilt": "content-new", "sha256:old": "content-old"}[arguments[-1]] + "\n")
        if arguments[:3] == ["docker", "container", "inspect"]:
            if not container:
                return done(code=1)
            return done("running\n" if "{{.State.Status}}" in arguments else container["image"] + "\n")
        if arguments[:2] == ["docker", "stop"]:
            return done()
        if arguments[:2] == ["docker", "rm"]:
            container.clear()
            return done()
        if arguments[:2] == ["docker", "run"]:
            container["image"] = "sha256:new"
            return done("c" * 64)
        raise AssertionError(arguments)

    monkeypatch.setattr(host, "_docker", fake_docker)

    assert host.start(tmp_path, "gpu", str(tmp_path), {}, sleep=lambda seconds: None) == 0

    replaced = [call[:2] for call in calls if call[:2] in (["docker", "stop"], ["docker", "rm"], ["docker", "run"])]
    if running_image == "sha256:old":
        assert replaced == [["docker", "stop"], ["docker", "rm"], ["docker", "run"]]
    else:
        assert replaced == []
    assert container == {"image": "sha256:new" if running_image == "sha256:old" else running_image}
