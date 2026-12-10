"""The GPU worker: its container matches the ml-gpu service, it refuses tasks it must not run, and the protocol's readers refuse damaged or hostile files instead of raising."""

import json
import os
from pathlib import Path

import pytest
import yaml

from social_data_pipeline.worker import container, protocol, run

REPO_ROOT = Path(__file__).resolve().parents[2]
RUN_ID = "r20261209T120000-abc123"


def _task(**changes):
    task = protocol.make_task(sdp_version=run.SDP_VERSION, run_id=RUN_ID, source="demo", classifier="toxic_roberta", file_filter="RS_2024-*", parsed="parsed/demo", output="output/demo", config="config")
    return {**task, **changes}


def _option_values(args, option):
    return [args[i + 1] for i, arg in enumerate(args) if arg == option]


def test_container_matches_the_ml_gpu_service():
    """Bug class: the worker's container drifts from what `sdp run ml` runs (an env name, a mount mode, ipc, GPUs or the command)."""
    service = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text())["services"]["ml-gpu"]
    args = container.run_args(_task(), image="sdp-gpu:test", parsed="/s/parsed/demo", output="/s/output/demo", config="/s/config", hf_cache="/hf")
    image_at = args.index("sdp-gpu:test")
    assert tuple(args[image_at + 1:]) == tuple(service["command"])
    assert _option_values(args, "--ipc") == [service["ipc"]]
    devices = service["deploy"]["resources"]["reservations"]["devices"]
    assert devices == [{"driver": "nvidia", "count": "all", "capabilities": ["gpu"]}]
    assert _option_values(args, "--gpus") == ["all"]
    assert "--gpus" not in container.run_args(_task(), image="x", parsed="/a", output="/b", config="/c", hf_cache="/d", gpus=False)

    compose_env = [item.split("=", 1) for item in service["environment"]]
    worker_env = [item.split("=", 1) for item in _option_values(args, "--env")]
    assert [pair[0] for pair in worker_env] == [pair[0] for pair in compose_env]
    fixed = {name: value for name, value in compose_env if not value.startswith("${")}
    assert fixed == {name: rest[0] for name, *rest in worker_env if name in fixed}
    worker = dict(pair for pair in worker_env if len(pair) == 2)
    assert (worker["SOURCE"], worker["CLASSIFIER"], worker["FILE_FILTER"]) == ("demo", "toxic_roberta", "RS_2024-*")
    # The token goes by name only; its value is in the docker process's environment.
    assert ["HF_TOKEN"] in worker_env

    compose_mounts = {}
    for volume in service["volumes"]:
        # The source may hold a ":-" default, so the target and the mode are read from the right.
        read_only = volume.endswith(":ro")
        compose_mounts[volume.removesuffix(":ro").rsplit(":", 1)[1]] = read_only
    worker_mounts = {}
    for value in _option_values(args, "--mount"):
        fields = dict(field.partition("=")[::2] for field in value.split(","))
        assert fields["type"] == "bind"
        worker_mounts[fields["target"]] = "readonly" in fields
    assert worker_mounts == compose_mounts
    assert _option_values(args, "--label") == [f"sdp.worker.run={RUN_ID}"]


def test_worker_refuses_what_it_must_not_run(tmp_path):
    """Bug class: the worker mounting the task's relative paths somewhere other than below its own path of the shared folder; or a task (written by anyone who can write the shared folder) that makes it mount a folder outside the shared folder (through '..', an absolute path or a link inside pointing out) or run another version or a name of the wrong shape."""
    shared = tmp_path / "shared"
    for name in ("parsed/demo", "output/demo", "config"):
        (shared / name).mkdir(parents=True)
    (tmp_path / "outside").mkdir()
    (shared / "link").symlink_to(tmp_path / "outside")
    good = _task()

    def why(**changes):
        return run.check_task({**good, **changes}, shared_root=str(shared), sdp_version=run.SDP_VERSION)[1]

    folders, refusal = run.check_task(good, shared_root=str(shared), sdp_version=run.SDP_VERSION)
    assert refusal is None and folders == {key: os.path.realpath(shared / name) for key, name in (("parsed", "parsed/demo"), ("output", "output/demo"), ("config", "config"))}
    assert "is not inside the shared folder" in why(output=str(tmp_path / "outside"))
    assert "is not inside the shared folder" in why(parsed="link")
    assert "is not inside the shared folder" in why(config="config/../..")
    assert "is not inside the shared folder" in why(output="../outside")
    assert "is not inside the shared folder" in why(config=".")
    assert "does not exist" in why(output="output/missing")
    assert "this worker runs SDP" in why(sdp_version="0.0.1")
    assert why(source="../demo") and why(source="a\u2028b")
    assert why(classifier="-rm") and why(file_filter="a/b")
    with pytest.raises(ValueError):
        container.run_args(good, image="x", parsed="/s/a,readonly=false", output="/b", config="/c", hf_cache="/d")


def test_readers_refuse_damaged_or_hostile_files(tmp_path):
    """Bug class: a half-written, oversized or planted file makes a reader raise, block or accept a value of the wrong shape."""
    folder = str(tmp_path)
    os.makedirs(os.path.join(folder, "tasks"))
    os.makedirs(protocol.run_folder(folder, RUN_ID))
    path = protocol.task_path(folder, RUN_ID)

    protocol.write_task(folder, _task())
    assert protocol.read_task(folder, RUN_ID) == (_task(), None)
    assert protocol.pending_task_ids(folder) == [RUN_ID]

    whole = Path(path).read_bytes()
    for content in (
        whole[: len(whole) // 2],
        b"",
        b"[1, 2]",
        b'{"protocol": 3, "protocol": 3}',
        whole.replace(b'"protocol": 3', b'"protocol": NaN'),
        whole.replace(b'"protocol": 3', b'"protocol": true'),
        whole.replace(b'"protocol": 3', b'"protocol": 4'),
        json.dumps({**_task(), "extra": 1}).encode(),
        json.dumps(_task(run_id="r20261209T120000-ffffff")).encode(),
        json.dumps(_task(parsed="/s/parsed/demo")).encode(),
        json.dumps(_task(output="../output/demo")).encode(),
        json.dumps(_task(config="runs//config")).encode(),
        json.dumps(_task(config="./config")).encode(),
        json.dumps(_task(source=["demo"])).encode(),
        b"\xff\xfe{}",
        b"[" * 100000,
        b" " * (protocol.TASK_MAX_BYTES + 1),
    ):
        Path(path).write_bytes(content)
        task, why = protocol.read_task(folder, RUN_ID)
        assert task is None and why, content[:40]

    Path(path).write_bytes(whole.replace(b'"protocol": 3', b'"protocol": 2'))
    assert "run the same SDP version on both machines" in protocol.read_task(folder, RUN_ID)[1]

    os.unlink(path)
    assert protocol.read_task(folder, RUN_ID) == (None, protocol.NOT_FOUND)
    os.symlink(os.path.join(folder, "elsewhere.json"), path)
    assert protocol.read_task(folder, RUN_ID) == (None, protocol.NOT_USABLE)
    os.unlink(path)
    os.mkfifo(path)
    assert protocol.read_task(folder, RUN_ID) == (None, protocol.NOT_USABLE)

    state = protocol.make_state(run_id=RUN_ID, state=protocol.STATE_ENDED, taken=protocol.now(), exit_code=0)
    protocol.write_state(folder, state)
    assert protocol.read_state(folder, RUN_ID) == (state, None)
    assert protocol.pending_task_ids(folder) == []
    for bad in ({**state, "exit_code": None}, {**state, "reason": "x"}, {**state, "state": "running"}, {**state, "time": "yesterday"}):
        Path(protocol.state_path(folder, RUN_ID)).write_text(json.dumps(bad))
        assert protocol.read_state(folder, RUN_ID)[0] is None
    with pytest.raises(ValueError):
        protocol.write_state(folder, {**state, "exit_code": None})
    assert not [name for name in os.listdir(protocol.run_folder(folder, RUN_ID)) if name.endswith(".tmp")]


def _write_every_shared_file(folder):
    os.makedirs(os.path.join(folder, "tasks"))
    protocol.write_task(folder, _task())
    protocol.write_ping(folder, protocol.make_ping())
    protocol.write_pong(folder, protocol.make_pong(token=protocol.make_ping()["token"], sdp_version=run.SDP_VERSION, image=protocol.IMAGE_BUILT, image_tag="sdp-gpu:test", run=None))
    protocol.write_state(folder, protocol.make_state(run_id=RUN_ID, state=protocol.STATE_ENDED, taken=protocol.now(), exit_code=0))
    fd = protocol.open_log(folder, RUN_ID)
    protocol.append_log(fd, "a line\n")
    os.close(fd)
    return {
        protocol.task_path(folder, RUN_ID): lambda: protocol.read_task(folder, RUN_ID),
        protocol.ping_path(folder): lambda: protocol.read_ping(folder),
        protocol.pong_path(folder): lambda: protocol.read_pong(folder),
        protocol.state_path(folder, RUN_ID): lambda: protocol.read_state(folder, RUN_ID),
        protocol.log_path(folder, RUN_ID): lambda: protocol.read_log(folder, RUN_ID, 0, 100),
    }


def test_readers_list_the_folder_before_opening(tmp_path, monkeypatch):
    """Bug class (B112): an SMB client keeps serving the old file under a name another machine renamed a new one over, until its folder is listed; a reader that opens without listing never sees a new ping, pong or state."""
    folder = str(tmp_path)
    readers = _write_every_shared_file(folder)
    calls = []
    real_listdir, real_open = os.listdir, os.open
    monkeypatch.setattr(os, "listdir", lambda path: calls.append(("list", path)) or real_listdir(path))
    monkeypatch.setattr(os, "open", lambda path, *args, **kwargs: calls.append(("open", path)) or real_open(path, *args, **kwargs))
    for path, read in readers.items():
        calls.clear()
        assert read()[1] is None, path
        assert calls[:2] == [("list", os.path.dirname(path)), ("open", path)], path


def test_readers_answer_as_usual_when_the_listing_fails(tmp_path, monkeypatch):
    """Bug class: a failed listing of the folder raises out of a reader, or hides the reader's own answer."""
    folder = str(tmp_path)
    readers = _write_every_shared_file(folder)

    def refuse(_path):
        raise PermissionError("denied")

    monkeypatch.setattr(os, "listdir", refuse)
    for path, read in readers.items():
        assert read()[1] is None, path
        os.unlink(path)
        assert read() == (None, protocol.NOT_FOUND), path


def test_the_gpu_image_is_built_at_the_first_task_after_the_worker_starts_and_not_again(tmp_path, monkeypatch):
    """Bug class: the worker building `sdp-gpu:<version>` only when it is missing, so updated classifier code never reaches the GPU machine at the same version, or building it again at every task."""
    folder = tmp_path / ".sdp-workers" / "gpu"
    folder.mkdir(parents=True)
    settings = run.Settings(shared_root=str(tmp_path), name="gpu", folder=str(folder), hf_cache="/hf", hf_token="", poll_seconds=2.0, test_image=None, gpus=True)
    monkeypatch.setattr(run, "_docker", lambda args, **kwargs: run.subprocess.CompletedProcess(args, 0, stdout=b"sha256:x", stderr=b""))
    builds = []

    class Built:
        returncode = 0

        def __init__(self, args, **kwargs):
            builds.append(args[:2])

        def poll(self):
            return 0

    monkeypatch.setattr(run.subprocess, "Popen", Built)
    worker = run.Worker(settings, stop=None)
    log = os.open(tmp_path / "log", os.O_WRONLY | os.O_CREAT)
    try:
        assert worker.ensure_image(RUN_ID, protocol.now(), log)
        assert worker.ensure_image(RUN_ID, protocol.now(), log)
    finally:
        os.close(log)
    assert builds == [["docker", "build"]]
