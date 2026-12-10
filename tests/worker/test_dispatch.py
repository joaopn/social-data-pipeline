"""The main deployment's side of a GPU worker: the configuration a run takes with it, the refusal of a source the worker cannot reach, and the follower that turns the worker's files into an exit code."""

import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

import sdp
from social_data_pipeline.core.config import load_platform_config, load_profile_config
from social_data_pipeline.setup import utils
from social_data_pipeline.worker import dispatch, protocol

REPO_ROOT = Path(__file__).resolve().parents[2]
RUN_ID = "r20261209T120000-abc123"


def _config_tree(config, sources):
    """The repository's base configuration (its gitignored sources/ left out) with the given sources: {name: {file name: YAML value}}."""
    shutil.copytree(REPO_ROOT / "config", config, ignore=shutil.ignore_patterns("sources"))
    for name, source_files in sources.items():
        (config / "sources" / name).mkdir(parents=True)
        for file_name, value in source_files.items():
            (config / "sources" / name / file_name).write_text(yaml.safe_dump(value))


def _tree(folder):
    return sorted(str(path.relative_to(folder)) for path in Path(folder).rglob("*"))


def test_the_snapshot_loads_the_same_ml_configuration_as_the_full_tree(tmp_path):
    """Bug class: the worker's classifier container reading a configuration other than the one `sdp run ml` reads here (a base file or the source's override left out of the snapshot), or the snapshot carrying more than the ml stage reads (database settings, another source, .env) into the shared folder."""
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

    snapshot = dispatch.write_snapshot(config, "demo", folder, RUN_ID)

    assert snapshot == protocol.config_folder(folder, RUN_ID)
    full = load_profile_config("ml", str(config), source="demo", quiet=True)
    assert full["batch_size"] == 7 and full["gpu_ids"] == [1]
    assert load_profile_config("ml", snapshot, source="demo", quiet=True) == full
    assert load_platform_config(snapshot, source="demo") == load_platform_config(str(config), source="demo")
    assert _tree(snapshot) == ["ml", "ml/gpu_classifiers.yaml", "ml/pipeline.yaml", "sources", "sources/demo", "sources/demo/ml.yaml", "sources/demo/platform.yaml"]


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
    assert sdp.do_worker_add(name="gpu", shared_folder=str(shared)) == 0
    folder = protocol.worker_folder(shared, "gpu")
    protocol.write_heartbeat(folder, protocol.make_heartbeat(sdp_version=dispatch.SDP_VERSION, worker="gpu", image=protocol.IMAGE_BUILT, image_tag="sdp-gpu:test", run=None))
    before = _tree(shared)

    with pytest.raises(sdp.ActionError) as refused:
        sdp.do_run_start(profile="ml", source="demo", worker="gpu")

    assert "parsed folder" in refused.value.message and f"is not inside the shared folder {shared}" in refused.value.message
    assert _tree(shared) == before
    assert not (shared / "output").exists()


def test_a_run_on_a_worker_writes_paths_relative_to_the_shared_folder_and_the_lines_ask_for_the_gpu_machine_path(tmp_path, monkeypatch, capsys):
    """Bug class: a task carrying this machine's absolute paths (which the GPU machine, mounting the shared folder elsewhere, cannot use), or printed lines that bind this machine's path on the GPU machine instead of the path set there."""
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
    assert sdp.do_worker_add(name="gpu", shared_folder=str(shared)) == 0
    printed = [line.strip() for line in capsys.readouterr().out.splitlines()]
    shared_line = printed.index(f"SHARED={shared}")
    assert printed[shared_line - 1].startswith("# The path at which this GPU machine mounts the shared folder")
    assert {'-v "$SHARED":"$SHARED" \\', '-e SDP_WORKER_SHARED_FOLDER="$SHARED" \\', '"$SHARED"/.sdp-workers/gpu'} <= set(printed)
    assert not [line for line in printed[shared_line + 1:] if str(shared) in line and not line.startswith("Then")]
    folder = protocol.worker_folder(shared, "gpu")
    protocol.write_heartbeat(folder, protocol.make_heartbeat(sdp_version=dispatch.SDP_VERSION, worker="gpu", image=protocol.IMAGE_BUILT, image_tag="sdp-gpu:test", run=None))

    assert sdp.do_run_start(profile="ml", source="demo", worker="gpu", _run_id=RUN_ID) == 0

    task, why = protocol.read_task(folder, RUN_ID)
    assert why is None
    assert (task["parsed"], task["output"], task["config"]) == ("parsed/demo", "output/demo", f".sdp-workers/gpu/runs/{RUN_ID}/config")


def _write_state(folder, state, **fields):
    protocol.write_state(folder, protocol.make_state(run_id=RUN_ID, state=state, taken=protocol.now(), **fields))


def _write_heartbeat(folder, seconds_ago=0):
    heartbeat = protocol.make_heartbeat(sdp_version=dispatch.SDP_VERSION, worker="gpu", image=protocol.IMAGE_BUILT, image_tag="sdp-gpu:test", run=RUN_ID)
    heartbeat["time"] = (datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")
    protocol.write_heartbeat(folder, heartbeat)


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
    "lost": ([lambda f: _write_state(f, protocol.STATE_RUNNING, started=protocol.now()), lambda f: _write_heartbeat(f, seconds_ago=protocol.HEARTBEAT_STALE_SECONDS + 30)], 1, "lost contact"),
    "cancelled": ([lambda f: _write_state(f, protocol.STATE_RUNNING, started=protocol.now()), "interrupt", lambda f: _write_state(f, protocol.STATE_CANCELLED, exit_code=3, started=protocol.now()) if protocol.cancel_requested(f, RUN_ID) else None], 130, "cancelled on the worker gpu"),
}


@pytest.mark.parametrize("scenario", sorted(SCENARIOS))
def test_the_follower_turns_the_worker_states_into_the_exit_code(tmp_path, scenario):
    """Bug class: a run on a worker that ends with the wrong exit code here (a refusal or a failure read as success, a cancel not reported), a follower that waits for ever on a worker that stopped checking in, an interrupt that does not reach the worker as a cancel file, or the worker's log not copied to this side's output."""
    steps, expected_code, expected_line = SCENARIOS[scenario]
    folder = protocol.worker_folder(tmp_path, "gpu")
    protocol.make_worker_folders(folder)
    _write_heartbeat(folder)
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
