"""The GPU workers in the web UI: the Workers tab from the real `worker.list` answer, "Run on" in the `ml` run form, and a classifier step labelled with the worker its run is on."""

from __future__ import annotations

import json
import re
from types import SimpleNamespace

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import RUN_ID, a_run, a_worker, choose, confirm, form_token, log_in, pending_path, run_list, source_settings, source_status, worker_list

from social_data_pipeline.control.broker import Broker


@pytest.fixture
def client(make_app, make_client):
    made = make_client(make_app(action_wait_seconds=0.5))
    assert log_in(made).status_code == 303
    return made


def test_the_real_getters_answer_as_the_broker_wraps_it_draws_the_workers_tab(client, broker, tmp_path, monkeypatch):
    """Bug class: a parser and the stand-in agreeing on a shape the broker never sends (B102): the real `get_worker_list` wrapped by the broker's `_getter_reply` must draw one worker in contact with its recorded run linked and one that never checked in, each with Remove."""
    import sdp
    from social_data_pipeline.worker import dispatch, protocol

    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    shared = tmp_path / "shared"
    shared.mkdir()
    dispatch.write_workers(tmp_path, {name: {"shared_folder": str(shared), "added": protocol.now()} for name in ("gpu-01", "gpu-02")})
    for name in ("gpu-01", "gpu-02"):
        protocol.make_worker_folders(protocol.worker_folder(str(shared), name))
    protocol.write_heartbeat(protocol.worker_folder(str(shared), "gpu-01"), protocol.make_heartbeat(sdp_version=dispatch.SDP_VERSION, worker="gpu-01", image=protocol.IMAGE_BUILT, image_tag="sdp-gpu:test", run=RUN_ID))
    child = SimpleNamespace(stdout=json.dumps(sdp.get_worker_list()).encode(), stderr=b"", trimmed={})
    reply = Broker._getter_reply(None, "exited", 0, child)
    assert reply["ok"] is True
    broker.answers["worker.list"] = reply["result"]
    broker.answers["run.list"] = run_list(a_run(profile="ml", flags={"worker": "gpu-01"}))

    page = client.get("/workers").text

    assert "could not be read" not in page and "did not have the expected shape" not in page
    assert re.search(r"<dt>Contact</dt><dd>checked in [01] s ago</dd>", page) and "<dt>Contact</dt><dd>never checked in</dd>" in page
    assert f'<a class="mono" href="/runs/{RUN_ID}">{RUN_ID}</a>' in page and "sdp-gpu:test" in page
    assert page.count('value="worker.remove"') == 2 and 'value="worker.add"' in page


def test_the_ml_form_posts_its_worker_and_never_a_rebuild_with_it(client, broker):
    """Bug class: "Run on" offered on another profile's form or not sent with `run.start` (the run then starts on this machine), or a rebuild sent together with a worker, which the broker refuses after the operator confirmed."""
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=["parse", "ml"])
    broker.answers["worker.list"] = worker_list(a_worker())
    page = client.get("/sources/demo").text
    forms = dict(re.findall(r'<div class="runform" id="run-(\w+)">(.*?)</div>', page, re.S))
    assert '<select name="worker">' in forms["ml"] and '<option value="gpu-01">' in forms["ml"] and 'name="worker"' not in forms["parse"]
    token = form_token(client)

    refused = choose(client, "run.start", token, profile="ml", source="demo", worker="gpu-01", build="yes")
    assert refused.status_code == 400 and "Rebuild the image first" in refused.text
    path = pending_path(choose(client, "run.start", token, profile="ml", source="demo", worker="gpu-01"))
    assert "python sdp.py run ml --source=demo --worker=gpu-01" in client.get(path).text
    assert confirm(client, path, token).status_code == 303
    assert [request["fields"] for request in broker.requests if request["verb"] == "run.start"] == [{"profile": "ml", "source": "demo", "worker": "gpu-01"}]


def test_a_classifier_step_names_the_worker_its_running_run_is_on(client, broker):
    """Bug class: a classifier run sent to a GPU worker drawn as if it ran on this machine, or the worker's name put on a step its run does not run."""
    profiles = ["parse", "ml"]
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=profiles, ml_classifiers=["toxic_roberta", "go_emotions"])
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=profiles)
    broker.answers["run.list"] = run_list(a_run(profile="ml", source="demo", flags={"classifier": "toxic_roberta", "worker": "gpu-01"}))

    page = client.get("/sources/demo").text

    nodes = dict(re.findall(r'step=ml\.(\w+)">(.*?)</a>', page, re.S))
    assert '<text class="gchipt worker"' in nodes["toxic_roberta"] and ">gpu-01</text>" in nodes["toxic_roberta"]
    assert "gpu-01" not in nodes["go_emotions"]
