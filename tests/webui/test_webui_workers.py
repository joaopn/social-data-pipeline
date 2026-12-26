"""The GPU workers in the web UI: the Services page's rows from the real `worker.list` answer, "Run on" in the `ml` run form, and a classifier step labelled with the worker its run is on."""

from __future__ import annotations

import html
import json
import re
from types import SimpleNamespace

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import PASSWORD, RUN_ID, a_run, a_worker, choose, confirm, form_token, log_in, pending_path, run_list, source_settings, source_status, worker_list

from social_data_pipeline.control.broker import Broker
from social_data_pipeline.webui import actions


@pytest.fixture
def client(make_app, make_client):
    made = make_client(make_app(action_wait_seconds=0.5))
    assert log_in(made).status_code == 303
    return made


def test_the_real_getters_answer_as_the_broker_wraps_it_draws_the_workers(client, broker, tmp_path, monkeypatch):
    """Bug class: a parser and the stand-in agreeing on a shape the broker never sends (B102): the real `get_worker_list` wrapped by the broker's `_getter_reply`, read without a ping, must draw both rows "checking…" with Remove and their start lines with Copy; read with a ping, the state part must draw one worker responding with its recorded run linked and one not responding with the reason."""
    import functools
    import threading

    import sdp
    from social_data_pipeline.worker import dispatch, protocol

    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    monkeypatch.setattr(dispatch, "ping_workers", functools.partial(dispatch.ping_workers, wait_seconds=1.0))
    shared = tmp_path / "shared"
    shared.mkdir()
    dispatch.write_workers(tmp_path, {name: {"shared_folder": str(shared), "added": protocol.now()} for name in ("gpu-01", "gpu-02")})
    for name in ("gpu-01", "gpu-02"):
        protocol.make_worker_folders(protocol.worker_folder(str(shared), name))

    def wrapped(**fields):
        child = SimpleNamespace(stdout=json.dumps(sdp.get_worker_list(**fields)).encode(), stderr=b"", trimmed={})
        reply = Broker._getter_reply(None, "exited", 0, child)
        assert reply["ok"] is True
        return reply["result"]

    broker.answers["worker.list"] = wrapped(ping=False)
    page = client.get("/services").text
    assert "could not be read" not in page and "did not have the expected shape" not in page
    assert page.count("checking…") == 2 and 'hx-get="/workers/state" hx-trigger="load"' in page
    assert page.count('value="worker.remove"') == 2 and 'value="worker.add"' in page
    assert page.count('data-copy="start-') == 2 and f"python sdp.py worker start gpu-02 --shared-folder {shared}</code>" in page

    folder = protocol.worker_folder(str(shared), "gpu-01")

    def answer():
        for _ in range(100):
            ping, _ = protocol.read_ping(folder)
            if ping is not None:
                protocol.write_pong(folder, protocol.make_pong(token=ping["token"], sdp_version=dispatch.SDP_VERSION, image=protocol.IMAGE_BUILT, image_tag="sdp-gpu:test", run=RUN_ID))
                return
            threading.Event().wait(0.02)

    thread = threading.Thread(target=answer)
    thread.start()
    pinged = wrapped(ping=True)
    thread.join(5)
    broker.answers["worker.list"] = pinged
    broker.answers["run.list"] = run_list(a_run(profile="ml", flags={"worker": "gpu-01"}))
    part = client.get("/workers/state", headers={"hx-request": "true"}).text
    assert part.count('hx-swap-oob="true"') == 4 and "checking…" not in part
    assert re.search(rf'runs <a href="/runs/{RUN_ID}"[^>]*>ml on demo</a>', part) and "sdp-gpu:test" in part
    assert part.count("not responding") == 1 and "no answer within 1.0 s: is the worker started on the GPU machine?" in part
    assert [request["fields"] for request in broker.requests if request["verb"] == "worker.list"][-1] == {"ping": True}


def asked_for_workers(broker):
    return [request["fields"] for request in broker.requests if request["verb"] == "worker.list"]


def test_a_check_pings_and_redraws_the_named_worker_only(client, broker):
    """Bug class: a row's Check that pings every worker (up to 10 s for each view of one that does not answer), or whose answer changes another row."""
    workers = (a_worker(), a_worker(name="gpu-02"))
    broker.answers["worker.list"] = lambda fields: worker_list(*(worker for worker in workers if fields.get("name", worker["name"]) == worker["name"]))
    assert 'hx-get="/workers/state?name=gpu-02"' in client.get("/services").text

    part = client.get("/workers/state?name=gpu-02", headers={"hx-request": "true"}).text
    assert asked_for_workers(broker)[-1] == {"ping": True, "name": "gpu-02"}
    assert set(re.findall(r'id="(w[sd]-\w+)"', part)) == {f"ws-{b'gpu-02'.hex()}", f"wd-{b'gpu-02'.hex()}"} and "responding" in part


def test_after_a_check_the_next_view_asks_every_worker_again(client, broker):
    """Bug class: the answer kept from before a check drawn again on the next view of Services, so a worker that the check found is "not responding" once more (B157)."""
    broker.answers["worker.list"] = worker_list(a_worker(responding=False, problem="it did not answer"))
    assert "not responding" in client.get("/workers/state").text
    broker.answers["worker.list"] = worker_list(a_worker())
    client.get("/workers/state?name=gpu-01")

    part = client.get("/workers/state").text
    assert asked_for_workers(broker) == [{"ping": True}, {"ping": True, "name": "gpu-01"}, {"ping": True}]
    assert "not responding" not in part and "responding" in part


def test_the_ml_form_posts_its_worker_and_never_a_rebuild_with_it(client, broker):
    """Bug class: "Run on" offered on another profile's form or not sent with `run.start` (the run then starts on this machine), or a rebuild sent together with a worker, which the broker refuses after the operator confirmed."""
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=["parse", "ml"])
    broker.answers["worker.list"] = worker_list(a_worker())
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=["parse", "ml"])
    forms = {profile: client.get(f"/sources/demo?step={profile}").text for profile in ("parse", "ml")}
    assert '<select name="worker">' in forms["ml"] and '<option value="gpu-01">' in forms["ml"] and 'name="worker"' not in forms["parse"]
    # The source page never waits on a ping: its "Run on" needs the names only.
    assert [request["fields"] for request in broker.requests if request["verb"] == "worker.list"] == [{"ping": False}]
    token = form_token(client)

    refused = choose(client, "run.start", token, profile="ml", source="demo", worker="gpu-01", build="yes")
    assert refused.status_code == 400 and "Rebuild the image first" in refused.text
    path = pending_path(choose(client, "run.start", token, profile="ml", source="demo", worker="gpu-01"))
    assert "python sdp.py run ml --source=demo --worker=gpu-01" in client.get(path).text
    assert confirm(client, path, token).status_code == 303
    assert [request["fields"] for request in broker.requests if request["verb"] == "run.start"] == [{"profile": "ml", "source": "demo", "worker": "gpu-01"}]


def test_the_confirm_page_of_adding_a_worker_draws_its_text_as_bullets(client):
    """Bug class: a list of short items drawn as one run-on sentence (or as a Python tuple's text) on the confirm page."""
    path = pending_path(choose(client, "worker.add", form_token(client), name="gpu-01", shared_folder="/mnt/shared/sdp", gpus="0, 1"))
    page = client.get(path).text
    bullets = re.search(r'<ul class="notice bullets">(.*?)</ul>', page, re.S)[1]
    assert [html.unescape(item) for item in re.findall(r"<li>(.*?)</li>", bullets)] == list(actions.worker_add_sentence({"name": "gpu-01", "shared_folder": "/mnt/shared/sdp", "gpus": [0, 1]})) and "(&#39;" not in page
    assert "<li>GPU machine&#39;s path to the share: /mnt/shared/sdp.</li>" in bullets and "<li>GPUs: 0, 1.</li>" in bullets


@pytest.mark.parametrize("verb", ["worker.add", "worker.remove"])
def test_the_result_page_of_a_worker_added_or_removed_shows_only_its_heading_the_command_to_copy_and_done(client, broker, verb):
    """Bug class: the result of adding or removing a worker buried under the action's name, the terminal command and the raw output, with no way to copy the finished command and no way back to the workers (the maintainer: the user should only copy and paste)."""
    line = "python sdp.py worker start gpu-01 --shared-folder '/mnt/gpu share/sdp'"
    output = {
        "worker.add": f"\n  Worker gpu-01 added: its folder is /mnt/shared/sdp/.sdp-workers/gpu-01.\n  On the GPU machine, in a clone of SDP 3.1.0, run:\n\n    {line}\n\n",
        "worker.remove": "\n  Worker gpu-01 removed (its folder in /mnt/shared/sdp too).\n  On the GPU machine, stop and remove its container: python sdp.py worker stop gpu-01\n\n",
    }[verb]
    broker.answers[verb] = {"exit_code": 0, "output": output, "errors": ""}
    token = form_token(client)
    fields = {"name": "gpu-01", "shared_folder": "/mnt/shared/sdp", "gpus": "0"} if verb == "worker.add" else {"name": "gpu-01"}
    path = pending_path(choose(client, verb, token, **fields))
    done = confirm(client, path, token, PASSWORD)
    page = client.get(done.headers["location"]).text
    card = re.search(r'<section class="card dialog"[^>]*>(.*?)</section>\s*</main>', page, re.S)[1]
    texts = [text.strip() for text in re.split(r"<[^>]+>", card) if text.strip()]

    if verb == "worker.add":
        assert texts == ["Worker gpu-01 added", "On the GPU machine, run:", "python sdp.py worker start gpu-01 --shared-folder &#39;/mnt/gpu share/sdp&#39;", "Copy", "Done"]
        assert '<code id="start-line">python sdp.py worker start gpu-01 --shared-folder &#39;/mnt/gpu share/sdp&#39;</code></pre><button type="button" class="btn sm" data-copy="start-line">Copy</button>' in card
    else:
        assert texts == ["Worker gpu-01 removed", "Done"]
    assert '<a class="btn primary right" href="/services">Done</a>' in card


def test_a_classifier_step_names_the_worker_its_running_run_is_on(client, broker):
    """Bug class: a classifier run sent to a GPU worker drawn as if it ran on this machine, or the worker's name put on a step its run does not run."""
    profiles = ["parse", "ml"]
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=profiles, ml_classifiers=["toxic_roberta", "go_emotions"])
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=profiles)
    broker.answers["run.list"] = run_list(a_run(profile="ml", source="demo", flags={"classifier": "toxic_roberta", "worker": "gpu-01"}))

    page = client.get("/sources/demo").text

    nodes = dict(re.findall(r'step=ml\.(\w+)"[^>]*>(.*?)</a>', page, re.S))
    assert "toxic_roberta: running on the GPU worker gpu-01" in nodes["toxic_roberta"] and "gpu-01" not in nodes["go_emotions"]
    assert "<dt>Runs on</dt><dd>GPU worker gpu-01</dd>" in page and "gpu-01</dd>" not in client.get("/sources/demo?step=ml.go_emotions").text
