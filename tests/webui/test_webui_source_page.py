"""A source's page: the run form of the selected step's panel, the step the panel shows by itself, and the graph's lines against its boxes."""

from __future__ import annotations

import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import ORIGIN, a_run, a_worker, confirm, form_token, log_in, pending_path, run_list, source_pending, source_progress, source_settings, source_status, worker_list

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.webui import graph

EVERY_PROFILE = ["parse", "lingua", "ml", "postgres_ingest", "postgres_ml", "mongo_ingest", "sr_ingest", "sr_ml"]
# What the operator can type or pick on each profile's form, and what `run.start` then carries besides the profile and the source.
TYPED = {"filter": "RS_*", "build": "yes", "reparse_lingua_files": "yes", "admin_password": "made-up-db-pw", "worker": "gpu-01"}
SENT = {**TYPED, "build": True, "reparse_lingua_files": True}
FORMS = [
    ("parse", "parse", {"filter", "build", "reparse_lingua_files"}, {}),
    ("lingua", "lingua", {"filter", "classifier", "build"}, {}),
    ("ml.go_emotions", "ml", {"filter", "classifier", "build", "worker"}, {"classifier": "go_emotions"}),
    ("postgres_ingest", "postgres_ingest", {"filter", "build", "admin_password"}, {}),
    ("postgres_ml", "postgres_ml", {"filter", "build", "admin_password"}, {}),
    ("mongo_ingest", "mongo_ingest", {"filter", "build", "admin_password"}, {}),
    ("sr_ingest", "sr_ingest", {"build", "admin_password"}, {}),
    ("sr_ml", "sr_ml", {"classifier", "build", "admin_password"}, {}),
]


@pytest.fixture
def client(make_app, make_client):
    made = make_client(make_app(action_wait_seconds=0.5))
    assert log_in(made).status_code == 303
    return made


def run_fields(page, profile):
    """What the browser posts for the untouched Run form of a profile, {name: value}, and the names of all its fields (an unchecked box is in the names alone)."""
    form = next(form for form in re.findall(r'<form method="post" action="/pending"[^>]*>(.*?)</form>', page, re.S) if f'name="profile" value="{profile}"' in form)
    posted, names = {}, set()
    for tag in re.findall(r"<input[^>]*>", form):
        name, value = re.search(r'name="([^"]+)"', tag)[1], re.search(r'value="([^"]*)"', tag)
        names.add(name)
        if 'type="checkbox"' not in tag:
            posted[name] = value[1] if value else ""
    for name, options in re.findall(r'<select name="([^"]+)">(.*?)</select>', form, re.S):
        names.add(name)
        posted[name] = re.search(r'<option value="([^"]*)" selected>', options)[1]
    return posted, names


@pytest.mark.parametrize("step, profile, inputs, preset", FORMS, ids=[form[1] for form in FORMS])
def test_run_posts_the_fields_each_profiles_form_always_posted(client, broker, step, profile, inputs, preset):
    """Bug class: an input lost, renamed or given a value nobody chose when the run forms moved into the step's panel, so a run starts with other flags than the operator asked for."""
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=EVERY_PROFILE, ml_classifiers=["toxic_roberta", "go_emotions"])
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=EVERY_PROFILE)
    broker.answers["worker.list"] = worker_list(a_worker())
    token = form_token(client)
    posted, names = run_fields(client.get(f"/sources/demo?step={step}").text, profile)
    assert names == {"form_token", "action", "profile", "source"} | inputs and posted["action"] == "run.start"
    # A rebuild and a GPU worker are refused together.
    typed = {name: TYPED[name] for name in inputs & set(TYPED) if not (name == "build" and "worker" in inputs)}
    for extra in ({}, typed):
        path = pending_path(client.post("/pending", data={**posted, **extra}, headers={"origin": ORIGIN}))
        assert confirm(client, path, token).status_code == 303
    started = [request["fields"] for request in broker.requests if request["verb"] == "run.start"]
    assert started == [{"profile": profile, "source": "demo", **preset}, {"profile": profile, "source": "demo", **preset, **{name: SENT[name] for name in typed}}]


def test_the_panel_opens_on_the_step_that_needs_attention(client, broker):
    """Bug class: the page opening on a step that is done while another failed or runs, on nothing while a step is still to run, or keeping its own choice over the step of the address."""
    failed, runs, loaded = 1, [a_run(profile="lingua", source="demo")], 2

    def status(fields):
        entry = {"label": "ingest_x", "count": loaded, "latest": "x", "in_progress": None, "failed_count": failed, "last_updated": "x"}
        return source_status(fields["name"], profiles=["parse", "lingua", "mongo_ingest"], ingestion=[{"db_type": "mongo", "has_state_files": True, "entries": [entry]}])

    def stage(name, finished):
        return {"stage": name, "kind": name, "path": "x", "not_readable": None, "data_types": [{"data_type": "x", "exists": True, "not_readable": None, "finished": finished, "being_written": 0, "newest": None}]}

    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=["parse", "lingua", "mongo_ingest"])
    broker.answers["source.status"] = status
    broker.answers["source.progress"] = lambda fields: source_progress(fields["name"], stages=[stage("parse", 3), stage("lingua", 3)])
    broker.answers["source.pending"] = lambda fields: source_pending(fields["name"], steps={"parse": (0, 3), "lingua": (0, 3), "mongo_ingest": (3 - loaded, loaded)})
    broker.answers["run.list"] = lambda fields: run_list(*runs)

    def shown(query=""):
        return re.findall(r'id="step-title">([^<]+)<', client.get("/sources/demo?fresh=1" + query).text)

    assert shown() == ["mongo_ingest"], "the first that failed"
    assert shown("&step=parse") == ["parse"], "the step of the address"
    failed = 0
    assert shown() == ["lingua"], "the first that runs"
    runs = []
    assert shown() == ["mongo_ingest"], "the first that is not done"
    loaded = 3
    assert shown() == [] and "Click a step for its details and to run it." in client.get("/sources/demo").text


def test_a_size_read_without_a_reply_leaves_the_page_and_the_session(client, broker):
    """Bug class: the size's own short time limit counted as the end of the session, so a source with many files logs the operator out."""
    broker.answers["source.size"] = broker_client.BrokerUnreachable(broker_client.NO_REPLY)
    for _ in range(2):
        page = client.get("/sources/reddit")
        assert page.status_code == 200 and "size not read" in page.text
    assert broker.verbs_called().count("source.size") == 1
    assert client.get("/runs").status_code == 200


@pytest.mark.parametrize("prefers_lingua", [True, False])
def test_no_line_of_the_graph_passes_behind_a_box(prefers_lingua):
    """Bug class: a line drawn behind a step it has nothing to do with, which then reads as one of that step's inputs; a source with many classifiers drawn wider instead of taller."""
    few, many = (graph.layout(graph.build({"profiles": ["parse", "lingua", "ml", "sr_ingest", "sr_ml", "mongo_ingest"], "answers": {"ml_classifiers": names, "sr_prefer_lingua": prefers_lingua}})) for names in (["a"], ["a", "b", "c"]))
    assert many["width"] == few["width"] and many["height"] > few["height"]
    for drawn in (few, many):
        for edge in drawn["edges"]:
            x1, y1, _, _, _, _, bent, level, x2, y2 = map(int, re.findall(r"-?\d+", edge["d"]))
            assert level == y2 and x1 < bent <= x2
            for box in drawn["nodes"]:
                left, right, top, bottom = box["x"], box["x"] + box["width"], box["y"], box["y"] + box["height"]
                assert not (left < bent and right > x1 and top < max(y1, y2) and bottom > min(y1, y2)), (edge["source"], edge["target"], "bends through", box["id"])
                assert not (left < x2 and right > bent and top <= y2 <= bottom), (edge["source"], edge["target"], "runs behind", box["id"])
