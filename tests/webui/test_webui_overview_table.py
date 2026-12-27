"""Tests for the Overview's table of sources and the runs above it: the steps of a row, what a row's refresh and a second opening ask and draw."""

from __future__ import annotations

import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import a_run, log_in, run_list, source_list, source_pending, source_settings, source_status

from social_data_pipeline.webui import overview


@pytest.fixture
def client(make_app, make_client):
    made = make_client(make_app())
    assert log_in(made).status_code == 303
    return made


def rows_of(page):
    """The rows of the sources table, as markup."""
    return re.findall(r"<tr>.*?</tr>", re.search(r'<table class="tbl ovt">.*?<tbody>(.*?)</tbody>', page, re.DOTALL)[1], re.DOTALL)


def test_a_row_holds_only_the_steps_the_source_has_with_the_files_left_to_run(client, broker):
    """Bug class: a place kept for a step the source has not, a step with nothing to run yet called up to date while an earlier one (not only the one just before it) still has files, a load that takes the dumps itself told to wait for parse, or a count of two folders taken for what is left."""
    steps = {"parse": (4, 32), "lingua": (0, 32), "ml.go_emotions": (0, 0), "mongo_ingest": (0, 30)}
    profiles = {"full": ["parse", "lingua", "ml", "mongo_ingest"], "small": ["parse"]}
    broker.answers["source.list"] = source_list(*({"name": name, "profiles": held} for name, held in profiles.items()))
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=profiles[fields["name"]], ml_classifiers=["go_emotions"])
    broker.answers["source.pending"] = lambda fields: source_pending(fields["name"], steps=steps if fields["name"] == "full" else {"parse": (0, 7)})
    client.get("/overview")
    client.get("/overview/live")
    drawn = [re.findall(r'<div class="l1">([^<]*)</div><div class="l2">([^<]*)</div></a>', row.split('class="steps"')[1]) for row in rows_of(client.get("/overview").text)]
    assert drawn == [[("parse", "4 to run"), ("lingua", "after parse"), ("go_emotions", "after parse"), ("mongo_ingest", "up to date")], [("parse", "up to date")]]


def test_a_step_leads_to_its_own_panel_on_the_sources_page(client, broker):
    """Bug class: a step of the row that opens the source with another step's panel, or with none."""
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": ["parse", "ml"]})
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=["parse", "ml"], ml_classifiers=["go_emotions"])
    broker.answers["source.pending"] = lambda fields: source_pending(fields["name"], steps={"parse": (4, 32), "ml.go_emotions": (0, 0)})
    client.get("/overview")
    client.get("/overview/live")
    steps = re.findall(r'<a class="step [^>]*?href="([^"]*)".*?<div class="l1">([^<]*)</div>', rows_of(client.get("/overview").text)[0])
    assert [label for _, label in steps] == ["parse", "go_emotions"]
    for href, label in steps:
        panel = client.get(href.replace("&amp;", "&")).text.split('id="run"')[1].split("</aside>")[0]
        assert re.search(r"<h[23][^>]*>\s*" + label, panel), (href, panel[:400])


def test_a_rows_refresh_asks_for_its_source_only_and_answers_only_its_row(client, broker):
    """Bug class: one row's refresh that reads every source again, sends another row (which would undo what it shows) or takes a name `source.list` does not give to the broker."""
    broker.answers["source.list"] = source_list({"name": "one", "profiles": ["parse"]}, {"name": "two", "profiles": ["parse"]})
    client.get("/overview")
    client.get("/overview/live")
    broker.answers["source.pending"] = lambda fields: source_pending(fields["name"], steps={"parse": (5, 3), "lingua": (0, 3)})
    broker.calls.clear()
    part = client.get("/overview/source?name=two").text
    asked = [(call[2], call[3].get("name")) for call in broker.calls if call[2] != "audit.list"]
    assert asked == [("run.list", None)] + [(verb, "two") for _, verb in overview.SOURCE_READS]
    assert "5 to run" in part and set(re.findall(r'id="r[a-z]-(\w+)"', part)) == {overview.cell_key("two")}
    broker.calls.clear()
    assert "Refresh failed" in client.get("/overview/source?name=three").text and set(broker.verbs_called()) <= {"audit.list"}


def test_the_running_block_is_there_only_while_a_run_is_alive_and_leads_to_its_log(client, broker):
    """Bug class: a run started in a terminal left out, a run that ended still listed, or a run without the way to its log and its cancel."""
    broker.answers["run.list"] = run_list(a_run(state="finished", exit_code=0, ended="2026-11-21T10:20:00Z"), a_run(id="live-0123456789ab", kind="terminal", profile="lingua", flags={"worker": "gpu-01"}))
    client.get("/overview")
    client.get("/overview/live")
    for path in ("/overview", "/overview/live", "/overview/source?name=demo"):
        block = re.search(r'<div id="ov-running".*?</section>\s*</div>', client.get(path).text, re.DOTALL)[0]
        assert block.count("<tr>") == 1 and ">lingua</b> on" in block and "3/3 files" in block and "on GPU worker gpu-01" in block, path
        assert 'href="/runs/live-0123456789ab#output-title"' in block and 'name="run_id" value="live-0123456789ab"' in block, path
    broker.answers["run.list"] = run_list()
    for path in ("/overview", "/overview/live"):
        page = client.get(path).text
        assert 'id="ov-running"' in page and "Running</h2>" not in page and "output-title" not in page, path


def test_a_second_opening_asks_for_the_runs_only_and_draws_the_rows_whole(client, broker):
    """Bug class: a table that fills in after every load although the login keeps its figures, or a page that asks the host for them to draw it."""
    failed = [{"db_type": "mongo", "has_state_files": True, "entries": [{"label": "ingest_x", "count": 1, "latest": "x", "in_progress": None, "failed_count": 2, "last_updated": None}]}]
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": ["parse", "mongo_ingest"]})
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=["parse", "mongo_ingest"])
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=("parse", "mongo_ingest"), ingestion=failed)
    broker.answers["source.pending"] = lambda fields: source_pending(fields["name"], steps={"parse": (0, 3), "mongo_ingest": (2, 1)})
    assert "1.4 GB" not in rows_of(client.get("/overview").text)[0]
    client.get("/overview/live")
    for path in ("/overview", "/overview/live"):
        broker.calls.clear()
        page = client.get(path).text
        assert [verb for verb in broker.verbs_called() if verb != "audit.list"] == ["run.list"]
        for text in ("Custom · submissions", "1.4 GB", 'title="mongo_ingest: 2 failed · 1 of 3 files"', "2 failed loads"):
            assert text in page, (path, text)
