"""Tests for the Overview's table of sources: the five pipeline stages of a row, and what a second opening asks and draws."""

from __future__ import annotations

import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import log_in, source_list, source_settings, source_status

from social_data_pipeline.webui import actions, overview


@pytest.fixture
def client(make_app, make_client):
    made = make_client(make_app())
    assert log_in(made).status_code == 303
    return made


def rows_of(page):
    """The rows of the sources table, as markup."""
    return re.findall(r"<tr>.*?</tr>", re.search(r'<table class="tbl ovt">.*?<tbody>(.*?)</tbody>', page, re.DOTALL)[1], re.DOTALL)


def test_every_row_has_the_same_five_stages_and_a_missing_one_is_striped(client, broker):
    """Bug class: rows whose stages do not line up because a source lacks one, a profile that no stage shows, or a missing stage drawn like one that has not run."""
    profiles = {"all": list(actions.VALID_PROFILES), "bare": ["parse"], "loads": ["parse", "mongo_ingest"], "none": []}
    has = {"all": list(overview.STAGES), "bare": ["Parse"], "loads": ["Parse", "Load"], "none": []}
    broker.answers["source.list"] = source_list(*({"name": name, "profiles": held} for name, held in profiles.items()))
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=profiles[fields["name"]])
    first = client.get("/overview").text
    client.get("/overview/live")
    for page in (first, client.get("/overview").text):
        rows = rows_of(page)
        assert len(rows) == len(profiles)
        for name, row in zip(profiles, rows):
            cells = re.findall(r'<(progress|span)[^>]*?(?:title="(\w+): [^"]*"[^>]*|class="none")>', re.search(r'<div class="track">(.*?)<div class="tracklbl">', row, re.DOTALL)[1])
            assert cells == [("progress", stage) if stage in has[name] else ("span", "") for stage in overview.STAGES], name
    nodes = [{"id": profile, "column": column} for profile, column in (("parse", 1), ("sr_ml", 5))]
    assert [cell and cell["label"] for cell in overview.stage_cells(nodes, {})] == ["Parse", None, None, None, "Results"]


def test_a_stage_has_the_worst_state_of_its_steps_and_their_files_together():
    """Bug class: a failed or waiting step hidden behind a done one, a figure of one step shown for the whole stage, or a total claimed where one step's is not known."""

    def load(*steps):
        """The Load stage of steps given as (state, files, files expected)."""
        states = {str(n): {"state": state, "count": count, "total": total, "note": None} for n, (state, count, total) in enumerate(steps)}
        cell = overview.stage_cells([{"id": step, "column": 4} for step in states], states)[3]
        return cell["look"], cell["value"], cell["max"], cell["title"]

    order = ["fail", "run", "queued", "idle", "done"]
    words = ["failed", "running", "waiting", "not run", "done"]
    for place, state in enumerate(order):
        assert load(*((other, 1, 2) for other in reversed(order[place:])))[3] == f"Load: {words[place]} {len(order) - place}/{2 * (len(order) - place)}"
    assert load(("done", 492, 492), ("fail", 490, 492)) == ("bad", 982, 984, "Load: failed 982/984")
    assert load(("run", 310, 492), ("queued", None, 492)) == ("run", 310, 984, "Load: running 310/984")
    assert load(("done", 8, None), ("done", 8, 8)) == ("", 1, 1, "Load: done 16")
    assert load(("fail", None, 8)) == ("bad", 0, 1, "Load: failed")
    # More files than expected (one dump parsed into several files) never make the bar overflow.
    assert load(("done", 7, 1)) == ("", 1, 1, "Load: done 7/1")


def test_a_second_opening_asks_for_the_runs_only_and_draws_the_rows_whole(client, broker):
    """Bug class: a table that fills in after every load although the login keeps its figures, or a page that asks the host for them to draw it."""
    failed = [{"db_type": "mongo", "has_state_files": True, "entries": [{"label": "ingest_x", "count": 1, "latest": "x", "in_progress": None, "failed_count": 2, "last_updated": None}]}]
    broker.answers["source.list"] = source_list({"name": "demo", "profiles": ["parse", "mongo_ingest"]})
    broker.answers["source.settings"] = lambda fields: source_settings(fields["name"], profiles=["parse", "mongo_ingest"])
    broker.answers["source.status"] = lambda fields: source_status(fields["name"], profiles=("parse", "mongo_ingest"), ingestion=failed)
    assert "1.4 GB" not in rows_of(client.get("/overview").text)[0]
    client.get("/overview/live")
    for path in ("/overview", "/overview/live"):
        broker.calls.clear()
        page = client.get(path).text
        assert [verb for verb in broker.verbs_called() if verb != "audit.list"] == ["run.list"]
        for text in ("Custom · submissions", "1.4 GB", 'title="Load: failed 1/3"', "2 failed loads"):
            assert text in page, (path, text)
