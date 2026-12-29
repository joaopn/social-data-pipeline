"""Tests for the System page's tab Health, the way to a configuration file from its old addresses, and the states of the Runs page (`webui/management.py` `health_rows`, `runs_rows`; `webui/config_editor.py`)."""

from __future__ import annotations

import re

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import ORIGIN, a_run, a_worker, db_status, db_verify, form_token, log_in, main_html, run_list, workers_by_ping

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.webui import words


@pytest.fixture
def client(make_app, make_client):
    made = make_client(make_app())
    assert log_in(made).status_code == 303
    return made


def health(client):
    """The page's sentence of state, and the rows of Health: the part to (its dot, its state, its details)."""
    page = main_html(client.get("/system?fresh=1").text)
    rows = re.findall(r'<tr><td><span class="st ?(\w*)"><i></i>([^<]*)</span></td><td><b>([^<]*)</b></td><td class="ink2">([^<]*)', page)
    return re.search(r'<h1>System</h1>\s*<span class="st \w+"><i></i>([^<]*)', page)[1], {name: (cls, state, details) for cls, state, name, details in rows}


def test_health_has_a_row_for_every_part_and_a_failed_read_costs_only_its_own(client, broker, door, make_app, make_client):
    """Bug class: a part of the deployment without a row, a stopped database, a finding or a silent worker counted as running, or one failed read taking the rows of the others."""
    broker.answers["db.status"] = db_status(jobs={"port": 8050, "running": True}, mcp=[{"db": "postgres", "port": 8000, "running": True, "read_only": True}])
    broker.answers["db.verify"] = db_verify(results={"postgres": {"ok": False, "findings": [{"category": "mounts", "message": "m", "fix": "f"}]}, "mongo": {"ok": True, "findings": []}}, ok=False)
    broker.answers["worker.list"] = workers_by_ping(a_worker(), a_worker(name="gpu-02", responding=False, problem="it did not answer"))

    said, rows = health(client)

    assert {name: row[:2] for name, row in rows.items()} == {
        "Broker": ("ok", "answering"), "Docker": ("ok", "can be asked"), "Query scheduler": ("ok", "running"), "Chat sandbox": ("", "not set up"), "PostgreSQL": ("wait", "1 finding"), "MongoDB": ("wait", "stopped"),
        "MCP servers": ("ok", "1 running"), "GPU worker gpu-01": ("ok", "responding"), "GPU worker gpu-02": ("bad", "not responding"),
    }
    assert said == "3 things need attention." and "port 8050" in rows["Query scheduler"][2] and "management password set" in rows["Broker"][2]

    timeout = broker_client.BrokerError("timeout", "x")
    for answers, key, failed, gone in (
        (broker.answers, "hello", "Broker", set()), (broker.answers, "run.list", "Docker", set()), (broker.answers, "db.verify", "Setup check", set()), (broker.answers, "worker.list", "GPU workers", {"GPU worker gpu-01", "GPU worker gpu-02"}),
        (broker.answers, "db.status", "Databases and MCP servers", {"PostgreSQL", "MongoDB", "MCP servers"}), (door.answers, "counts", "Query scheduler", set()),
    ):
        kept = answers.get(key)
        answers[key] = timeout
        # An application of its own, which has no older figure to show instead.
        client = make_client(make_app())
        log_in(client)
        _, now = health(client)
        answers[key] = kept
        assert now[failed][0] == "bad" and set(now) == (set(rows) - gone) | {failed}, key
        assert now[failed][2] == words.CODE_SENTENCES["timeout"] or key == "counts", key


def test_the_old_config_addresses_lead_to_the_files_tab_and_a_save_stays_there(client, broker):
    """Bug class: a link to a configuration file losing the file (or its name's characters) on the way to its source's page or the System page, a redirect built from a name that is no plain source name, the System page's tab waiting for the reads of Health (which every save makes due again), or a saved file's answer with no place on that page to go to."""
    name = "db/postgres.yaml"
    broker.answers["config.list"] = {"data": {"files": [{"name": name, "editable": True}]}}
    broker.answers["config.show"] = lambda fields: {"data": {"name": fields["file"], "editable": True, "text": "a: 1\n"}}
    broker.answers["config.set"] = {"exit_code": 0, "output": "", "errors": ""}

    moved = client.get("/config?file=db/postgres.yaml")
    assert moved.status_code == 303 and moved.headers["location"] == "/system?tab=config&file=db%2Fpostgres.yaml"
    broker.calls.clear()
    page = main_html(client.get(moved.headers["location"]).text)
    assert broker.kinds() == ["call"] * 3 and broker.verbs_called() == ["audit.list", "config.list", "config.show"]
    assert '<a class="tab on" href="/system?tab=config" aria-current="page">' in page and f'name="file" value="{name}"' in page and ">\na: 1\n</textarea>" in page

    assert 'hx-post="/config/save" hx-target="#config-editor" hx-swap="outerHTML"' in page and '<section id="config-editor"' in page
    saved = client.post("/config/save", data={"form_token": form_token(client), "file": name, "text": "a: 2\n"}, headers={"origin": ORIGIN, "hx-request": "true"}).text
    assert saved.count('<section id="config-editor"') == 1 and "Saved. Takes effect when the database restarts." in saved and ">\na: 2\n</textarea>" in saved

    for old in ("/config?file=sources/reddit/m%26l.yaml", "/system?tab=config&file=sources/reddit/m%26l.yaml"):
        moved = client.get(old)
        assert moved.status_code == 303 and moved.headers["location"] == "/sources/reddit?tab=config&file=m%26l.yaml", old
    assert 'name="file" value="sources/reddit/m&amp;l.yaml"' in main_html(client.get(moved.headers["location"]).text)
    assert client.get("/config?file=sources/..%2Fevil/ml.yaml").headers["location"].startswith("/system?tab=config&file=")
    assert client.get("/system?tab=config&file=sources/a%20b/ml.yaml").status_code == 200


def test_a_failed_run_says_failed_and_a_finished_one_finished(client, broker):
    """Bug class: a run that ended with an exit code of 1 shown as "finished", or a run without a recorded exit code shown as a success."""
    broker.answers["run.list"] = run_list(*(a_run(id=f"r20261121T101500-00000{n}", state="finished", exit_code=code, ended="2026-11-21T12:19:00Z") for n, code in enumerate((1, 0, None))))
    page = main_html(client.get("/runs").text)
    assert re.findall(r'<td><span class="st ?(\w*)"[^>]*><i></i>([^<]*)</span></td>', page) == [("bad", "failed \u00b7 exit 1"), ("ok", "finished"), ("", "finished")]
    assert page.count(">2 h 04 min</td>") == 3


def test_the_page_of_a_failed_run_says_failed_as_the_list_does(client, broker):
    """Bug class: a run that ended with an exit code of 1 shown as "finished" on its own page while the Runs list says it failed."""
    run = a_run(state="finished", exit_code=1, ended="2026-11-21T12:19:00Z")
    broker.answers["run.list"] = run_list(run)
    page = main_html(client.get(f"/runs/{run['id']}").text)
    assert page.count('<span class="st bad"><i></i>failed \u00b7 exit 1</span>') == 2 and "finished" not in page
