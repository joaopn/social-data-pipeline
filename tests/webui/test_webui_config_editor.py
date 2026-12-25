"""Tests for the System page's tab Config files (`webui/config_editor.py`: `GET /system?tab=config`, `POST /config/save`, the table entries `config.list`, `config.show` and `config.set`).

The contracts pinned here, each test naming the bug class it catches:

- The list is read from the real getter's output as the broker wraps it, grouped by source, databases, scheduler and shipped defaults.
- An editable file opens in a form that saves it; a shipped default opens read-only, without Save.
- Save sends exactly `config.set` with the file and the text (Windows line endings made Unix ones), with one click; a refusal keeps the posted text and says the broker's reason.
"""

from __future__ import annotations

import json
import re
from types import SimpleNamespace

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import ORIGIN, form_token, log_in, main_html

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.control.broker import Broker


@pytest.fixture
def client(make_app, make_client):
    made = make_client(make_app())
    assert log_in(made).status_code == 303
    return made


def rail(page):
    found = re.search(r'<nav class="cfg-files" aria-label="Configuration files">(.*?)</nav>', page, re.DOTALL)
    assert found, "no list of configuration files"
    return found.group(1)


def test_the_list_is_the_real_getters_answer_grouped(client, broker, tmp_path, monkeypatch):
    """Bug class: a parser and the stand-in agreeing on a shape the broker never sends (B102), or a file put in the wrong group (a shipped default among a source's editable files)."""
    import sdp

    folder = tmp_path / "config"
    for name in ("sources/reddit/ml.yaml", "sources/reddit/lingua.yaml", "sources/hf/parse.yaml", "db/postgres.yaml", "postgres/postgresql.local.conf", "jobs/config.local.yaml", "ml/gpu_classifiers.yaml", "postgres/postgresql.conf"):
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("a: 1\n")
    monkeypatch.setattr(sdp, "CONFIG_DIR", folder)
    child = SimpleNamespace(stdout=json.dumps(sdp.get_config_list()).encode(), stderr=b"", trimmed={})
    reply = Broker._getter_reply(None, "exited", 0, child)
    assert reply["ok"] is True
    broker.answers["config.list"] = reply["result"]

    page = client.get("/system?tab=config")

    assert page.status_code == 200
    shown = re.findall(r'<h5 class="cfg-group">([^<]*)</h5>|href="/system\?tab=config&amp;file=([^"]*)"', rail(page.text))
    assert shown == [
        ("hf", ""), ("", "sources/hf/parse.yaml"),
        ("reddit", ""), ("", "sources/reddit/lingua.yaml"), ("", "sources/reddit/ml.yaml"),
        ("Databases", ""), ("", "db/postgres.yaml"), ("", "postgres/postgresql.local.conf"),
        ("Query scheduler", ""), ("", "jobs/config.local.yaml"),
        ("Shipped defaults", ""), ("", "ml/gpu_classifiers.yaml"), ("", "postgres/postgresql.conf"),
    ]
    assert "Choose a file to see it." in main_html(page.text)
    assert [request["verb"] for request in broker.requests if request["verb"].startswith("config.")] == ["config.list"]


def test_an_editable_file_opens_with_save_and_a_default_read_only(client, broker):
    """Bug class: a shipped default offered with Save (the broker refuses it, after the operator typed), or an editable file shown without a way to save it; the file's text drawn as markup."""
    broker.answers["config.list"] = {"data": {"files": [{"name": "sources/reddit/ml.yaml", "editable": True}, {"name": "ml/gpu_classifiers.yaml", "editable": False}]}}
    texts = {"sources/reddit/ml.yaml": "gpu_classifiers:\n  toxic: <b>on</b>\n", "ml/gpu_classifiers.yaml": "toxic: {}\n"}
    broker.answers["config.show"] = lambda fields: {"data": {"name": fields["file"], "editable": fields["file"].startswith("sources/"), "text": texts[fields["file"]]}}

    editable = main_html(client.get("/system?tab=config&file=sources/reddit/ml.yaml").text)
    shipped = main_html(client.get("/system?tab=config&file=ml%2Fgpu_classifiers.yaml").text)

    assert 'hx-post="/config/save"' in editable and 'name="file" value="sources/reddit/ml.yaml"' in editable and ">Save</button>" in editable
    assert "toxic: &lt;b&gt;on&lt;/b&gt;" in editable and "<b>on</b>" not in editable and "readonly" not in editable
    assert "/config/save" not in shipped and ">Save</button>" not in shipped and "readonly" in shipped
    assert "Shipped with SDP, read-only. Override its keys in a source&#39;s file." in shipped
    assert [request["fields"] for request in broker.requests if request["verb"] == "config.show"] == [{"file": "sources/reddit/ml.yaml"}, {"file": "ml/gpu_classifiers.yaml"}]


def test_save_sends_the_file_and_text_and_a_refusal_keeps_the_text(client, broker):
    """Bug class: the textarea's CRLF line endings stored as they came, another field sent, the save routed through a pending page, or a refused save that loses what the operator typed or hides why."""
    token = form_token(client)
    broker.answers["config.set"] = {"exit_code": 0, "output": "  Saved:     config/sources/reddit/ml.yaml (12 bytes)\n", "errors": ""}

    saved = client.post("/config/save", data={"form_token": token, "file": "sources/reddit/ml.yaml", "text": "a: 1\r\nb: 2\r\n"}, headers={"origin": ORIGIN, "hx-request": "true"})

    assert saved.status_code == 200
    assert [request for request in broker.requests if request["verb"] == "config.set"] == [{"verb": "config.set", "fields": {"file": "sources/reddit/ml.yaml", "text": "a: 1\nb: 2\n"}, "step_up": None}]
    assert "Saved. Takes effect at the next run." in saved.text

    broker.answers["config.set"] = {"exit_code": 1, "output": "", "errors": "Error: the text is not valid YAML: line 2, column 1: expected <block end>, but found '-'\n"}
    refused = client.post("/config/save", data={"form_token": token, "file": "db/postgres.yaml", "text": "a: [1\n- b"}, headers={"origin": ORIGIN, "hx-request": "true"})

    assert refused.status_code == 200
    assert "The text is not valid YAML: line 2, column 1: expected &lt;block end&gt;, but found &#39;-&#39;. Nothing was saved." in refused.text
    assert ">\na: [1\n- b</textarea>" in refused.text and "Saved." not in refused.text

    broker.answers["config.set"] = broker_client.BrokerError("session_ended", "the session has ended")
    ended = client.post("/config/save", data={"form_token": token, "file": "db/postgres.yaml", "text": "a: 1\n"}, headers={"origin": ORIGIN, "hx-request": "true"})
    assert ended.status_code == 204 and ended.headers["hx-redirect"].startswith("/login")
