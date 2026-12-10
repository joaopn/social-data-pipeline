"""Claude Code's one-click install in the web UI (`webui.claude_install`): the Chat window's notice (`GET /chat/claude-code`) and the install itself (`POST /chat/claude-code/install`, polled at `GET /chat/claude-code/install`), through the whole application with the stand-in broker and the scripted stand-in of the runner.

The contracts pinned here: the notice and its button appear only for a `claude-code` back end with nothing installed; one click starts `chat.claude_code` with `latest` without a pending page, through a client without a time limit, answers at once while the install runs, and a second click while it runs starts nothing.
"""

from __future__ import annotations

import threading
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import ORIGIN, form_token, log_in

from social_data_pipeline.webui import assistant

HX = {"hx-request": "true"}
BUTTON = "Install the latest Claude Code"


def chat_settings(installed):
    """A `chat.settings` answer as the broker sends a getter's result (wrapped in `data`), with only Claude Code's part."""
    return {"data": {"claude_code": {"installed": installed, "tested": "2.1.328", "problem": None}}}


@pytest.fixture
def client(make_app, make_client, scripted):
    made = make_client(make_app(assistant=assistant.Assistant(scripted.path)))
    assert log_in(made).status_code == 303
    return made


@pytest.mark.parametrize("backend, installed, shown", [("claude-code", None, True), ("claude-code", "2.1.328", False), ("openai-compatible", None, False)])
def test_the_notice_offers_the_install_only_for_claude_code_with_nothing_installed(client, broker, scripted, backend, installed, shown):
    """Bug class: a notice that offers an install to an OpenAI-compatible chat or over an installed version, or none when a Claude Code chat cannot answer; or the settings read as a bare answer (the broker wraps it in `data`)."""
    scripted.answers["hello"] = {"version": 1, "backend": backend, "databases": ["mongo"], "queue": False}
    broker.answers["chat.settings"] = chat_settings(installed)
    page = client.get("/chat").text
    assert ('hx-get="/chat/claude-code"' in page) is (backend == "claude-code")
    part = client.get("/chat/claude-code", headers=HX)
    assert part.status_code == 200
    assert (BUTTON in part.text) is shown and ("Claude Code is not installed" in part.text) is shown
    if not shown:
        assert part.text.strip() == ""


def test_one_click_starts_latest_at_once_without_a_pending_page_and_a_second_click_starts_nothing(client, broker):
    """Bug class: the install sent through the pending page, given the read client's time limit (which cuts a download of minutes), held until it ends instead of answering at once, or started twice by two clicks."""
    broker.answers["chat.claude_code"] = {"exit_code": 0, "output": "  Installed: Claude Code 2.1.340\n", "errors": ""}
    broker.answers["chat.settings"] = chat_settings("2.1.340")
    broker.gate, broker.gate_verbs, broker.gate_seconds = threading.Event(), {"chat.claude_code"}, 30
    token = form_token(client)

    answers = [client.post("/chat/claude-code/install", data={"form_token": token, "version": "latest", "place": "chat"}, headers={"origin": ORIGIN, **HX}) for _ in range(2)]

    for answer in answers:
        assert answer.status_code == 200 and "location" not in answer.headers
        assert "Installing Claude Code (latest)" in answer.text and 'hx-trigger="every 2s"' in answer.text
    assert broker.verbs_called().count("chat.claude_code") == 1
    assert not any(request["verb"] == "chat.claude_code" for request in broker.requests if request["fields"] != {"version": "latest"})
    assert ("call", "chat.claude_code", None) in broker.timeouts

    broker.gate.set()
    deadline = time.monotonic() + 10
    while "Installing" in (done := client.get("/chat/claude-code/install?place=chat", headers=HX).text) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert "Claude Code 2.1.340 is installed" in done and "hx-trigger" not in done
    assert [request for request in broker.requests if request["verb"] == "chat.claude_code"] == [{"verb": "chat.claude_code", "fields": {"version": "latest"}, "step_up": None}]
