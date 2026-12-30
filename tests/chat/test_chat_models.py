"""The model of a chat: the runner's allow-list (`hello`, `chat.new`, `chat.send`), the chat keeping its model in its folder, `--model` on Claude Code's command line, and the runner's setting of the list (`SDP_CHAT_MODELS`)."""

import json

import pytest
from chat_helpers import INIT, result

from social_data_pipeline.chat import __main__ as main
from social_data_pipeline.chat import agents, claude, openai

BASE = {"SDP_CHAT_BACKEND": "claude-code", "SDP_CHAT_CAP_GIB": "10", "SDP_CHAT_GATEWAY": "10.0.0.2"}


def error_of(reply):
    assert reply["ok"] is False and set(reply["error"]) == {"code", "message"}
    return reply["error"]["code"]


def model_flags(record):
    argv = record["argv"]
    return argv[argv.index("--model"):] if "--model" in argv else []


def listed(r, chat):
    return next(entry for entry in r.call("chat.list")["result"]["chats"] if entry["id"] == chat)


def test_hello_names_the_allow_list_and_the_default_of_each_back_end(chat_runner):
    """Bug class: the web UI offering models the runner refuses, or none of the ones it takes."""
    r = chat_runner()
    found = r.call("hello")["result"]
    assert found["models"] == ["opus", "sonnet", "haiku"] and found["model_default"] is None
    r = chat_runner(backend=openai.OpenAICompatible("127.0.0.1", "vendor/m-1", ["mongo"]))
    found = r.call("hello")["result"]
    assert found["models"] == ["vendor/m-1"] and found["model_default"] == "vendor/m-1"


@pytest.mark.parametrize("model, code", [
    ("claude-opus-5-5", "model_not_allowed"), ("Opus", "model_not_allowed"), ("gpt-4o", "model_not_allowed"), ("", "model_not_allowed"), ("opus ", "model_not_allowed"),
    (5, "bad_request"), (["opus"], "bad_request"), (True, "bad_request"),
])
def test_a_model_outside_the_allow_list_is_refused_and_changes_nothing(chat_runner, model, code):
    """Bug class: a model the gateway would forward (or one the back end does not know) taken into a chat, or a refused send that still ran a turn or changed the chat's model."""
    r = chat_runner()
    assert error_of(r.call("chat.new", model=model)) == code
    assert r.call("chat.list")["result"]["chats"] == []
    chat = r.call("chat.new", model="haiku")["result"]["chat"]
    assert error_of(r.call("chat.send", chat=chat, text="hi", model=model)) == code
    assert r.call("chat.events", chat=chat, offset=0, limit=10)["result"]["events"] == [] and r.records() == []
    assert listed(r, chat)["model"] == "haiku"


def test_an_openai_compatible_back_end_takes_only_its_configured_model(chat_runner):
    r = chat_runner(backend=openai.OpenAICompatible("127.0.0.1", "vendor/m-1", ["mongo"]))
    assert error_of(r.call("chat.new", model="opus")) == "model_not_allowed"
    chat = r.call("chat.new", model="vendor/m-1")["result"]["chat"]
    assert listed(r, chat)["model"] == "vendor/m-1"


def test_the_chat_keeps_its_model_across_turns_and_restarts_and_a_send_changes_it(chat_runner):
    """Bug class: a turn run on another model than the chat's (the picker's choice lost, or applied to one turn only), or the choice forgotten when the runner restarts."""
    r = chat_runner()
    chat = r.call("chat.new", model="haiku")["result"]["chat"]
    turns = [({}, ["--model", "haiku"]), ({"model": "opus"}, ["--model", "opus"]), ({}, ["--model", "opus"]), ({"model": None}, [])]
    for fields, flags in turns:
        r.plan([INIT, result()])
        assert r.call("chat.send", chat=chat, text="hi", **fields)["ok"] is True
        r.wait(chat)
        assert model_flags(r.records()[-1]) == flags
    assert listed(r, chat)["model"] is None
    r.plan([INIT, result()])
    r.call("chat.send", chat=chat, text="hi", model="sonnet")
    r.wait(chat)
    assert json.loads((r.work / chat / "meta.json").read_text())["model"] == "sonnet"
    r.server.close()
    r.runner.close()
    r = chat_runner()
    assert listed(r, chat)["model"] == "sonnet"
    r.call("chat.send", chat=chat, text="hi")
    r.wait(chat)
    assert model_flags(r.records()[-1]) == ["--model", "sonnet"]


def test_a_remembered_model_outside_the_allow_list_is_dropped(chat_runner):
    """Bug class: a model written into a chat's folder (by the sandbox, or under another allow-list) passed to the back end unchecked."""
    r = chat_runner()
    chat = r.call("chat.new", model="opus")["result"]["chat"]
    r.server.close()
    r.runner.close()
    meta = json.loads((r.work / chat / "meta.json").read_text())
    (r.work / chat / "meta.json").write_text(json.dumps({**meta, "model": "claude-opus-5-5"}))
    r = chat_runner(backend=claude.ClaudeCode("127.0.0.1", ["mongo"], models=("haiku",)))
    assert listed(r, chat)["model"] is None and r.call("hello")["result"]["models"] == ["haiku"]
    assert error_of(r.call("chat.new", model="opus")) == "model_not_allowed"


def test_claude_codes_command_line_gets_the_model_only_when_one_is_set():
    """Bug class: the chosen model never reaching Claude Code, or `--model` with an empty name."""
    args = ("/usr/local/bin/claude", "/work/c_0123456789ab/home", "5f6cec57-5f0d-4a8c-a927-8480b9f00bb1", True, ["mongo"])
    plain = claude.command(*args)
    assert "--model" not in plain and claude.command(*args, model="") == plain
    assert claude.command(*args, model="sonnet") == plain + ["--model", "sonnet"]


@pytest.mark.parametrize("environ, models", [
    ({**BASE, "SDP_CHAT_MODELS": "opus,sonnet,haiku"}, ["opus", "sonnet", "haiku"]),
    ({**BASE, "SDP_CHAT_MODELS": "haiku"}, ["haiku"]),
    ({**BASE, "SDP_CHAT_BACKEND": "pi", "SDP_CHAT_AGENTS": "1", "SDP_CHAT_MODELS": ""}, []),
    ({**BASE, "SDP_CHAT_BACKEND": "openai-compatible", "SDP_CHAT_MODEL": "vendor/m-1", "SDP_CHAT_MODELS": "vendor/m-1"}, ["vendor/m-1"]),
])
def test_the_setting_gives_the_allow_list(environ, models):
    assert main.settings(environ)["models"] == models


@pytest.mark.parametrize("environ", [
    BASE, {**BASE, "SDP_CHAT_MODELS": ""}, {**BASE, "SDP_CHAT_MODELS": "opus,opus"}, {**BASE, "SDP_CHAT_MODELS": "opus,claude-opus-5-5"}, {**BASE, "SDP_CHAT_MODELS": "opus,"},
    {**BASE, "SDP_CHAT_BACKEND": "openai-compatible", "SDP_CHAT_MODEL": "vendor/m-1"},
    {**BASE, "SDP_CHAT_BACKEND": "openai-compatible", "SDP_CHAT_MODEL": "vendor/m-1", "SDP_CHAT_MODELS": "vendor/m-2"},
])
def test_a_missing_or_wrong_allow_list_refuses_the_start(environ):
    """Bug class: a sandbox started without its allow-list (every model taken, or none), or with names its back end does not know."""
    with pytest.raises(main.SettingError, match="SDP_CHAT_MODELS"):
        main.settings(environ)


def test_a_disconnected_chat_cannot_fall_back_to_a_paid_model_after_restart(chat_runner, tmp_path):
    """The catalog is live, but a saved choice is not reinterpreted when the deployment default changes."""
    folder = tmp_path / "prompt"
    folder.mkdir()
    catalog = folder / "agents.json"
    subscription, paid = "codex:gpt-6.3-astra", "api:gpt-6.3-astra"
    backend = agents.Agents("127.0.0.1", [], folder, None)
    r = chat_runner(backend=backend)
    assert r.call("hello")["result"]["models"] == []
    catalog.write_text(json.dumps({"models": [subscription, paid], "default": subscription}))
    chat = r.new()
    assert listed(r, chat)["model"] == subscription
    catalog.write_text(json.dumps({"models": [paid], "default": paid}))
    assert r.call("hello")["result"]["models"] == [paid]
    assert error_of(r.call("chat.send", chat=chat, text="test")) == "model_not_allowed"
    r.server.close()
    r.runner.close()
    r = chat_runner(backend=backend)
    assert listed(r, chat)["model"] == subscription
    assert error_of(r.call("chat.send", chat=chat, text="test", model=None)) == "model_not_allowed"
    assert error_of(r.call("chat.new", model=subscription)) == "model_not_allowed"
    assert listed(r, r.new())["model"] == paid


def test_legacy_api_default_maps_to_pi_without_splitting_or_reinterpreting_the_id(chat_runner, tmp_path):
    """A compatible id can start with another provider's prefix, contain commas and use all 200 characters."""
    raw = "api:," + "x" * 195
    r = chat_runner(backend=openai.OpenAICompatible("127.0.0.1", raw, []))
    chats = [r.new(), r.call("chat.new", model=raw)["result"]["chat"]]
    r.server.close()
    r.runner.close()
    chat = chats[0]
    path = r.work / chat
    meta = path / "meta.json"
    meta.write_text(json.dumps({**json.loads(meta.read_text()), "turns": 1}))
    (path / "events.jsonl").write_text('{"n":0,"t":1,"type":"text","text":"Earlier Pi answer"}\n')
    (path / "home" / "openai-session.json").write_text("[]")
    folder = tmp_path / "prompt"
    folder.mkdir()
    model = "compatible:" + raw
    (folder / "agents.json").write_text(json.dumps({"models": ["sonnet", model], "default": "sonnet"}))
    r = chat_runner(backend=agents.Agents("127.0.0.1", [], folder, None))
    assert listed(r, chat)["model"] is None
    assert error_of(r.call("chat.send", chat=chat, text="test")) == "model_not_allowed"
    r.server.close()
    r.runner.close()
    backend = agents.Agents("127.0.0.1", [], folder, raw)
    r = chat_runner(backend=backend)
    assert r.call("hello")["result"]["models"] == ["sonnet", model]
    assert all(listed(r, chat)["model"] == model for chat in chats)
    assert isinstance(backend.select(model), agents.Pi)
    backend.claude.install_folder = str(tmp_path / "missing")
    assert r.call("chat.send", chat=chat, text="switch", model="sonnet")["ok"]
    assert r.wait(chat)[-1]["is_error"]
    r.server.close()
    r.runner.close()
    backend.claude.executable = str(tmp_path / "claude")
    r = chat_runner(backend=backend)
    assert listed(r, chat)["model"] == "sonnet"
    assert r.call("chat.send", chat=chat, text="retry")["ok"]
    r.wait(chat)
    assert "Earlier Pi answer" in r.records()[-1]["stdin"]
    assert r.call("chat.send", chat=chat, text="continue")["ok"]
    r.wait(chat)
    assert "Earlier Pi answer" not in r.records()[-1]["stdin"]


def test_legacy_claude_session_resumes_on_its_own_model(chat_runner, tmp_path):
    """A new Pi default must not replace the old Claude session or start a fresh one."""
    r = chat_runner()
    chat = r.new()
    r.call("chat.send", chat=chat, text="before")
    r.wait(chat)
    argv = r.records()[-1]["argv"]
    session = argv[argv.index("--session-id") + 1]
    r.server.close()
    r.runner.close()
    folder = tmp_path / "prompt"
    folder.mkdir()
    (folder / "agents.json").write_text(json.dumps({"models": ["sonnet", "codex:gpt-6.3-astra"], "default": "codex:gpt-6.3-astra"}))
    backend = agents.Agents("127.0.0.1", [], folder, "vendor/other")
    backend.claude.executable = str(tmp_path / "claude")
    r = chat_runner(backend=backend)
    assert r.call("chat.send", chat=chat, text="after")["ok"]
    r.wait(chat)
    argv = r.records()[-1]["argv"]
    assert argv[argv.index("--resume") + 1] == session
    assert model_flags(r.records()[-1]) == ["--model", "sonnet"]
