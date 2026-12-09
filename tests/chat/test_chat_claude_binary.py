"""Tests for how the chat's Claude Code back end finds its binary: the version named by `current` in the folder `sdp chat claude-code --install` fills and `sdp chat start` mounts (`social_data_pipeline/chat/claude.py` `installed_binary`, `ClaudeCode.binary`), looked up at every turn, and a turn's clear error when none is installed (`chat/runner.py` `BackendUnavailable`)."""

import shutil

from social_data_pipeline.chat import claude


def _install(folder, version, source):
    """What an install leaves: `<version>/claude` (0755) and `current` naming it."""
    (folder / version).mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, folder / version / "claude")
    (folder / version / "claude").chmod(0o755)
    (folder / "current").write_text(version + "\n")
    return str(folder / version / "claude")


def test_the_binary_is_the_one_current_names_and_is_looked_up_again_each_time(tmp_path):
    """Bug class: a fixed binary path (an install unused until the chat restarts), or a pointer read once at start."""
    folder = tmp_path / "claude-code"
    back = claude.ClaudeCode("127.0.0.1", ["mongo"], install_folder=str(folder))
    stub = tmp_path / "stub"
    stub.write_text("#!/bin/sh\n")
    assert _install(folder, "2.1.328", stub) == back.binary()
    assert _install(folder, "2.1.340", stub) == back.binary()
    for broken in ("", "2.1\n", "../x\n", "2.1.340 \n"):
        (folder / "current").write_text(broken)
        try:
            back.binary()
            raise AssertionError(f"{broken!r} was taken")
        except claude.BackendUnavailable as error:
            assert error.message == claude.NOT_INSTALLED


def test_a_turn_without_an_installed_claude_code_ends_with_a_clear_error_and_the_runner_goes_on(chat_runner, tmp_path):
    """Bug class: a missing pointer that crashes the runner or ends the turn with the vague "could not be started", and an install that is not used by the next turn."""
    folder = tmp_path / "claude-code"
    r = chat_runner(backend=claude.ClaudeCode("127.0.0.1", ["mongo"], install_folder=str(folder), grace=0.5, join=0.5))
    chat = r.new()
    assert r.call("chat.send", chat=chat, text="hi")["ok"] is True
    events = r.wait(chat)
    assert [event["message"] for event in events if event["type"] == "error"] == [claude.NOT_INSTALLED]
    assert r.records() == [] and r.call("hello")["ok"] is True

    _install(folder, "2.1.340", tmp_path / "claude")
    assert r.call("chat.send", chat=chat, text="again")["ok"] is True
    r.wait(chat)
    assert len(r.records()) == 1
