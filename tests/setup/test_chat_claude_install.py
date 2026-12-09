"""Tests for installing Claude Code on the host (`social_data_pipeline/chat_host.py` `install_claude_code`), with a local stand-in for the release site in place of the one network call (`_open_url`); nothing reaches the network."""

import hashlib
import io
import json

import pytest

from social_data_pipeline import chat_host as host

OLD, NEW = "2.1.328", "2.1.340"
BINARY = b"\x7fELF stand-in of the Claude Code binary"


def release_site(binary, checksum=None):
    """A stand-in for `_open_url` that answers the release site's addresses: `stable` names NEW, its manifest gives `binary`'s size and `checksum` (its real SHA-256 when None), and the binary is `binary`."""
    manifest = {"version": NEW, "platforms": {name: {"binary": "claude", "checksum": checksum or hashlib.sha256(binary).hexdigest(), "size": len(binary)} for name in ("linux-x64", "linux-arm64")}}
    answers = {
        f"{host.CLAUDE_CODE_RELEASES}/stable": f"{NEW}\n".encode(),
        f"{host.CLAUDE_CODE_RELEASES}/{NEW}/manifest.json": json.dumps(manifest).encode(),
        **{f"{host.CLAUDE_CODE_RELEASES}/{NEW}/{name}/claude": binary for name in ("linux-x64", "linux-arm64")},
    }
    return lambda url: io.BytesIO(answers[url])


@pytest.fixture
def installed(tmp_path, monkeypatch):
    """A deployment with OLD installed, on an x86_64 machine."""
    monkeypatch.setattr(host.platform, "machine", lambda: "x86_64")
    folder = tmp_path / ".sdp" / "chat" / "claude-code"
    (folder / OLD).mkdir(parents=True)
    (folder / OLD / "claude").write_bytes(b"old")
    (folder / "current").write_text(OLD + "\n")
    for path in (tmp_path / ".sdp", tmp_path / ".sdp" / "chat", folder, folder / OLD):
        path.chmod(0o700)
    return folder


def test_a_download_whose_checksum_differs_stores_nothing_and_keeps_the_version_in_use(tmp_path, installed, monkeypatch, capsys):
    """Bug class: a binary that is not the published one stored or put in use, a half-done install left behind, or the version in use switched away before every check passed."""
    monkeypatch.setattr(host, "_open_url", release_site(BINARY, checksum="0" * 64))
    with pytest.raises(host.Refused) as caught:
        host.install_claude_code(str(tmp_path), "stable")
    assert "SHA-256 differs" in caught.value.message and "nothing was installed" in caught.value.message
    assert sorted(path.name for path in installed.iterdir()) == [OLD, "current"]
    assert (installed / "current").read_text() == OLD + "\n" and (installed / OLD / "claude").read_bytes() == b"old"
    assert host.installed_claude_code(str(tmp_path)) == OLD


def test_an_install_switches_current_and_removes_the_other_versions(tmp_path, installed, monkeypatch, capsys):
    """Bug class: a channel installed under its own name instead of its version, a binary that is not executable, or the old versions left to pile up (each is about 300 MB)."""
    monkeypatch.setattr(host, "_open_url", release_site(BINARY))
    assert host.install_claude_code(str(tmp_path), "stable") == (NEW, OLD, [])
    assert sorted(path.name for path in installed.iterdir()) == [NEW, "current"]
    assert (installed / "current").read_text() == NEW + "\n" and (installed / NEW / "claude").read_bytes() == BINARY
    assert (installed / NEW / "claude").stat().st_mode & 0o777 == 0o755
    assert host.claude_code_setting(str(tmp_path)) == {"installed": NEW, "tested": host.CLAUDE_CODE_VERSION, "problem": None}
