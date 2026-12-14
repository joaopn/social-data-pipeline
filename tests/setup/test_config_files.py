"""Tests for the configuration files the web UI's config editor reaches: `sdp config list|show|set` (`sdp.py` `get_config_list`, `get_config_file`, `do_config_set`, and the one listing rule they share).

The contracts pinned here, each test naming the bug class it catches:

- Only regular `.yaml` and `.conf` files at most two folders below config/ are listed, never through a symbolic link, never the setup state or a `user.yaml`; only override files are editable.
- A save is refused before anything is written for a shipped default and for YAML text that does not parse (with its line and column); a valid save replaces the file and keeps its mode.
"""

from __future__ import annotations

import os

import pytest

import sdp


@pytest.fixture
def config(tmp_path, monkeypatch):
    """A deployment folder whose config/ holds one file of every kind the listing rule decides on."""
    root = tmp_path.resolve() / "d"
    folder = root / "config"
    for name, text in {
        "ml/gpu_classifiers.yaml": "toxic: {type: x}\n",
        "ml/user.yaml": "a: 1\n",
        "sources/reddit/ml.yaml": "a: 1\n",
        "sources/reddit/deep/x.yaml": "a: 1\n",
        "db/postgres.yaml": "a: 1\n",
        "db/.env": "A=1\n",
        "postgres/postgresql.conf": "x = 1\n",
        "postgres/postgresql.local.conf": "x = 2\n",
        "jobs/config.local.yaml": "a: 1\n",
        "jobs/entrypoint.sh": "#!/bin/sh\n",
        "setup_state.yaml": "a: 1\n",
    }.items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    os.symlink("../../ml/gpu_classifiers.yaml", folder / "sources" / "reddit" / "link.yaml")
    os.symlink("ml", folder / "linked")
    monkeypatch.setattr(sdp, "ROOT", root)
    monkeypatch.setattr(sdp, "CONFIG_DIR", folder)
    return folder


def test_only_regular_config_files_near_the_top_are_listed_and_only_overrides_are_editable(config):
    """Bug class: the editor reaching a file through a symbolic link (a shipped default, or a file outside config/), a script, an environment file, the setup state or a `user.yaml`, or a shipped default offered as editable."""
    assert sdp.get_config_list() == {"files": [
        {"name": "db/postgres.yaml", "editable": True},
        {"name": "jobs/config.local.yaml", "editable": True},
        {"name": "ml/gpu_classifiers.yaml", "editable": False},
        {"name": "postgres/postgresql.conf", "editable": False},
        {"name": "postgres/postgresql.local.conf", "editable": True},
        {"name": "sources/reddit/ml.yaml", "editable": True},
    ]}
    assert sdp.get_config_file(file="ml/gpu_classifiers.yaml") == {"name": "ml/gpu_classifiers.yaml", "editable": False, "text": "toxic: {type: x}\n"}
    for name in ("sources/reddit/link.yaml", "linked/gpu_classifiers.yaml", "ml/user.yaml", "jobs/entrypoint.sh"):
        with pytest.raises(sdp.ActionError):
            sdp.get_config_file(file=name)


def test_a_save_is_refused_before_writing_for_a_default_or_broken_yaml_and_otherwise_replaces_the_file(config, capsys):
    """Bug class: a shipped default overwritten from the browser, YAML that no longer parses written to a file the pipeline then fails on (or refused without saying where), or a save that changes the file's mode."""
    default = config / "ml" / "gpu_classifiers.yaml"
    source = config / "sources" / "reddit" / "ml.yaml"
    source.chmod(0o640)
    before = (default.read_bytes(), source.read_bytes())

    with pytest.raises(sdp.ActionError):
        sdp.do_config_set(file="ml/gpu_classifiers.yaml", text="toxic: {}\n")
    with pytest.raises(sdp.ActionError) as refused:
        sdp.do_config_set(file="sources/reddit/ml.yaml", text="a: 1\nb: [1, 2\n")
    assert refused.value.message == "the text is not valid YAML: line 3, column 1: expected ',' or ']', but got '<stream end>'"
    assert (default.read_bytes(), source.read_bytes()) == before

    assert sdp.do_config_set(file="sources/reddit/ml.yaml", text="a: 2\n") == 0
    assert source.read_text() == "a: 2\n" and source.stat().st_mode & 0o777 == 0o640
    assert sorted(path.name for path in source.parent.iterdir()) == ["deep", "link.yaml", "ml.yaml"]
    assert "Saved:" in capsys.readouterr().out
