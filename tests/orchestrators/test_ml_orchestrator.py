"""The ml orchestrator's one-shot run: its exit code and the language list check, driven through `main()` with the config loaders and the Lingua file step stubbed."""

import enum
import sys

import pytest

import social_data_pipeline.orchestrators.ml as ml
from social_data_pipeline.classifiers import lingua as lingua_mod
from social_data_pipeline.core.config import ConfigurationError


FakeLanguage = enum.Enum("Language", ["ENGLISH", "GERMAN"])


@pytest.fixture
def lingua_run(monkeypatch, tmp_path):
    """Set up a one-shot lingua run over one parsed file; returns (configure, processed files)."""
    processed = []

    def configure(languages, fail):
        config = {
            "processing": {"data_types": ["comments"], "watch_interval": 0},
            "cpu_classifiers": ["lingua"],
            "text_columns": {"comments": ["body"]},
            "remove_strings": [],
            "remove_patterns": [],
            "fields": [],
            "lingua": {"suffix": "_lingua", "languages": languages, "workers": 1, "file_workers": 1, "min_chars": 5},
        }

        def no_ingest_profile(*args, **kwargs):
            raise ConfigurationError("not configured")

        def process_csv(input_csv, output_csv, data_type, config):
            processed.append(input_csv)
            if fail:
                raise RuntimeError("boom")

        monkeypatch.setattr(ml, "load_config", lambda **kwargs: config)
        monkeypatch.setattr(ml, "load_profile_config", no_ingest_profile)
        monkeypatch.setattr(ml, "load_platform_config", lambda *a, **kw: {"file_format": "parquet", "mandatory_fields": ["dataset", "id"]})
        monkeypatch.setattr(ml, "detect_parsed_files", lambda *a, **kw: [(str(tmp_path / "RC_2024-01.parquet"), "RC_2024-01", "comments")])
        monkeypatch.setattr(lingua_mod, "LINGUA_AVAILABLE", True)
        monkeypatch.setattr(lingua_mod, "Language", FakeLanguage)
        monkeypatch.setattr(lingua_mod, "process_csv", process_csv)

    monkeypatch.setenv("PROFILE", "lingua")
    monkeypatch.setenv("RAYON_NUM_THREADS", "1")
    monkeypatch.delenv("CLASSIFIER", raising=False)
    monkeypatch.delenv("FILE_FILTER", raising=False)
    monkeypatch.setattr(sys, "argv", ["ml"])
    return configure, processed


@pytest.mark.parametrize("fail", [True, False])
def test_one_shot_run_exits_1_when_a_file_failed(lingua_run, fail):
    configure, processed = lingua_run
    configure(["english"], fail=fail)

    if fail:
        with pytest.raises(SystemExit) as excinfo:
            ml.main()
        assert excinfo.value.code == 1
    else:
        ml.main()
    assert len(processed) == 1


def test_unknown_language_stops_the_run_before_any_file(lingua_run):
    configure, processed = lingua_run
    configure(["english", "klingon"], fail=False)

    with pytest.raises(ConfigurationError, match="'klingon'") as excinfo:
        ml.main()

    assert "remove the entry" in str(excinfo.value)
    assert processed == []
