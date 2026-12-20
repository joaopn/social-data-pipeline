"""A language Lingua gives a confidence of 0.0 is not stored: for a text without letters Lingua returns every language at 0.0 in no stable order, so storing the first entries stored an arbitrary language.

The Lingua backend is not installed in the test environment: a stand-in detector returns fixed confidence lists.
"""

import enum
from types import SimpleNamespace

import polars as pl
import pytest

from social_data_pipeline.classifiers import lingua as lingua_mod


FakeLanguage = enum.Enum("Language", ["ENGLISH", "GERMAN"])


def _conf(code, value):
    return SimpleNamespace(language=SimpleNamespace(iso_code_639_1=SimpleNamespace(name=code)), value=value)


# Confidence lists by text, as the detector returns them (best first).
RESULTS = {
    "🥰🥰🥰🤩🤩": [_conf("HR", 0.0), _conf("TR", 0.0), _conf("EN", 0.0)],
    # The second confidence is above 0 and rounds to 0.0 at 4 decimals: as stored it is 0.0, so no second language.
    "only english words": [_conf("EN", 0.99996), _conf("DE", 0.00004)],
    "mixed words here": [_conf("EN", 0.7), _conf("DE", 0.3)],
}


class _StandInDetector:
    def compute_language_confidence_values_in_parallel(self, texts):
        return [RESULTS[t] for t in texts]


@pytest.fixture
def lingua_output(monkeypatch, tmp_path):
    monkeypatch.setattr(lingua_mod, "LINGUA_AVAILABLE", True)
    monkeypatch.setattr(lingua_mod, "Language", FakeLanguage)
    monkeypatch.setattr(lingua_mod, "_get_detector", lambda *a, **k: _StandInDetector())
    path = tmp_path / "RC_2024-01.parquet"
    pl.DataFrame({
        "dataset": ["2024-01"] * 3,
        "id": ["a1", "a2", "a3"],
        "body": list(RESULTS),
    }).write_parquet(path)
    output = tmp_path / "output" / "lingua" / "comments" / "RC_2024-01_lingua.parquet"
    config = {
        "languages": ["english", "german"],
        "min_chars": 5,
        "workers": 1,
        "text_columns": {"comments": ["body"]},
        "mandatory_fields": ["dataset", "id"],
    }
    lingua_mod.process_csv(str(path), str(output), "comments", config)
    return {row["id"]: row for row in pl.read_parquet(output).to_dicts()}


def test_zero_best_confidence_stores_no_language(lingua_output):
    row = lingua_output["a1"]
    assert (row["lang"], row["lang_prob"], row["lang2"], row["lang2_prob"]) == (None, None, None, None)
    assert row["lang_chars"] == 5


def test_zero_second_confidence_stores_no_second_language(lingua_output):
    row = lingua_output["a2"]
    assert (row["lang"], row["lang_prob"], row["lang2"], row["lang2_prob"]) == ("en", 1.0, None, None)


def test_ordinary_text_keeps_both_languages(lingua_output):
    row = lingua_output["a3"]
    assert (row["lang"], row["lang2"]) == ("en", "de")
    assert row["lang_prob"] == pytest.approx(0.7)
    assert row["lang2_prob"] == pytest.approx(0.3)
