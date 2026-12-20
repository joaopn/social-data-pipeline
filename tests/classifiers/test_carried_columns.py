"""A column the classifier output must carry (a platform mandatory field or a configured `fields` entry) that the input lacks fails the file instead of being left out of the output.

Neither the Lingua backend nor the GPU libraries are installed in the test environment: the check runs before either is needed.
"""

import enum

import polars as pl
import pytest

from social_data_pipeline.classifiers import lingua as lingua_mod
from social_data_pipeline.classifiers.transformer import TransformerClassifier


FakeLanguage = enum.Enum("Language", ["ENGLISH", "GERMAN"])


@pytest.fixture
def parsed_file(tmp_path):
    """A parsed comments file without the `author` column."""
    path = tmp_path / "RC_2024-01.parquet"
    pl.DataFrame({
        "dataset": ["2024-01", "2024-01"],
        "id": ["a1", "a2"],
        "body": ["some text here", "more text here"],
    }).write_parquet(path)
    return path


@pytest.mark.parametrize("mandatory,fields,prefer_lingua,missing", [
    (["dataset", "id", "subreddit"], [], True, "subreddit"),
    (["dataset", "id"], ["author"], False, "author"),
])
def test_lingua_fails_on_missing_carried_column(monkeypatch, tmp_path, parsed_file, mandatory, fields, prefer_lingua, missing):
    monkeypatch.setattr(lingua_mod, "LINGUA_AVAILABLE", True)
    monkeypatch.setattr(lingua_mod, "Language", FakeLanguage)
    output = tmp_path / "output" / "lingua" / "comments" / "RC_2024-01_lingua.parquet"
    config = {
        "languages": ["english"],
        "min_chars": 5,
        "workers": 1,
        "text_columns": {"comments": ["body"]},
        "mandatory_fields": mandatory,
        "fields": fields,
        "prefer_lingua": prefer_lingua,
    }

    with pytest.raises(ValueError, match=f"'{missing}'") as excinfo:
        lingua_mod.process_csv(str(parsed_file), str(output), "comments", config)

    assert str(parsed_file) in str(excinfo.value)
    assert not output.exists()


def test_transformer_fails_on_missing_field_column(tmp_path, parsed_file):
    classifier = TransformerClassifier(
        "toxic",
        {"model": "org/model", "suffix": "_toxic", "fields": ["author"]},
        {"mandatory_fields": ["dataset", "id"], "text_columns": {"comments": ["body"]}},
    )
    output = tmp_path / "output" / "toxic" / "comments" / "RC_2024-01_toxic.parquet"

    with pytest.raises(ValueError, match="'author'") as excinfo:
        classifier.process_csv(str(parsed_file), str(output), "comments", {})

    assert str(parsed_file) in str(excinfo.value)
    assert not output.exists()
