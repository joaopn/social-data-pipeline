"""Tests for `source pending`: the getter that counts, per step a source has configured, the files a run would take if it were started now.

The runs themselves need databases and GPUs, so the counts are pinned against files laid out as the runs leave them. The base configuration is the repository's own; everything else lives in a temp folder the CLI is pointed at.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
import yaml

import sdp
import test_status_golden as golden

REPO_CONFIG = Path(sdp.__file__).resolve().parent / "config"
BASE_FOLDERS = ("parse", "lingua", "ml", "sr", "sr_ml", "mongo", "postgres", "postgres_ml")
PLATFORM = yaml.safe_dump({
    "data_types": ["submissions", "comments"], "file_format": "parquet",
    "file_patterns": {data_type: {"dump": rf"^{prefix}_(\d{{4}}-\d{{2}})\..+$", "json": rf"^{prefix}_(\d{{4}}-\d{{2}})$", "parquet": rf"^{prefix}_(\d{{4}}-\d{{2}})\.parquet$"} for data_type, prefix in (("submissions", "RS"), ("comments", "RC"))},
})


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A temp project with the repository's base configuration, the CLI pointed at it."""
    made = golden.Project(tmp_path.resolve() / "project")
    for folder in BASE_FOLDERS:
        shutil.copytree(REPO_CONFIG / folder, made.root / "config" / folder)
    golden.point_at(monkeypatch, made.root)
    return made


def put(project, stage, folder, *names):
    for name in names:
        project.write(f"data/{stage}/src/{folder}/{name}", "x")


def steps(capsys):
    """The steps of the source `src` as {step: (pending, done, not_readable)}, in order; the getter prints nothing."""
    [entry] = sdp.get_source_pending(name="src")["sources"]
    assert capsys.readouterr() == ("", "") and entry["not_readable"] is None
    return {step["step"]: (step["pending"], step["done"], step["not_readable"]) for step in entry["steps"]}


def test_dumps_with_a_lingua_output_are_not_left_to_parse(project, capsys):
    """Bug class: work left reported for files whose parsed copy was deleted after language detection, which a run skips by the lingua output (named with the source's own suffix); or a new dump not reported."""
    project.source("src", PLATFORM, ["parse", "lingua"])
    project.write("config/sources/src/lingua.yaml", "cpu_classifiers: {lingua: {suffix: _lang}}\n")
    put(project, "dumps", "comments", "RC_2024-01.zst", "RC_2024-02.zst")
    put(project, "output", "lingua/comments", "RC_2024-01_lang.parquet", "RC_2024-02_lang.parquet")
    before = sorted(project.root.rglob("*"))

    assert steps(capsys) == {"parse": (0, 2, None), "lingua": (0, 0, None)}
    assert sorted(project.root.rglob("*")) == before

    put(project, "dumps", "comments", "RC_2024-03.zst")
    assert steps(capsys)["parse"] == (1, 2, None)


def test_loads_and_classifiers_count_each_file_once_by_its_id(project, capsys):
    """Bug class: a figure that is not what the run would take: a failed file taken for loaded, a file counted once per folder it is in (dump, extracted, parsed), a classifier counted on data types outside its scope, a classifier-results load looking in the wrong folder or counting a classifier turned off for it, or the lingua files a load prefers left out."""
    project.source("src", PLATFORM, golden.ALL_PROFILES)
    project.write("config/sources/src/ml.yaml", "pipeline: {gpu_classifiers: [toxic_roberta, {name: go_emotions, data_types: [comments]}, multilingual_sentiment]}\n")
    project.write("config/sources/src/postgres.yaml", "pipeline: {processing: {prefer_lingua: false}}\n")
    project.write("config/sources/src/sr_ml.yaml", "services: {classifiers: {go_emotions: {source_dir: emotions}, multilingual_sentiment: {enabled: false}}}\n")
    put(project, "dumps", "comments", "RC_2024-01.zst", "RC_2024-02.zst", "RC_2024-03.zst")
    put(project, "extracted", "comments", "RC_2024-01", "RC_2024-02")
    put(project, "parsed", "comments", "RC_2024-02.parquet", "RC_2024-03.parquet")
    put(project, "output", "lingua/comments", "RC_2024-01_lingua.parquet", "RC_2024-02_lingua.parquet", "RC_2024-03_lingua.parquet")
    put(project, "output", "lingua/submissions", "RS_2024-01_lingua.parquet")
    put(project, "output", "lingua_ingest/comments", "RC_2024-01_lingua.parquet")
    put(project, "output", "toxic_roberta/comments", "RC_2024-01_toxicity_en.parquet")
    put(project, "output", "emotions/comments", "RC_2024-01_emotions_en.parquet", "RC_2024-02_emotions_en.parquet")
    put(project, "output", "multilingual_sentiment/comments", "RC_2024-01_sentiment.parquet")
    state = golden._state(["RC_2024-01"], [golden._failure("RC_2024-02", "x")])
    for database, profile in (("starrocks", "sr_ingest"), ("mongo", "mongo_ingest"), ("postgres", "postgres_ingest")):
        project.state(f"data/database/{database}", f"src_{profile}_comments", state)
    project.state("data/database/starrocks", "src_sr_ml_comments", golden._state(["toxic_roberta/RC_2024-01_toxicity_en"]))

    found = steps(capsys)

    assert list(found) == ["parse", "lingua", "ml.toxic_roberta", "ml.go_emotions", "ml.multilingual_sentiment", "sr_ingest", "mongo_ingest", "postgres_ingest", "sr_ml", "postgres_ml"]
    assert {step: counts[:2] for step, counts in found.items()} == {
        "parse": (0, 3), "lingua": (0, 2), "ml.toxic_roberta": (3, 1), "ml.go_emotions": (3, 0), "ml.multilingual_sentiment": (3, 1),
        # RS_2024-01 is left for the load that reads lingua's output; the other two have no file of it.
        "sr_ingest": (3, 1), "mongo_ingest": (2, 1), "postgres_ingest": (2, 1),
        # sr_ml: the two files of `emotions`. postgres_ml: lingua's own table, toxic_roberta and multilingual_sentiment, with no state file yet.
        "sr_ml": (2, 1), "postgres_ml": (3, 0),
    }


def test_a_step_that_cannot_be_read_leaves_the_others(project, capsys):
    """Bug class: one damaged state file or config of a step taking the figures of the other steps or of the next source with it, or read as "nothing loaded" so that every file shows as left."""
    project.source("src", PLATFORM, ["parse", "ml", "sr_ingest", "mongo_ingest"])
    project.source("zz", PLATFORM, ["parse"])
    project.write("config/sources/src/ml.yaml", golden.BROKEN_YAML)
    project.state("data/database/mongo", "src_mongo_ingest_comments", "{")
    put(project, "dumps", "comments", "RC_2024-01.zst")

    assert steps(capsys) == {"parse": (1, 0, None), "ml": (None, None, "the step's config cannot be read or used"), "sr_ingest": (0, 0, None), "mongo_ingest": (None, None, "the step's state file cannot be read")}

    data = sdp.get_source_pending()
    assert [step["pending"] for step in data["sources"][1]["steps"]] == [0]
    sdp.print_source_pending(data)
    assert "    mongo_ingest: not readable (the step's state file cannot be read)\n" in capsys.readouterr().out
