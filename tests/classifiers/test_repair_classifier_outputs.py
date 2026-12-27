"""The re-parse modes of `repair_classifier_outputs.py`: the report counts what differs between a classifier file and its new language detection file, and the repair carries the new file's ids, authors and subreddits into a copy of the classifier file, refusing any row it cannot match to exactly one new row."""

import sys
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

import repair_classifier_outputs as rco

SUFFIX = "_emo"
CLF_SCHEMA = {"id": pl.String, "dataset": pl.String, "retrieved_utc": pl.Int64, "author": pl.String, "subreddit": pl.String, "joy": pl.Float32}
LIN_SCHEMA = {"id": pl.String, "dataset": pl.String, "retrieved_utc": pl.Int64, "author": pl.String, "subreddit": pl.String, "body": pl.String, "lang": pl.String}


def _write(root, folder, name, rows, schema):
    path = root / folder / "comments" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=schema, orient="row").write_parquet(path)
    return path


def _clf(root, rows):
    """Classifier rows: (id, retrieved_utc, author, subreddit, joy)."""
    return _write(root, "clf", f"RC_2026-09{SUFFIX}.parquet", [(i, "2026-09", r, a, s, j) for i, r, a, s, j in rows], CLF_SCHEMA)


def _lin(root, rows, folder="lin", schema=LIN_SCHEMA):
    """Language detection rows: (id, retrieved_utc, author, subreddit, lang)."""
    return _write(root, folder, "RC_2026-09_lingua.parquet", [(i, "2026-09", r, a, s, "text", lg) for i, r, a, s, lg in rows], schema)


def _repair(root):
    return rco.reparse_main(["reparse-repair", str(root / "clf"), str(root / "out"), "--lingua-dir", str(root / "lin"), "--suffix", SUFFIX])


def _out(root):
    return root / "out" / "comments" / f"RC_2026-09{SUFFIX}.parquet"


def test_cut_id_restored_from_the_one_matching_longer_id(tmp_path):
    clf = _clf(tmp_path, [("abc1234", 100, "u1", "s1", 0.5), ("zzz0001", 101, "u2", "s2", 0.25)])
    _lin(tmp_path, [
        ("abc1234other1", 100, "someone", "s1", "en"),  # starts with the cut id but another author
        ("zzz0001", 101, "u2", "s2", "en"),
        ("abc1234xyzabc", 100, "u1", "s1", "en"),
    ])
    assert _repair(tmp_path) == 0
    out = pl.read_parquet(_out(tmp_path))
    assert out["id"].to_list() == ["abc1234xyzabc", "zzz0001"]
    assert out["joy"].to_list() == [0.5, 0.25]
    assert pq.ParquetFile(_out(tmp_path)).schema_arrow == pq.ParquetFile(clf).schema_arrow


def test_ambiguous_cut_id_refused_with_no_output(tmp_path, capsys):
    _clf(tmp_path, [("abc1234", 100, "u1", "s1", 0.5)])
    _lin(tmp_path, [("abc1234xyzabc", 100, "u1", "s1", "en"), ("abc1234xyzabd", 100, "u1", "s1", "en")])
    assert _repair(tmp_path) == 1
    assert not _out(tmp_path).exists()
    assert not list((tmp_path / "out" / "comments").glob("*.temp"))
    printed = capsys.readouterr().out
    assert "match several longer ids" in printed and "'abc1234'" in printed


def test_empty_text_author_made_null(tmp_path):
    _clf(tmp_path, [("a1", 100, "", "s1", 0.5), ("a2", 101, "u2", "s2", 0.25)])
    _lin(tmp_path, [("a1", 100, None, "s1", "en"), ("a2", 101, "u2", "s2", "en")])
    assert _repair(tmp_path) == 0
    assert pl.read_parquet(_out(tmp_path))["author"].to_list() == [None, "u2"]


def test_id_in_new_file_with_another_author_refused_with_no_output(tmp_path, capsys):
    # A cut id that equals a real 7-character id of another comment must not take that comment's author.
    _clf(tmp_path, [("abc1234", 100, "u1", "s1", 0.5)])
    _lin(tmp_path, [("abc1234", 100, "someone", "s1", "en"), ("abc1234xyzabc", 100, "u1", "s1", "en")])
    assert _repair(tmp_path) == 1
    assert not _out(tmp_path).exists()
    printed = capsys.readouterr().out
    assert "have their id in the new file with another author, subreddit or retrieval time" in printed
    assert "author='u1'" in printed and "new file: author='someone'" in printed


def test_cut_id_with_null_retrieved_utc_on_both_sides_matched(tmp_path):
    _clf(tmp_path, [("abc1234", None, "", "s1", 0.5)])
    _lin(tmp_path, [("abc1234xyzabc", None, None, "s1", "en"), ("abc1234xyzabd", 5, None, "s1", "en")])
    assert _repair(tmp_path) == 0
    out = pl.read_parquet(_out(tmp_path))
    assert out.select("id", "author", "retrieved_utc").rows() == [("abc1234xyzabc", None, None)]


def test_report_counts(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(rco, "BUCKET_ROWS", 2)  # several hash buckets on a tiny file
    clf = _clf(tmp_path, [
        ("a1", 100, "u1", "s1", 0.1),     # equal
        ("a2", 101, "", "s2", 0.2),       # author '' against null
        ("a3", 102, "u3", "", 0.3),       # subreddit '' against null
        ("a4", 103, "u4", "s4", 0.4),     # author renamed, retrieved_utc differs, lang now outside the list
        ("a5", None, "u5", "s5", 0.5),    # null retrieved_utc on both sides is equal
        ("abc1234", 105, "u6", "s6", 0.6),  # cut id: not in the new file
    ])
    lin = _lin(tmp_path, [
        ("a1", 100, "u1", "s1", "en"),
        ("a2", 101, None, "s2", "en"),
        ("a3", 102, "u3", None, "en"),
        ("a4", 999, "other", "s4", "de"),
        ("a5", None, "u5", "s5", None),
        ("abc1234xyzabc", 105, "u6", "s6", "en"),
    ])
    old = _lin(tmp_path, [
        ("a1", 100, "u1", "s1", "en"),
        ("a2", 101, "", "s2", "fr"),   # moved into the list
        ("a4", 103, "u4", "s4", "en"),  # moved out of the list
        ("a5", None, "u5", "s5", None),
        ("abc1234", 105, "u6", "s6", "en"),
    ], folder="old")

    res = rco.report_file(clf, lin, ["en"], old, bucket_rows=2)
    assert res["rows"] == 6
    assert (res["missing"], res["missing_examples"]) == (1, ["abc1234"])
    assert res["diff"] == {"author": 2, "subreddit": 1, "retrieved_utc": 1}
    assert res["empty_vs_null"] == {"author": 1, "subreddit": 1}
    assert res["outside"] == 2  # a4 (de) and a5 (null lang)
    assert (res["lang_changed"], res["moved_in"], res["moved_out"]) == (2, 1, 1)

    argv = ["reparse-report", str(tmp_path / "clf"), "--lingua-dir", str(tmp_path / "lin"), "--suffix", SUFFIX, "--languages", "en", "--old-lingua-dir", str(tmp_path / "old")]
    assert rco.reparse_main(argv) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2 and lines[1].startswith("TOTAL: 1 files compared")
    assert "author 2 (''/null 1)" in lines[0] and "columns id:" in lines[0]


def test_64_bit_retrieved_utc_against_32_bit_compared_by_value(tmp_path):
    clf = _clf(tmp_path, [("abc1234", 100, "u1", "s1", 0.5), ("a2", 101, "u2", "s2", 0.25), ("a3", 102, "u3", "s3", 0.75)])
    lin = _lin(tmp_path, [("abc1234xyzabc", 100, "u1", "s1", "en"), ("a2", 101, "u2", "s2", "en"), ("a3", 102, "u3", "s3", "en")],
               schema={**LIN_SCHEMA, "retrieved_utc": pl.Int32})
    assert _repair(tmp_path) == 0
    out = pl.read_parquet(_out(tmp_path))
    assert out["id"].to_list() == ["abc1234xyzabc", "a2", "a3"]
    assert pq.ParquetFile(_out(tmp_path)).schema_arrow == pq.ParquetFile(clf).schema_arrow  # retrieved_utc stays int64

    _lin(tmp_path, [("abc1234xyzabc", 100, "u1", "s1", "en"), ("a2", 101, "u2", "s2", "en"), ("a3", 999, "u3", "s3", "en")],
         schema={**LIN_SCHEMA, "retrieved_utc": pl.Int32})
    res = rco.report_file(clf, lin)
    assert res["diff"]["retrieved_utc"] == 1
    assert not any("retrieved_utc" in note for note in res["notes"])
