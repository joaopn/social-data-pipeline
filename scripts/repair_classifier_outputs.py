#!/usr/bin/env python3
"""Repair transformer classifier output parquet files.

Historical classifier outputs have two defects:
  1. Wrong dtypes: score columns (and, in CSV-era files, every column) were
     written as strings. Score columns become Float32; passthrough columns
     are cast to the types declared in the source's platform.yaml
     (field_types), the pipeline's single source of truth.
  2. Missing retrieved_utc: files classified after commit a8350a5 dropped the
     column. It is re-joined from the matching lingua output file on `id`.

Column order is normalized to: mandatory_fields, upsert_order_field, remaining
passthrough columns in file order, then score columns in file order.
Files with LABEL_* score columns (broken model metadata) are skipped and
reported — they contain no recoverable data.

Reads from INPUT_DIR/<data_type>/*.parquet, writes the repaired files under
OUTPUT_DIR/<data_type>/ with the same names (never in place). Existing
output files are skipped, so interrupted runs can be resumed. Row counts are
verified after every write.

Usage:
    python scripts/repair_classifier_outputs.py \
        /mnt/datasets/sdp/output/reddit/go_emotions \
        /mnt/datasets/sdp/output/reddit/go_emotions_repaired \
        --platform-config config/sources/reddit/platform.yaml \
        --lingua-dir /mnt/datasets/sdp/output/reddit/lingua \
        --suffix _emotions_en

Two further modes compare classifier outputs with a new language detection run made from a corrected parse, and carry its ids, authors and subreddits into the classifier outputs. They are chosen by the first argument; the scores, `dataset`, `retrieved_utc`, the column order and every column's type of a classifier file stay as they are.

`reparse-report` changes nothing on disk. For each classifier file it prints one line: its row count, how many of its ids the new language detection file lacks (with up to 5 examples), how many rows differ from the new file in `author`, `subreddit` and `retrieved_utc` (an empty text against null is a difference, counted again in its own sub-count), how many rows now have a `lang` outside `--languages`, and, with `--old-lingua-dir`, how many rows of the two language detection files have a different `lang` and how many of them moved into or out of `--languages`. Then its columns with their Arrow types, and a total line. It exits with 0 whatever it finds.

`reparse-repair` writes a repaired copy of each classifier file (all of the folder, or the files named after the output folder). A row agrees with a row of the new language detection file when both have the same `author` and `subreddit` (an empty text in the classifier file equals null) and the same `retrieved_utc` (null equals null). A row whose id is in the new file must agree with that file's row, and then takes its `author` and `subreddit`. A row whose id is not there takes `id`, `author` and `subreddit` from the one row of the new file whose id starts with it and agrees with it. A row whose id is in the new file but which does not agree with it, a row with no such longer match or with several, two rows taking the same new id, or a new id another row already holds stops the file: nothing is written for it, up to 5 such rows are named, and the run exits with 1 at the end. Outputs go to a separate folder, existing outputs are skipped and row counts are checked after every write.

Both modes read only the columns they need, in hash buckets of the ids, so memory follows the bucket size, not the file size. Two integer columns of different widths (`retrieved_utc` as a 64-bit integer in a classifier file and a 32-bit one in a new file) are compared by value; any other type difference between the two files is not compared in the report and stops the file in the repair.

Usage:
    python scripts/repair_classifier_outputs.py reparse-report \
        /mnt/datasets/sdp/output/reddit/go_emotions \
        --lingua-dir /mnt/datasets/sdp/output/reddit/lingua \
        --suffix _emotions_en \
        --languages en \
        --old-lingua-dir /mnt/datasets/sdp/output/reddit/lingua_old

    python scripts/repair_classifier_outputs.py reparse-repair \
        /mnt/datasets/sdp/output/reddit/go_emotions \
        /mnt/datasets/sdp/output/reddit/go_emotions_reparsed \
        --lingua-dir /mnt/datasets/sdp/output/reddit/lingua \
        --suffix _emotions_en \
        RC_2026-09_emotions_en.parquet
"""

import argparse
import sys
import time
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

# Columns appended by the lingua classifier (may appear in outputs downstream
# of lingua). Everything not in the platform universe or here is a score.
LINGUA_COLUMNS = {
    'lang': pl.String,
    'lang_prob': pl.Float32,
    'lang2': pl.String,
    'lang2_prob': pl.Float32,
    'lang_chars': pl.Int64,
}


def yaml_type_to_polars(type_def) -> pl.DataType:
    """Map platform.yaml field_types entries to polars dtypes.

    Integer types map to Int64 to match what the parse profile writes.
    """
    if isinstance(type_def, list):
        return pl.String  # ['char', n] / ['varchar', n]
    return {
        'integer': pl.Int64,
        'bigint': pl.Int64,
        'boolean': pl.Boolean,
        'float': pl.Float64,
    }.get(type_def, pl.String)  # 'text' and anything else


def load_platform_types(platform_yaml: Path) -> tuple:
    """Return (target_dtypes, ordered_priority_cols) from platform.yaml.

    target_dtypes covers every column the platform can pass through a
    classifier (mandatory_fields + all per-data-type fields + lingua columns).
    ordered_priority_cols = mandatory_fields + upsert_order_field, used to
    normalize output column order.
    """
    cfg = yaml.safe_load(platform_yaml.read_text())
    field_types = cfg.get('field_types', {})
    mandatory = cfg.get('mandatory_fields', [])
    order_field = cfg.get('upsert_order_field')

    universe = list(mandatory)
    for fields in (cfg.get('fields') or {}).values():
        universe += fields or []
    if order_field:
        universe.append(order_field)

    targets = {c: yaml_type_to_polars(field_types.get(c, 'text')) for c in universe}
    targets.update(LINGUA_COLUMNS)

    priority = list(mandatory)
    if order_field and order_field not in priority:
        priority.append(order_field)
    return targets, priority


def parquet_row_count(path: Path) -> int:
    return pq.ParquetFile(path).metadata.num_rows


class LinguaCursor:
    """Forward-only cursor supplying retrieved_utc from a lingua output file.

    The classifier output is a row-filtered subset of the same parsed input
    the lingua run consumed, and both preserve input row order — so the
    classifier's ids are an ordered subsequence of the lingua file's ids
    (verified on real data). That lets each classifier batch be satisfied
    from a small sliding window of lingua rows.

    A whole-file hash join is NOT a viable alternative here: polars falls
    back to materializing the joined result, which at these row counts
    (~265M) reached 122 GB RSS and got the process OOM-killed. This cursor
    holds only the current window (tens of MB).

    Self-validating: if the subsequence assumption is ever violated (an id
    is missing or out of order), it raises rather than emitting a wrong
    retrieved_utc.
    """

    def __init__(self, path: Path, read_rows: int = 2_000_000):
        self._batches = pq.ParquetFile(path).iter_batches(
            batch_size=read_rows, columns=["id", "retrieved_utc"])
        self._window = None
        self._name = path.name

    def _extend(self) -> bool:
        try:
            batch = next(self._batches)
        except StopIteration:
            return False
        df = pl.from_arrow(batch)
        self._window = df if self._window is None else pl.concat([self._window, df])
        return True

    def take(self, ids: pl.Series) -> pl.Series:
        """Return retrieved_utc aligned row-for-row with `ids`."""
        if len(ids) == 0:
            return pl.Series("retrieved_utc", [], dtype=pl.Int64)

        last = ids[-1]
        # Grow the window until this batch's final id is inside it. Because
        # ids are an ordered subsequence, every earlier id in the batch is
        # then also within the window.
        while self._window is None or not (self._window["id"] == last).any():
            if not self._extend():
                raise ValueError(
                    f"{self._name} exhausted before matching classifier id {last!r} — "
                    "classifier/lingua row order or id sets do not correspond")

        out = pl.DataFrame({"id": ids}).join(
            self._window, on="id", how="left", maintain_order="left")
        if out["retrieved_utc"].null_count():
            raise ValueError(
                f"classifier ids not found in {self._name} window — "
                "classifier/lingua row order or id sets do not correspond")

        # Advance past the matched region so the window stays small.
        pos = self._window.with_row_index("_i").filter(pl.col("id") == last)["_i"][0]
        self._window = self._window.slice(pos + 1)
        return out["retrieved_utc"]


def build_cast_expr(name: str, current: pl.DataType, target: pl.DataType) -> pl.Expr:
    """Cast expression for one column; empty strings become null first.

    Casts are strict: unexpected junk in a numeric column aborts the file
    instead of silently producing nulls.
    """
    col = pl.col(name)
    if current == target:
        return col
    if current == pl.String:
        col = pl.when(pl.col(name) == "").then(None).otherwise(pl.col(name))
    return col.cast(target, strict=True).alias(name)


def repair_file(in_path: Path, out_path: Path, lingua_file: Path,
                target_dtypes: dict, priority_cols: list,
                batch_rows: int = 1_000_000, compression: str = "zstd") -> str:
    """Repair one classifier parquet file. Returns a status string.

    Reads batches with pyarrow, casts/joins per batch with polars, and
    writes through pyarrow's ParquetWriter (dictionary encoding on,
    ~batch_rows rows per row group). Rounded scores have at most ~10k
    distinct values, so dictionary pages keep them near ~2 bytes/row —
    polars' sink_parquet writes them PLAIN (4 bytes/row) in many small
    row groups, which inflates the output well past the all-string input.

    Memory is bounded by ~batch_rows, not by file size: the retype path
    streams one buffer at a time, and the enrich path pulls retrieved_utc
    from a LinguaCursor whose sliding window is trimmed after every batch.
    Measured peak on a 38M-row enrich: ~4 GB (the previous whole-file join
    reached 122 GB on a 265M-row file and was OOM-killed). Lower
    batch_rows if you need a smaller footprint.
    """
    pf = pq.ParquetFile(in_path)
    schema = dict(pl.scan_parquet(in_path).collect_schema())
    cols = list(schema)

    if any(c.startswith("LABEL_") for c in cols):
        return "SKIP_LABEL"

    passthrough = [c for c in cols if c in target_dtypes]
    scores = [c for c in cols if c not in target_dtypes]
    if not scores:
        raise ValueError(f"No score columns found in {in_path.name}")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = out_path.with_suffix(".parquet.temp")
    enriched = False

    if "retrieved_utc" in target_dtypes and "retrieved_utc" not in cols:
        if not lingua_file.is_file():
            raise FileNotFoundError(f"No lingua file to enrich from: {lingua_file}")
        lingua_schema = pl.scan_parquet(lingua_file).collect_schema()
        if "retrieved_utc" not in lingua_schema.names():
            raise ValueError(f"retrieved_utc missing from lingua file {lingua_file.name}")
        passthrough.append("retrieved_utc")
        schema["retrieved_utc"] = lingua_schema["retrieved_utc"]
        enriched = True

    exprs = {c: build_cast_expr(c, schema[c], target_dtypes[c]) for c in passthrough}
    exprs.update({c: build_cast_expr(c, schema[c], pl.Float32) for c in scores})

    # Canonical order: mandatory + order field first, then remaining
    # passthrough in file order, then scores in file order.
    ordered = [c for c in priority_cols if c in exprs]
    ordered += [c for c in passthrough if c not in ordered]
    ordered += scores
    ordered_exprs = [exprs[c] for c in ordered]

    writer = None
    rows_out = 0
    cursor = LinguaCursor(lingua_file) if enriched else None
    try:
        def write_df(df: pl.DataFrame):
            nonlocal writer, rows_out
            table = df.select(ordered_exprs).to_arrow()
            if writer is None:
                writer = pq.ParquetWriter(temp_path, table.schema, compression=compression)
            writer.write_table(table)
            rows_out += len(table)

        # Coalesce reader batches to batch_rows so output row groups stay large.
        buf, buf_rows = [], 0
        for batch in pf.iter_batches(batch_size=batch_rows):
            df = pl.from_arrow(batch)
            if cursor is not None:
                df = df.with_columns(cursor.take(df["id"]).alias("retrieved_utc"))
            buf.append(df)
            buf_rows += len(df)
            if buf_rows >= batch_rows:
                write_df(pl.concat(buf))
                buf, buf_rows = [], 0
        if buf:
            write_df(pl.concat(buf))
        if writer is not None:
            writer.close()
            writer = None
        rows_in = parquet_row_count(in_path)
        if rows_in != rows_out:
            raise ValueError(
                f"Row count mismatch for {in_path.name}: {rows_in} in, {rows_out} out")
        temp_path.rename(out_path)
    except BaseException:
        if writer is not None:
            writer.close()
        temp_path.unlink(missing_ok=True)
        raise

    return "ENRICHED" if enriched else "RETYPED"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("input_dir", type=Path,
                    help="Classifier output dir with <data_type>/ subdirs (e.g. .../output/reddit/go_emotions)")
    ap.add_argument("output_dir", type=Path,
                    help="Destination dir; <data_type>/ structure is mirrored. Must differ from input_dir.")
    ap.add_argument("--platform-config", type=Path, required=True,
                    help="Source platform.yaml providing field_types (dtype authority) and column order")
    ap.add_argument("--lingua-dir", type=Path, required=True,
                    help="Lingua output dir used as the retrieved_utc source for enrichment")
    ap.add_argument("--suffix", required=True,
                    help="Classifier filename suffix (e.g. _emotions_en), stripped to find the lingua file")
    ap.add_argument("--lingua-suffix", default="_lingua",
                    help="Lingua filename suffix (default: _lingua)")
    ap.add_argument("--compression", default="zstd", choices=["zstd", "snappy"],
                    help="Parquet codec for repaired files (default: zstd, ~25%% smaller than snappy)")
    args = ap.parse_args()

    if args.output_dir.resolve() == args.input_dir.resolve():
        print("Error: output_dir must differ from input_dir (files are never repaired in place).")
        return 1

    target_dtypes, priority_cols = load_platform_types(args.platform_config)

    data_types = sorted(p.name for p in args.input_dir.iterdir() if p.is_dir())
    if not data_types:
        print(f"Error: no <data_type> subdirectories in {args.input_dir}")
        return 1

    counts = {"RETYPED": 0, "ENRICHED": 0, "SKIP_LABEL": 0, "SKIP_EXISTS": 0,
              "REDO_BAD": 0, "FAILED": 0}
    failures = []
    start = time.time()

    # A SIGKILL (e.g. the OOM killer) bypasses the in-process cleanup, so a
    # previous run can leave partial temps behind. They are never valid output.
    stale = [p for dt in data_types
             for p in (args.output_dir / dt).glob("*.temp")] if args.output_dir.is_dir() else []
    for p in stale:
        print(f"  removing stale temp from an interrupted run: {p.name}")
        p.unlink(missing_ok=True)

    for data_type in data_types:
        files = sorted((args.input_dir / data_type).glob("*.parquet"))
        print(f"== {data_type}: {len(files)} files")
        for f in files:
            out_path = args.output_dir / data_type / f.name
            if out_path.exists():
                # Don't trust an existing output blindly: a run killed mid-write,
                # or one from an older/buggy version, can leave a file that is
                # present but wrong. Re-do anything whose row count doesn't match
                # the source. (Cheap: parquet footer read, no data scan.)
                try:
                    ok = parquet_row_count(out_path) == parquet_row_count(f)
                except Exception:
                    ok = False
                if ok:
                    counts["SKIP_EXISTS"] += 1
                    continue
                print(f"  {f.name}: existing output is incomplete/unreadable — redoing")
                counts["REDO_BAD"] += 1
                out_path.unlink(missing_ok=True)
            if not f.stem.endswith(args.suffix):
                print(f"  {f.name}: does not end with '{args.suffix}', skipping")
                continue
            base = f.stem[: -len(args.suffix)]
            lingua_file = args.lingua_dir / data_type / f"{base}{args.lingua_suffix}.parquet"
            t0 = time.time()
            try:
                status = repair_file(f, out_path, lingua_file, target_dtypes, priority_cols,
                                     compression=args.compression)
            except Exception as e:
                counts["FAILED"] += 1
                failures.append((f, e))
                print(f"  {f.name}: FAILED — {e}")
                continue
            counts[status] += 1
            if status == "SKIP_LABEL":
                print(f"  {f.name}: LABEL_* columns (broken output), skipped — reclassify this file")
            else:
                print(f"  {f.name}: {status.lower()} in {time.time() - t0:.1f}s")

    print(f"\nDone in {(time.time() - start) / 60:.1f} min: "
          f"{counts['RETYPED']} retyped, {counts['ENRICHED']} enriched, "
          f"{counts['SKIP_LABEL']} broken (LABEL_*), {counts['SKIP_EXISTS']} already done, "
          f"{counts['REDO_BAD']} redone (bad existing), {counts['FAILED']} failed")
    if failures:
        print("\nFailed files:")
        for f, e in failures:
            print(f"  {f}: {e}")
    return 1 if failures else 0


# ---------------------------------------------------------------------------
# Re-parse modes: reparse-report and reparse-repair
# ---------------------------------------------------------------------------

REPARSE_MODES = ("reparse-report", "reparse-repair")
COMPARED_COLUMNS = ("author", "subreddit", "retrieved_utc")
TEXT_COLUMNS = ("author", "subreddit")
# Largest file's rows per hash bucket of the ids. Each bucket is one pass over the needed columns of every file involved; memory follows this number, not the file size.
BUCKET_ROWS = 10_000_000
EXAMPLES = 5


_INTEGER_KINDS = {"Int8": (True, 8), "Int16": (True, 16), "Int32": (True, 32), "Int64": (True, 64),
                  "UInt8": (False, 8), "UInt16": (False, 16), "UInt32": (False, 32), "UInt64": (False, 64)}


def _common_type(a: pl.DataType, b: pl.DataType):
    """The type two columns are compared in: their own when equal; for two integer types of different widths, the wider one when it holds every value of the other; None for any other difference. Polars reads Parquet `string`, `large_string` and `string_view` all as String, so those never differ here."""
    if a == b:
        return a
    ka, kb = _INTEGER_KINDS.get(str(a)), _INTEGER_KINDS.get(str(b))
    if ka is None or kb is None:
        return None
    (signed_a, bits_a), (signed_b, bits_b) = ka, kb
    if signed_a == signed_b:
        return a if bits_a > bits_b else b
    if signed_a and bits_a > bits_b:
        return a
    if signed_b and bits_b > bits_a:
        return b
    return None


def _widen(df: pl.DataFrame, types: dict) -> pl.DataFrame:
    """Cast the columns whose type differs from their comparison type (a lossless integer widening, see _common_type)."""
    casts = [pl.col(c).cast(t, strict=True) for c, t in types.items() if c in df.columns and df.schema[c] != t]
    return df.with_columns(casts) if casts else df


def _bucket_count(paths, bucket_rows: int | None) -> int:
    rows = max(parquet_row_count(p) for p in paths)
    bucket_rows = bucket_rows or BUCKET_ROWS
    return max(1, -(-rows // bucket_rows))


def _read_bucket(path: Path, columns, k: int, n: int, row_index: bool = False) -> pl.DataFrame:
    """Read `columns` of the rows whose id falls in hash bucket k of n (with their row number in `_row` when asked)."""
    lf = pl.scan_parquet(path, row_index_name="_row" if row_index else None)
    lf = lf.select((["_row"] if row_index else []) + list(columns))
    if n > 1:
        lf = lf.filter(pl.col("id").hash(seed=0) % n == k)
    return lf.collect(engine="streaming")


def _in_list(col: str, languages) -> pl.Expr:
    """True when the language is in the list; a null language is not in it."""
    return pl.col(col).is_not_null() & pl.col(col).is_in(list(languages))


def _paired_files(classifier_dir: Path, lingua_dir: Path, suffix: str, lingua_suffix: str):
    """Return (classifier file, language detection file or None) pairs, matched by name as the retype mode matches them."""
    pairs = []
    for data_type in sorted(p.name for p in classifier_dir.iterdir() if p.is_dir()):
        for f in sorted((classifier_dir / data_type).glob("*.parquet")):
            if not f.stem.endswith(suffix):
                pairs.append((f, None))
                continue
            base = f.stem[: -len(suffix)]
            pairs.append((f, lingua_dir / data_type / f"{base}{lingua_suffix}.parquet"))
    return pairs


def report_file(clf: Path, new_lingua: Path, languages=None, old_lingua: Path | None = None,
                bucket_rows: int | None = None) -> dict:
    """Compare one classifier file with its new language detection file (and the older one, if given). Changes nothing on disk."""
    pf = pq.ParquetFile(clf)
    res = {
        "rows": pf.metadata.num_rows,
        "columns": [(f.name, str(f.type)) for f in pf.schema_arrow],
        "missing": 0, "missing_examples": [],
        "diff": {}, "empty_vs_null": {},
        "outside": None, "lang_changed": None, "moved_in": None, "moved_out": None,
        "notes": [],
    }
    clf_schema = pl.scan_parquet(clf).collect_schema()
    new_schema = pl.scan_parquet(new_lingua).collect_schema()
    for name, schema in ((clf.name, clf_schema), (new_lingua.name, new_schema)):
        if "id" not in schema:
            raise ValueError(f"no id column in {name}")

    compared, types = [], {}
    for c in COMPARED_COLUMNS:
        if c not in clf_schema or c not in new_schema:
            res["notes"].append(f"{c} not compared (not in both files)")
        elif _common_type(clf_schema[c], new_schema[c]) is None:
            res["notes"].append(f"{c} not compared (type {clf_schema[c]} here, {new_schema[c]} in the new file)")
        else:
            compared.append(c)
            types[c] = _common_type(clf_schema[c], new_schema[c])
            res["diff"][c] = 0
            if c in TEXT_COLUMNS:
                res["empty_vs_null"][c] = 0

    want_lang = bool(languages) or old_lingua is not None
    if want_lang and "lang" not in new_schema:
        raise ValueError(f"no lang column in {new_lingua.name}")
    if old_lingua is not None and "lang" not in pl.scan_parquet(old_lingua).collect_schema():
        raise ValueError(f"no lang column in {old_lingua.name}")
    if languages:
        res["outside"] = 0
    if old_lingua is not None:
        res["lang_changed"] = 0
        if languages:
            res["moved_in"] = res["moved_out"] = 0

    paths = [clf, new_lingua] + ([old_lingua] if old_lingua is not None else [])
    n = _bucket_count(paths, bucket_rows)
    multi_rows = 0
    for k in range(n):
        c = _widen(_read_bucket(clf, ["id"] + compared, k, n, row_index=True), types)
        new = _widen(_read_bucket(new_lingua, ["id"] + compared + (["lang"] if want_lang else []), k, n), types)

        missing = c.join(new.select("id"), on="id", how="anti")
        res["missing"] += len(missing)
        need = EXAMPLES - len(res["missing_examples"])
        if need > 0:
            res["missing_examples"] += missing.sort("_row")["id"].head(need).to_list()

        j = c.join(new, on="id", how="inner", suffix="_new").unique()
        multi_rows += j.filter(pl.col("_row").is_duplicated())["_row"].n_unique()
        for col in compared:
            a, b = pl.col(col), pl.col(f"{col}_new")
            res["diff"][col] += j.select(a.ne_missing(b).sum()).item()
            if col in TEXT_COLUMNS:
                ev = (a.eq_missing("") & b.is_null()) | (a.is_null() & b.eq_missing(""))
                res["empty_vs_null"][col] += j.select(ev.sum()).item()
        if languages:
            res["outside"] += j.select((~_in_list("lang", languages)).sum()).item()

        if old_lingua is not None:
            old = _read_bucket(old_lingua, ["id", "lang"], k, n).unique()
            jj = new.select("id", "lang").unique().join(old, on="id", how="inner", suffix="_old")
            jj = jj.filter(pl.col("lang").ne_missing(pl.col("lang_old")))
            res["lang_changed"] += len(jj)
            if languages:
                in_new, in_old = _in_list("lang", languages), _in_list("lang_old", languages)
                res["moved_in"] += jj.select((in_new & ~in_old).sum()).item()
                res["moved_out"] += jj.select((~in_new & in_old).sum()).item()

    if multi_rows:
        res["notes"].append(f"{multi_rows:,} rows match an id held by several different rows of the new file (each pair compared)")
    return res


def _format_report_line(res: dict) -> str:
    parts = [f"rows {res['rows']:,}"]
    ex = f" (e.g. {', '.join(map(str, res['missing_examples']))})" if res["missing_examples"] else ""
    parts.append(f"ids not in new {res['missing']:,}{ex}")
    for col in COMPARED_COLUMNS:
        if col not in res["diff"]:
            parts.append(f"{col} -")
        elif col in res["empty_vs_null"]:
            parts.append(f"{col} {res['diff'][col]:,} (''/null {res['empty_vs_null'][col]:,})")
        else:
            parts.append(f"{col} {res['diff'][col]:,}")
    if res["outside"] is not None:
        parts.append(f"lang outside list {res['outside']:,}")
    if res["lang_changed"] is not None:
        moved = f" (into list {res['moved_in']:,}, out of list {res['moved_out']:,})" if res["moved_in"] is not None else ""
        parts.append(f"lang changed vs old {res['lang_changed']:,}{moved}")
    parts += res["notes"]
    parts.append("columns " + " ".join(f"{name}:{typ}" for name, typ in res["columns"]))
    return " | ".join(parts)


def run_report(args) -> int:
    languages = [x.strip() for x in args.languages.split(",") if x.strip()] if args.languages else None
    if not args.classifier_dir.is_dir():
        print(f"Error: {args.classifier_dir} is not a folder")
        return 1
    pairs = _paired_files(args.classifier_dir, args.lingua_dir, args.suffix, args.lingua_suffix)
    total = {"files": 0, "rows": 0, "missing": 0, "diff": {}, "empty_vs_null": {},
             "outside": 0, "lang_changed": 0, "moved_in": 0, "moved_out": 0,
             "no_lingua": 0, "no_old_lingua": 0, "unreadable": 0}
    for f, lingua_file in pairs:
        label = f"{f.parent.name}/{f.name}"
        if lingua_file is None:
            print(f"{label}: name does not end with '{args.suffix}', not compared")
            continue
        if not lingua_file.is_file():
            print(f"{label}: no language detection file ({lingua_file})")
            total["no_lingua"] += 1
            continue
        old = None
        if args.old_lingua_dir is not None:
            old = args.old_lingua_dir / lingua_file.parent.name / lingua_file.name
            if not old.is_file():
                total["no_old_lingua"] += 1
                old_missing, old = old, None
        try:
            res = report_file(f, lingua_file, languages, old)
        except Exception as e:
            print(f"{label}: could not be compared: {e}")
            total["unreadable"] += 1
            continue
        if args.old_lingua_dir is not None and old is None:
            res["notes"].append(f"no older language detection file ({old_missing})")
        print(f"{label}: {_format_report_line(res)}")
        total["files"] += 1
        total["rows"] += res["rows"]
        total["missing"] += res["missing"]
        for key in ("diff", "empty_vs_null"):
            for col, v in res[key].items():
                total[key][col] = total[key].get(col, 0) + v
        for key in ("outside", "lang_changed", "moved_in", "moved_out"):
            total[key] += res[key] or 0

    parts = [f"{total['files']} files compared", f"rows {total['rows']:,}", f"ids not in new {total['missing']:,}"]
    for col in COMPARED_COLUMNS:
        if col in total["diff"]:
            sub = f" (''/null {total['empty_vs_null'][col]:,})" if col in total["empty_vs_null"] else ""
            parts.append(f"{col} {total['diff'][col]:,}{sub}")
    if languages:
        parts.append(f"lang outside list {total['outside']:,}")
    if args.old_lingua_dir is not None:
        moved = f" (into list {total['moved_in']:,}, out of list {total['moved_out']:,})" if languages else ""
        parts.append(f"lang changed vs old {total['lang_changed']:,}{moved}")
    parts.append(f"{total['no_lingua']} without a language detection file")
    if args.old_lingua_dir is not None:
        parts.append(f"{total['no_old_lingua']} without an older one")
    parts.append(f"{total['unreadable']} not comparable")
    print("TOTAL: " + " | ".join(parts))
    return 0


class RepairRefused(ValueError):
    """A classifier file whose rows cannot all be matched; nothing is written for it."""


def _refuse(reason: str, rows: pl.DataFrame, total: int | None = None) -> RepairRefused:
    shown = rows.sort("_row").head(EXAMPLES)
    lines = [f"{len(rows) if total is None else total:,} rows {reason}"]
    for r in shown.iter_rows(named=True):
        line = "    row {_row}: id={id!r} author={author!r} subreddit={subreddit!r} retrieved_utc={retrieved_utc!r}".format(**r)
        if "author_new" in r:
            line += " | new file: author={author_new!r} subreddit={subreddit_new!r} retrieved_utc={retrieved_utc_new!r}".format(**r)
        lines.append(line)
    return RepairRefused("\n".join(lines))


def _same_as_new() -> pl.Expr:
    """True when a classifier row agrees with the new row joined to it (columns suffixed `_new`): same author and subreddit, the classifier file's empty text equal to null, and same retrieved_utc, null equal to null."""
    def blank_is_null(c):
        return pl.when(pl.col(c) == "").then(None).otherwise(pl.col(c))
    return (blank_is_null("author").eq_missing(pl.col("author_new"))
            & blank_is_null("subreddit").eq_missing(pl.col("subreddit_new"))
            & pl.col("retrieved_utc").eq_missing(pl.col("retrieved_utc_new")))


def reparse_repair_file(clf: Path, new_lingua: Path, out_path: Path, bucket_rows: int | None = None,
                        batch_rows: int = 1_000_000, compression: str = "zstd") -> dict:
    """Write a copy of one classifier file with `id`, `author` and `subreddit` taken from the new language detection file. Raises RepairRefused, writing nothing, when a row cannot be matched to exactly one new row."""
    need = ["id", *COMPARED_COLUMNS]
    clf_schema = pl.scan_parquet(clf).collect_schema()
    new_schema = pl.scan_parquet(new_lingua).collect_schema()
    types = {}
    for c in need:
        for name, schema in ((clf.name, clf_schema), (new_lingua.name, new_schema)):
            if c not in schema:
                raise ValueError(f"no {c} column in {name}")
        types[c] = _common_type(clf_schema[c], new_schema[c])
        if types[c] is None:
            raise ValueError(f"{c} is {clf_schema[c]} in {clf.name} but {new_schema[c]} in {new_lingua.name}")
    for c in ("id", *TEXT_COLUMNS):
        if clf_schema[c] != pl.String:
            raise ValueError(f"{c} is {clf_schema[c]} in {clf.name}, text expected")

    n = _bucket_count([clf, new_lingua], bucket_rows)
    changes, unmatched = [], []
    multi, multi_n, differing, differing_n = [], 0, [], 0
    for k in range(n):
        c = _widen(_read_bucket(clf, need, k, n, row_index=True), types)
        new = _widen(_read_bucket(new_lingua, need, k, n), types)
        j = c.join(new, on="id", how="inner", suffix="_new").unique()
        several = j.filter(pl.col("_row").is_duplicated()).unique("_row")
        multi_n += len(several)
        multi.append(several.sort("_row").head(EXAMPLES).select("_row", *need))
        j = j.filter(pl.col("_row").is_unique())
        # A row whose id is in the new file is accepted only when it agrees with the new row; it never falls through to prefix matching.
        other = j.filter(~_same_as_new())
        differing_n += len(other)
        differing.append(other.sort("_row").head(EXAMPLES))
        changed = j.filter(pl.col("author").ne_missing(pl.col("author_new"))
                           | pl.col("subreddit").ne_missing(pl.col("subreddit_new")))
        changes.append(changed.select("_row", "id", author="author_new", subreddit="subreddit_new"))
        unmatched.append(c.join(new.select("id"), on="id", how="anti"))

    if multi_n:
        raise _refuse("have an id held by several different rows of the new file", pl.concat(multi), multi_n)
    if differing_n:
        raise _refuse("have their id in the new file with another author, subreddit or retrieval time", pl.concat(differing), differing_n)

    u = pl.concat(unmatched)
    restored = 0
    if len(u):
        cands = []
        for length in sorted(x for x in u["id"].str.len_chars().unique().to_list() if x):
            prefixes = u.filter(pl.col("id").str.len_chars() == length)["id"].unique()
            cands.append(_widen(
                pl.scan_parquet(new_lingua).select(need)
                .filter((pl.col("id").str.len_chars() > length) & pl.col("id").str.slice(0, length).is_in(prefixes.implode()))
                .with_columns(_prefix=pl.col("id").str.slice(0, length))
                .collect(engine="streaming"), types))
        cand = pl.concat(cands).unique() if cands else pl.DataFrame(schema={**types, "_prefix": pl.String})
        m = u.join(cand, left_on="id", right_on="_prefix", how="inner", suffix="_new").filter(_same_as_new())
        counts = u.join(m.group_by("_row").len(), on="_row", how="left")
        none = counts.filter(pl.col("len").is_null())
        if len(none):
            raise _refuse("are not in the new file and match no longer id there", none)
        several = counts.filter(pl.col("len") > 1)
        if len(several):
            raise _refuse("are not in the new file and match several longer ids there", several)

        taken = m.select("_row", id="id_new", author="author_new", subreddit="subreddit_new")
        twice = taken.filter(pl.col("id").is_duplicated())
        if len(twice):
            raise _refuse("would take the same new id", u.join(twice.select("_row"), on="_row"))
        held = (pl.scan_parquet(clf, row_index_name="_row").select("_row", *need)
                .filter(pl.col("id").is_in(taken["id"].implode())).collect(engine="streaming"))
        if len(held):
            clash = u.join(taken.join(held.select("id"), on="id").select("_row"), on="_row")
            raise _refuse("would take a new id another row of the file already holds", clash)
        changes.append(taken)
        restored = len(taken)

    changes = pl.concat(changes).sort("_row")
    rows_col = changes["_row"]

    pf = pq.ParquetFile(clf)
    schema = pf.schema_arrow
    replaced = ["id", *TEXT_COLUMNS]
    out_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = out_path.with_suffix(".parquet.temp")
    temp_path.unlink(missing_ok=True)
    writer = None
    rows_out = 0
    try:
        writer = pq.ParquetWriter(temp_path, schema, compression=compression)
        for batch in pf.iter_batches(batch_size=batch_rows):
            table = pa.Table.from_batches([batch], schema=schema)
            lo = rows_col.search_sorted(rows_out, side="left")
            hi = rows_col.search_sorted(rows_out + len(table), side="left")
            if hi > lo:
                sub = changes.slice(lo, hi - lo).with_columns(_hit=pl.lit(True))
                df = (pl.from_arrow(table.select(replaced))
                      .with_row_index("_row", offset=rows_out)
                      .join(sub, on="_row", how="left", suffix="_new", maintain_order="left"))
                for name in replaced:
                    col = df.select(pl.when(pl.col("_hit")).then(pl.col(f"{name}_new")).otherwise(pl.col(name)))
                    field = schema.field(name)
                    table = table.set_column(schema.get_field_index(name), field,
                                             col.to_series().to_arrow().cast(field.type))
            writer.write_table(table)
            rows_out += len(table)
        writer.close()
        writer = None
        rows_in = parquet_row_count(clf)
        if rows_in != rows_out or parquet_row_count(temp_path) != rows_in:
            raise ValueError(f"Row count mismatch for {clf.name}: {rows_in} in, {rows_out} out")
        temp_path.rename(out_path)
    except BaseException:
        if writer is not None:
            writer.close()
        temp_path.unlink(missing_ok=True)
        raise
    return {"rows": rows_out, "ids_restored": restored, "rows_changed": len(changes)}


def run_repair(args) -> int:
    if not args.classifier_dir.is_dir():
        print(f"Error: {args.classifier_dir} is not a folder")
        return 1
    if args.output_dir.resolve() == args.classifier_dir.resolve():
        print("Error: output_dir must differ from classifier_dir (files are never repaired in place).")
        return 1
    pairs = _paired_files(args.classifier_dir, args.lingua_dir, args.suffix, args.lingua_suffix)
    if args.files:
        wanted = {Path(x).name for x in args.files}
        unknown = sorted(wanted - {f.name for f, _ in pairs})
        if unknown:
            print(f"Error: not in {args.classifier_dir}: {', '.join(unknown)}")
            return 1
        pairs = [(f, lf) for f, lf in pairs if f.name in wanted]

    failures = []
    done = skipped = 0
    start = time.time()
    for f, lingua_file in pairs:
        label = f"{f.parent.name}/{f.name}"
        out_path = args.output_dir / f.parent.name / f.name
        if out_path.exists():
            print(f"  {label}: output exists, skipped")
            skipped += 1
            continue
        if lingua_file is None:
            print(f"  {label}: does not end with '{args.suffix}', skipping")
            continue
        if not lingua_file.is_file():
            failures.append(label)
            print(f"  {label}: FAILED — no language detection file ({lingua_file})")
            continue
        t0 = time.time()
        try:
            st = reparse_repair_file(f, lingua_file, out_path)
        except Exception as e:
            failures.append(label)
            print(f"  {label}: FAILED, nothing written — {e}")
            continue
        done += 1
        print(f"  {label}: {st['rows']:,} rows, {st['ids_restored']:,} ids restored, "
              f"{st['rows_changed']:,} rows changed, in {time.time() - t0:.1f}s")

    print(f"\nDone in {(time.time() - start) / 60:.1f} min: {done} written, {skipped} already done, {len(failures)} failed")
    if failures:
        print("\nFailed files:")
        for label in failures:
            print(f"  {label}")
    return 1 if failures else 0


def reparse_main(argv) -> int:
    ap = argparse.ArgumentParser(prog="repair_classifier_outputs.py", description="Compare classifier outputs with a new language detection run and carry its ids, authors and subreddits into them.")
    sub = ap.add_subparsers(dest="mode", required=True)

    def common(p):
        p.add_argument("classifier_dir", type=Path, help="Classifier output folder with <data_type>/ subfolders (e.g. .../output/reddit/go_emotions)")

    def lingua(p):
        p.add_argument("--lingua-dir", type=Path, required=True, help="New language detection output folder, made from the corrected parse")
        p.add_argument("--suffix", required=True, help="Classifier file name suffix (e.g. _emotions_en), stripped to find the language detection file")
        p.add_argument("--lingua-suffix", default="_lingua", help="Language detection file name suffix (default: _lingua)")

    rep = sub.add_parser("reparse-report", help="Print what differs between each classifier file and its new language detection file; changes nothing.")
    common(rep)
    lingua(rep)
    rep.add_argument("--languages", help="Comma-separated languages the classifier supports (e.g. en,de): count the rows whose new lang is outside them")
    rep.add_argument("--old-lingua-dir", type=Path, help="Older language detection output folder: count the rows whose lang changed")

    rpr = sub.add_parser("reparse-repair", help="Write copies of the classifier files with ids, authors and subreddits from the new language detection files.")
    common(rpr)
    rpr.add_argument("output_dir", type=Path, help="Destination folder; <data_type>/ structure is mirrored. Must differ from classifier_dir.")
    rpr.add_argument("files", nargs="*", help="Classifier file names to repair (default: every file of the folder)")
    lingua(rpr)

    args = ap.parse_args(argv)
    return run_report(args) if args.mode == "reparse-report" else run_repair(args)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] in REPARSE_MODES:
        sys.exit(reparse_main(sys.argv[1:]))
    sys.exit(main())
