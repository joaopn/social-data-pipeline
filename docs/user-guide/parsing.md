---
title: "Parsing"
parent: "User guide"
nav_order: 6
---
# Parsing

The parse profile decompresses data dumps (`.zst`, `.gz`, `.xz`, `.tar.gz`) and parses JSON, CSV or Parquet input into typed Parquet or CSV files. It is the entry point of the pipeline: the classifiers and the PostgreSQL and StarRocks ingestion read its output.

## Running parse

```bash
python sdp.py run parse [--source <name>] [--filter <pattern>] [--no-skip-lingua-files]
```

The platform and the source are configured by `python sdp.py source add <name>`. When only one source is configured, `--source` is selected automatically.

| Option | What it does |
|--------|--------------|
| `--source`, `-s` | The source to parse |
| `--filter`, `-f` | Process only files whose file id matches this fnmatch glob |
| `--no-skip-lingua-files` | Also parse files that already have a lingua output, which parse skips by default (see [Files with a lingua output](#files-with-a-lingua-output)) |
| `--skip-lingua-files` | Skip files that already have a lingua output: the default, kept so existing scripts keep working |

`--filter` is useful when you add new data to an existing source, to parse only the new files without reprocessing everything:

```bash
python sdp.py run parse --source reddit --filter "*2024*"       # All 2024 months
python sdp.py run parse --source reddit --filter "RS_2024-*"    # 2024 submissions only
python sdp.py run parse --source reddit --filter "RC_2024-06"   # Single file
```

A run finds the dumps in `DUMPS_PATH/<source>/<data_type>/`, decompresses them into `EXTRACTED_PATH/<source>/<data_type>/`, and parses them into `PARSED_PATH/<source>/<data_type>/`. Reddit parsing adds deletion detection, base-36 id conversion and format compatibility (see [Reddit dumps](reddit.md)); custom sources get field extraction and type enforcement (see [Your own data and Hugging Face](custom-data.md)). The phases in detail are in [Pipeline and data folders](../architecture/pipeline.md#the-parse-phases).

## Output structure

```
PARSED_PATH/<source>/
├── submissions/
│   ├── RS_2024-01.parquet      # or .csv if file_format: csv
│   └── RS_2024-02.parquet
└── comments/
    ├── RC_2024-01.parquet
    └── RC_2024-02.parquet
```

The output format is set by `file_format` in `platform.yaml` (default `parquet`, alternate `csv`). Column order: `dataset`, then the parser's mandatory fields (Reddit: `id`; custom platforms: none), then the data type's `fields` in config order.

| Format | What you get |
|--------|--------------|
| Parquet (default for new sources) | Typed columns, with null bytes stripped |
| CSV (alternate, for external tool compatibility) | CSV with headers and full escape handling |

## Configuration

**Base config:** `config/parse/pipeline.yaml`. **Source overrides:** `config/sources/<name>/parse.yaml`.

| Option | Description | Default |
|--------|-------------|---------|
| `data_types` | Data types to process (must match keys in the platform's `fields` config) | `[]` (set via source config) |
| `parallel_mode` | Process multiple files in parallel | `true` |
| `parse_workers` | Number of parallel workers | `8` |
| `cleanup_temp` | Delete intermediate JSON files after parsing | `false` |
| `watch_interval` | Check for new files every N minutes (0 = run once) | `0` |

See [Configuration reference](configuration.md) for full details and the source override system.

## Parallel or sequential

| Mode | Behaviour |
|------|-----------|
| Parallel (`parallel_mode: true`) | All detected files are parsed concurrently, using `parse_workers` processes. |
| Sequential (`parallel_mode: false`) | Files are parsed one at a time. |

In both modes every dump is decompressed before parsing starts, so all extracted files are on disk at once; with `cleanup_temp: true` they are deleted once parsed (in parallel mode, only after the whole batch is parsed, and only if it succeeded).

## Values that do not fit

With JSON input, a value longer than its `['char', N]` or `['varchar', N]` field type is an error: the output file is not written, the run names the field and the value, and it exits with code 1 (outside watch mode).

## Resuming and reprocessing

A run skips work that is already done, so you can rerun parse safely:

| You have | Parse skips |
|----------|-------------|
| A decompressed file in `EXTRACTED_PATH/<source>/` | Decompressing its dump |
| An output file (`.parquet` or `.csv`) in `PARSED_PATH/<source>/` | Parsing its JSON |
| A lingua output in `OUTPUT_PATH/<source>/lingua/` | Decompressing and parsing it (unless `--no-skip-lingua-files`) |

To reprocess a file, delete its output file (or its JSON file); when it also has a lingua output, pass `--no-skip-lingua-files` too. The mechanics are in [Pipeline and data folders](../architecture/pipeline.md#how-parse-resumes).

## Files with a lingua output

In a `parse → lingua` pipeline the parsed file is only an intermediate. Once lingua has consumed it, you can delete `EXTRACTED_PATH/<source>/<data_type>/<id>` and `PARSED_PATH/<source>/<data_type>/<id>.{csv,parquet}` to reclaim disk: parse does not recreate them, because by default it also skips any compressed, extracted or parquet input file whose id already has a lingua output at `OUTPUT_PATH/<source>/lingua/<data_type>/<id><suffix>.{csv,parquet}`. The suffix is the source's `lingua.suffix` (default `_lingua`), the one the lingua run writes. A run that skips files this way says how many it skipped.

To parse those files anyway, pass `--no-skip-lingua-files`:

```bash
python sdp.py run parse --source reddit --no-skip-lingua-files
```

When `OUTPUT_PATH/<source>/lingua/` does not exist, nothing is skipped this way and the lingua config is not read; when it exists, a lingua config without `lingua.suffix` stops the run with an error naming it. `--no-skip-lingua-files` composes with `--filter`, cannot be combined with `--skip-lingua-files` and is rejected outside the parse profile. The web UI's parse form offers the same choice as the box "Also parse files that already have a lingua output".

## Watch mode

Set `watch_interval` to a value above 0 to check for new files every N minutes. This is useful for processing data as new dumps become available.
