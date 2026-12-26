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

A run finds the dumps in `DUMPS_PATH/<source>/<data_type>/`, decompresses them into `EXTRACTED_PATH/<source>/<data_type>/`, and parses them into `PARSED_PATH/<source>/<data_type>/`. Reddit parsing adds deletion detection, base-36 id conversion and format compatibility (see [Reddit dumps](reddit.md)); custom sources get field extraction (see [Your own data and Hugging Face](custom-data.md)). Every source's rows are checked against the declared field types, and a file with a value that does not fit is not written (see [How parse checks every row](#how-parse-checks-every-row)). The phases in detail are in [Pipeline and data folders](../architecture/pipeline.md#the-parse-phases).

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

The output format is set by `file_format` in `platform.yaml`: `parquet` (setup's default) or `csv`. Parse refuses a source whose `platform.yaml` has no `file_format` or another value. Column order: `dataset`, then the parser's mandatory fields (Reddit: `id`; custom platforms: none), then the data type's `fields` in config order.

| Format | What you get |
|--------|--------------|
| Parquet (default for new sources) | Typed columns with the declared widths (`integer` and `float` are 32-bit, `bigint` is 64-bit), with null bytes stripped |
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

## How parse checks every row

Before it reads any file, parse checks the source's `platform.yaml` and refuses to start when:

- a type in `field_types` is not one of the seven forms in the table below;
- a column it would write has no type: the data type's `mandatory_fields` plus its `fields`, each looked up by the last segment of a dotted name (`user.name` takes the type of `name`);
- `file_format` is missing, or is not `csv` or `parquet`;
- for the Reddit platform, `field_types` or a `fields` list still names `is_deleted`, which `is_available` replaced (see [Data parsed with is_deleted](reddit.md#data-parsed-with-is_deleted)).

The run stops (with exit code 1; in watch mode it prints the error and tries again at the next check) with an error that names every problem and what to set, for example:

```
social_data_pipeline.core.config.ConfigurationError: Cannot type the parsed columns:
  field_types.score is 'int': set it to one of integer, bigint, float, boolean, text, ['char', N] or ['varchar', N] with N a positive whole number in the platform.yaml of source 'mydata'
  column 'user.name' of posts has no type: add 'name' under field_types in the platform.yaml of source 'mydata', as one of integer, bigint, float, boolean, text, ['char', N] or ['varchar', N] with N a positive whole number
```

Then every row read from JSON input, for every source, passes one check: each value is empty (null, or a field the record does not have) or exactly of its column's declared type. Nothing is converted: a number given as text, a float given to an integer column, or 1 given to a boolean column does not fit. The only exceptions are the Reddit parser's [named conversions](reddit.md#named-conversions).

| Type | A value fits when it is |
|------|-------------------------|
| `integer` | A whole number from -2,147,483,648 to 2,147,483,647 (32 bits) |
| `bigint` | A whole number within 64 bits |
| `float` | A number written with a decimal point or an exponent (`0.5`, `2.0`, `1e3`), finite and within the 32-bit float range (about ±3.4 × 10^38). A number written without them, such as `1`, is a whole number and does not fit |
| `boolean` | `true` or `false` |
| `text` | A text |
| `['char', N]`, `['varchar', N]` | A text of at most N characters. With CSV output the length is counted after escaping, where a newline or a backslash takes two characters |

A value that does not fit is counted under its field, the kind of value found and the type expected, with the first one as an example (cut to 100 characters, followed by the record's `id` when the source writes one). The row is not written, and reading goes on to the end of the file, so one run shows every kind of problem the file holds. The same count takes three kinds of line that give no row:

| Field | Found | What it is |
|-------|-------|------------|
| `(line)` | `invalid JSON` | A line that is not valid JSON. It is also written to `parsing_errors_<data_type>.log`, next to the output in `PARSED_PATH/<source>/<data_type>/` |
| `(line)` | `not an object` | A line that is valid JSON but not an object (an array or a number, for example) |
| `id` | `missing` | A Reddit record whose `id` is missing, null or empty text |

When a file ends with any count, parse prints the rows that passed, the input counts below, and a table of the counts; it writes no output file for it, goes on with the other files, and the run ends with exit code 1 (outside watch mode). For a Reddit comments file with a few problems it looks like this:

```
[sdp] RC_2024-01: Rows: 0
[sdp] Blank lines skipped: 1
[sdp] RC_2024-01.parquet: 6 values or lines refused (a value not of its column's type, or a line that cannot be read); the file is not written
[sdp]   field             found          expected                 count  example
[sdp]   score             text           integer                      1  '12' (id abc1234)
[sdp]   controversiality  integer        0 or 1                       1  2 (id abc1235)
[sdp]   edited            float          a time in whole seconds      1  1704070000.5 (id abc1236)
[sdp]   (line)            invalid JSON   a JSON object                1  'not json at all'
[sdp]   (line)            not an object  a JSON object                1  '[1,2,3]'
[sdp]   id                missing        a non-empty id               1  '{"body":"no id"}'
```

A Reddit record that one of the parser's rules refuses (`controversiality` and `edited` above) is counted under that rule alone, and its other values are not checked: correcting it can bring the record's other problems to light at the next run.

**Reading the input lines.** Only a line feed ends a record: a carriage return inside a record stays part of it. Bytes that are not valid UTF-8 are replaced by the replacement character (U+FFFD), NUL characters are removed and blank lines are skipped. None of these fails a file; each count that is not zero is printed after the file, for example:

```
[sdp] RC_2024-02 -> RC_2024-02.parquet
[sdp] Rows: 2, Output: 0.00 GB
[sdp] Bytes not valid UTF-8, replaced by U+FFFD: 1
[sdp] NUL characters removed: 1
[sdp] Blank lines skipped: 1
```

**CSV and Parquet input.** Custom sources that read CSV or Parquet files are not checked row by row: each column is cast to its declared type, and a value that cannot be cast (a number out of the range of an `integer` column, for example) fails the file with an error that names the file and the column. No output is written for it. The CSV reader takes each column's kind from the first rows of the file, and a later value it cannot read as that kind becomes empty before the cast, without a message.

### When a file fails

The failed file has no output, so the next run parses it again; correct the cause first.

| The table shows | What to do |
|-----------------|------------|
| Values of the wrong kind or size in a field whose type is too narrow for the data (whole numbers beyond 32 bits in an `integer` column, longer texts than a `varchar` allows) | Change the field's type in `field_types` of `config/sources/<name>/platform.yaml` (`bigint`, `text`), or take the field out of the data type's `fields` if you do not need it. A database table already made with the old type keeps it |
| Values of a kind the column should never hold | The input is not what the source's config expects: check the field in the input, and correct the input or the config |
| `invalid JSON` or `not an object` lines | Look at the lines in `parsing_errors_<data_type>.log` (invalid JSON only) or the example. Correct or remove them in the decompressed file in `EXTRACTED_PATH/<source>/<data_type>/`, or delete that file so that the next run decompresses the dump again |

Then parse only that file again, for example `python sdp.py run parse --source reddit --filter "RC_2024-01"`.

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
