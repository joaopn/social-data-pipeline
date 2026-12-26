---
title: "Platforms"
parent: "Architecture"
nav_order: 3
---
# Platforms

A platform is the code and config that turn one kind of raw record into typed rows: which files belong to which data type, which fields to extract, and any computed fields. There are two kinds: the built-in Reddit platform, with its own parser, and custom platforms, which are config only and share one generic parser. This page describes how a source gets its platform, the Reddit algorithms, the custom parser, the Hugging Face flow, and what adding a platform takes.

## How it connects

```mermaid
flowchart LR
    ADD["source add name"] --> PY["config/sources/name/platform.yaml"]
    ADD --> PO["config/sources/name/parse.yaml"]
    NAME{"source name is reddit"} -->|"yes"| RP["Reddit parser"]
    NAME -->|"no"| CP["Custom parser, PLATFORM custom/name"]
    DUMPS["data/dumps/source/type"] --> DEC["Decompress"]
    DEC --> EXT["data/extracted/source/type"]
    HF["source download"] --> DUMPS
    HF --> EXT
    EXT --> RP
    EXT --> CP
    PY --> RP
    PY --> CP
    RP --> PARSED["data/parsed/source/type"]
    CP --> PARSED
```

The source's name picks the parser; `platform.yaml` tells that parser which files, fields and types to use. Both parsers read `extracted/` and write `parsed/`.

## How a source gets its platform

| Term | What it is | Where it lives |
|------|------------|----------------|
| Source | One dataset with its own folders, config and database namespace (PostgreSQL schema, MongoDB and StarRocks database) | `config/sources/<name>/`, `data/*/<name>/` |
| Platform | The parser module used for a source's files | `social_data_pipeline/platforms/reddit/` or `platforms/custom/` |
| Data type | A category of records within a source, each with its own field list, folder and table | `data_types` and `fields` in `platform.yaml` |

The source name decides the platform. A source named `reddit` gets `PLATFORM=reddit`; every other name gets `PLATFORM=custom/<name>`. There is no platform question in `python sdp.py source add`: the name alone decides, in setup (`setup/source.py`), in `sdp.py` and in `setup/utils.py`. `python sdp.py run` passes `PLATFORM` to the container alongside `SOURCE`, which picks the config folder.

The parse profile delegates to a platform-specific parser based on the `PLATFORM` environment variable:

| Platform | Parser | What it does |
|----------|--------|--------------|
| `reddit` (default) | `social_data_pipeline/platforms/reddit/parser.py` | Availability at the stored retrieval time, removal names, the mark of restored records, base-36 id conversion, retrieval-time format compatibility, the split of `edited`, the advertising mark, the subreddit's advertising rating, four named conversions, lowercased `author` and `subreddit` (below) |
| `custom/<name>` | `social_data_pipeline/platforms/custom/parser.py` | JSON, CSV and Parquet parsing with configurable field extraction, the row type check for JSON input and a strict cast for CSV and Parquet input; Parquet input is used for Hugging Face datasets |

| | Reddit | Custom | Hugging Face |
|---|---|---|---|
| Created by | `python sdp.py source add reddit` | `python sdp.py source add <any other name>` | `python sdp.py source add <name> --hf <dataset_id>` |
| Parser | `platforms/reddit/parser.py` | `platforms/custom/parser.py` | The custom parser with `input_format: parquet` |
| Input | NDJSON dumps `RS_YYYY-MM.*` and `RC_YYYY-MM.*` in `submissions/` and `comments/` | NDJSON, CSV or Parquet, names matching the patterns set at setup | Parquet files fetched by `python sdp.py source download` |
| `dataset` column | The month from the file name (`RC_2024-01` gives `2024-01`) | The file's name without extension | The file's name without extension |
| Computed fields | `is_available`, `removal_type`, `was_initially_deleted`, `id10`, `is_edited`, `edited_on`, `is_ad`, `subreddit_ad_status`; `retrieved_utc` from older or newer field names | None | None |
| File patterns | From the template | Built from a glob you type at setup | Generated from the dataset's configs |

Every output starts with the `dataset` column (Reddit puts `id` right after it), followed by the fields configured for that data type.

## The row type check

Both parsers write values as the record holds them, with no cast, and every row passes one check before it is written (`RowTypeCheck` in `social_data_pipeline/core/parser.py`; for Parquet output `BatchedParquetWriter` runs it): each value is `None` or exactly the Python type of its column's declared type, within that type's bounds (a 32-bit or 64-bit integer, a finite 32-bit float, a text of at most N characters for `char(N)` and `varchar(N)`). A row with a mismatch is not written, and each mismatch is counted per field, kind of value found and type expected, with one example. A line that is not valid JSON (also written to `parsing_errors_<data_type>.log`), a line that is not a JSON object, and a Reddit record without an `id` join the same count, and so does a value that one of the Reddit parser's rules refuses (`WrongKind`). Reading goes on to the end of the file; when anything was counted, the table is printed, the temp file is removed and the file fails (`RowTypeError`). What the user sees is on [Parsing](../user-guide/parsing.md#how-parse-checks-every-row).

NDJSON input is read line by line with only a line feed ending a line; bytes that are not valid UTF-8 are replaced by U+FFFD, NUL characters removed and blank lines skipped, and the three counts are printed per file (`NdjsonLines`).

Before any file is read, the parse orchestrator refuses a `platform.yaml` whose `field_types` holds anything but the seven type forms, whose written columns (`mandatory_fields` plus the data type's `fields`, by the last segment of a dotted name) are not all typed, or whose `file_format` is missing or not `csv` or `parquet` (`validate_platform_types` in `social_data_pipeline/core/config.py`). Setup runs the same check on every `platform.yaml` it writes, so it never writes one that parse would refuse.

## Reddit

The Reddit parser adds computed fields and a few named conversions on top of field extraction, and lowercases `author` and `subreddit` when they are text. A field the record does not have stays `None` and is stored empty: no rule gives a missing field a default. The user-level meaning of each field is on [Reddit dumps](../user-guide/reddit.md).

### retrieved_utc format compatibility

The parser sets `retrieved_utc` to the first of these that is present; a missing key and null count as absent at every level:

| Priority | Format | Source |
|----------|--------|--------|
| 1 | New format (2023-11+) | `_meta.retrieved_2nd_on`, the second retrieval. A value of 0 counts as absent, and the rows that held it are counted and printed per file |
| 2 | Modern format | `retrieved_utc` |
| 3 | Old format | `retrieved_on` |
| 4 | Pre-2010 Arctic Shift dumps | No retrieval metadata exists, so the column ingests as NULL |

The database column is nullable because pre-2010 dumps genuinely lack retrieval timestamps; forcing `NOT NULL` would make every row from those dumps fail COPY. Deduplication treats NULL as smallest, so a real timestamp always wins over NULL when the same id appears across mixed-era dumps. See [Databases and ingestion](databases.md#fast-initial-load-new-tables) for the full ORDER BY.

### id10 (base-36 conversion)

Reddit ids are base-36 (digits 0-9 and letters a-z). The `id10` field holds the base-10 equivalent as a `bigint`, for applications that need numeric ids or sorting. It is computed only when `id10` is listed in the platform config `fields`, and only from an id made of digits and lowercase letters: any other id is refused by the rule and fails the file, and so does a value beyond 64 bits. `id` itself is `text` and stored whole, whatever its length.

### is_available, removal_type and was_initially_deleted (waterfall algorithms)

From 2023-11 on, the dumps merge two retrievals of a record, the second about 36 hours after the first, and most fields keep the value of the first. A mark of removal can therefore describe a removal that was undone by the second retrieval. The parser keeps the two questions apart, which removal was seen and whether the record was available at the stored retrieval time, and answers each with a waterfall: it checks several data sources in priority order, and the first match wins. At each level a missing key, null and (for text fields) empty text count as absent; a value of another kind is refused and fails the file.

**The removal** (`determine_removal_status`) runs once per record. It gives `removal_type`, and whether any level matched is an input of `is_available`. A record that matches no level gets an empty `removal_type`.

| Priority | Source field | Era | `removal_type` |
|----------|--------------|-----|----------------|
| 1 | `_meta.removal_type` | Both kinds, 2023-11+ | Its text, lowercased; `removed by reddit` becomes `reddit` |
| 2 | `_meta.was_deleted_later` (true) | Both kinds, 2023-11+ | Marks the record as deleted; the name comes from a later level, else `deleted` |
| 3 | `removed_by_category` | Submissions, 2019-09+ | Its text, lowercased |
| 4 | `spam` (true) | 2020+ | `reddit` |
| 5 | `removed` (true) | 2020+ | `removed` |
| 6 | `banned_by` | 2008-2018 | True or the text `true` (any case): `reddit`; `AutoModerator` (any case): `automod_filtered`; any other text: `moderator`; false counts as absent |
| 7 | `body` or `selftext` | All | Exactly `[removed]`: `removed`; exactly `[deleted]`: `deleted` |
| 8 | `author` | All | Exactly `[deleted]`: `deleted` |

The names stored are the source's own words: `deleted`, `author`, `moderator`, `reddit`, `anti_evil_ops`, `admin`, `automod_filtered`, `community_ops`, `content_takedown`, `copyright_takedown`, `trademark_takedown` and `removed`, plus any other category of levels 1 and 3 as it comes, lowercased. No category is folded into another, and none is guessed. On a restored record the name is that of the removal that was undone.

**The availability** (`determine_availability`) gives `is_available`, whether the record was available at the time stored in `retrieved_utc`. It is never empty:

| Priority | Condition | `is_available` |
|----------|-----------|----------------|
| 1 | `_meta.was_initially_deleted` is true, `_meta.was_deleted_later` is not true, and the text (`body` or `selftext`) is not exactly `[removed]` or `[deleted]`: the record was restored and not deleted again. The mark says that the record came back, the text says whether it is there; a marked record whose text is still `[removed]` or `[deleted]` goes on to level 2. The other fields that the removal levels read do not count here, because they hold the first retrieval | true |
| 2 | Any level of the removal waterfall matches | false |
| 3 | Anything else, a record with no mark at all included | true |

**The mark of restored records** (`determine_was_initially_deleted`) gives `was_initially_deleted`, the dump's mark whatever the text holds, computed only when it is listed in the data type's `fields`:

| Priority | Condition | `was_initially_deleted` |
|----------|-----------|-------------------------|
| 1 | `_meta.was_initially_deleted` is true | true |
| 2 | `_meta.was_initially_deleted` is false | false |
| 3 | The record has a second retrieval, read as for `retrieved_utc`: `_meta.retrieved_2nd_on` is present, not null and not 0. The dumps write the mark only as true, so its absence here means that the second retrieval did not set it | false |
| 4 | Anything else: nobody looked at the record a second time | Empty |

The parser does not write `is_deleted`, the column that `is_available` replaced. A `platform.yaml` that still names it in `field_types` or in any `fields` list is refused (`refuse_is_deleted`), because the column would be empty in every row. The parse orchestrator checks this before it looks for files, so before any decompression, and `parse_to_csv` and `parse_files_parallel` check it again for every other caller. What the columns hold on each kind of record is on [Reddit dumps](../user-guide/reddit.md#deleted-and-removed-content).

### Named conversions

The only conversions of a source field stored under its own name are listed in one place, `NAMED_CONVERSIONS` in `platforms/reddit/parser.py`; a column derived from other fields has its rule in its own function, described in its own section here. Each named conversion covers forms that the dumps are known to hold; any other value is passed on unchanged, so that the row check refuses it.

| Field | Form converted | Result |
|-------|----------------|--------|
| `created_utc` | Text of ASCII digits (dumps of 2007-11 to 2015-11), or a float with no fractional part (the submissions dump of 2023-05) | The integer |
| `upvote_ratio` | An integer (dumps from 2023-04 hold 0 and 1) | The same number as a float |
| `parent_id` | A non-negative integer, the parent's base-10 id (some comments of 2023-04 to 2025-03) | Base 36 with the prefix `t3_` when that equals the record's `link_id`, else `t1_`; `32053427645` becomes `t1_eq3s725` |
| `controversiality` | `0` or `1` | `false` or `true` (the column is a `boolean`); any other value is refused |

### is_edited, edited_on and is_ad

The dump's `edited` holds a category (`false`, `true`) or a quantity (the time of the edit), so it becomes two columns. Several fields mark advertising across eras, so they go into one column.

| Column | Rule, first match wins |
|--------|------------------------|
| `is_edited` | `edited` is a number or true: true; `_meta.is_edited` is true: true; `edited` is false: false; otherwise empty |
| `edited_on` | `edited` when it is an integer, or a float with no fractional part as an integer; otherwise empty. A float with a fraction or not finite is refused |
| `is_ad` | `promoted` is true; `is_created_from_ads_ui` is true; the record carries the key `promoted` at all, whatever its value: true. Otherwise false |

An `edited` of another kind than a boolean, a number or null, a `_meta.is_edited` that is not a boolean or null, and a `promoted` or `is_created_from_ads_ui` that is not a boolean or null are refused and fail the file. Each column is computed only when it is listed in the data type's `fields`.

### subreddit_ad_status

The dumps carry Reddit's advertising rating of a submission's subreddit as a word and as a number, and which of the two a record has depends on its month. Both say the same thing, so they go into one `text` column (`determine_ad_status`), first match wins:

| Priority | Source field | Era (submissions) | Stored |
|----------|--------------|-------------------|--------|
| 1 | `parent_whitelist_status`, a non-empty text | 2005-06 to 2010-12, 2017-08 to 2024-10 | The text as it comes, neither lowercased nor checked against a list |
| 2 | `pwls`, an integer | 2018-03+ | The integer written as text: `6` becomes `'6'` |
| 3 | Neither (missing, null, or an empty text and no number) | Any; every record of 2011-01 to 2017-07 | Empty |

The integer-to-text step is not in `NAMED_CONVERSIONS`, which holds only fields converted under their own name. No number is translated to a word: the number 1 came with three different words, so a record that has only the number does not say which one applies. Both fields are checked before either decides: a `parent_whitelist_status` that is not a text or null, and a `pwls` that is not an integer or null (a text, a boolean, a float with or without decimals), are refused and fail the file. The column is computed only when it is listed in the data type's `fields`. The counts of which number came with which word are on [Reddit dumps](../user-guide/reddit.md#advertising-rating-of-the-subreddit).

## Custom platforms

Custom platforms (`PLATFORM=custom/<name>`) parse JSON, CSV and Parquet into Parquet or CSV for arbitrary data sources, with no platform-specific logic: pure data transformation, no assumptions about content. Each custom source has one self-contained `config/sources/<name>/platform.yaml`, with no merging. Every written column needs a type there, and the parser checks every value against it.

| Input | How the custom parser reads it |
|-------|--------------------------------|
| NDJSON (`input_format: ndjson`, the default) | Line by line: field extraction with dot-notation (`user.profile.name`) and array indexing (`items.0.id`), then the row type check |
| CSV (`input_format: csv`) | Column selection and a strict cast to the declared types through Polars, streamed in batches, which handles ragged rows, encoding issues, mixed quoting and configurable delimiters (comma, tab, pipe; `input_csv_delimiter`). A value that cannot be cast fails the file, naming the column. The reader runs with `ignore_errors`, so a value that does not parse as the kind Polars inferred for its column from the first rows becomes null before the cast |
| Parquet (`input_format: parquet`) | Column selection, null-byte stripping and a strict cast to the declared types through Polars; used for Hugging Face parquet files downloaded to `data/extracted/`. A value that cannot be cast fails the file, naming the column. A configured field missing from the file becomes a null column, with a warning |

| Output (`file_format` in `platform.yaml`) | What changes |
|-------------------------------------------|--------------|
| `parquet` (setup's default) | Typed columns with the declared widths (`integer` and `float` 32-bit, `bigint` 64-bit), zstd compression, row groups of `parquet_row_group_size` rows; text keeps its newlines, only NUL bytes are removed |
| `csv` | Header row, text values quoted and escaped |

The setup questions for custom sources are on [Your own data and Hugging Face](../user-guide/custom-data.md).

## Hugging Face datasets

### How `--hf` works

`python sdp.py source add <name> --hf <dataset_id>` does the following:

1. **Fetches metadata** from the Hugging Face API: dataset configs, field names and feature types.
2. **Groups HF configs by schema**: configs with identical field sets are grouped together.
3. **Interactive data type assignment**: you name each group (for example `comments`, `submissions`) and select which fields to include.
4. **Type auto-mapping**: HF feature types are mapped to SDP SQL types (`string`→`text`, `int64`→`bigint`, `float`→`float`, `bool`→`boolean`). Unmappable types (sequences, structs) can be skipped, cast to text, or given a type typed in as `integer`, `bigint`, `float`, `boolean`, `text`, `char(N)` or `varchar(N)` (the last two stored as `['char', N]` and `['varchar', N]`); anything else is asked again.
5. **Generates platform.yaml** with `input_format: parquet`, `hf_dataset`, `hf_config_map` and auto-generated file patterns.

### How `source download` works

`python sdp.py source download <name>` uses the HF Hub parquet API in two phases:

1. **Download**: mirrors the HF repo 1-to-1 into `data/dumps/<source>/<config>/<split>/<index>.parquet`.
2. **Organize**: copies the files into `data/extracted/<source>/<data_type>/`, using the config-to-data-type mapping from setup. File names keep the source file name (prefixed with the config name when a data type groups several configs), so a re-run after upstream adds shards copies only the new files.

| Behaviour | How |
|-----------|-----|
| Resume | Skips files whose local size matches the remote `Content-Length`; organize skips files already in `extracted/` with the same size |
| Atomic writes | Downloads to a `.partial` suffix and renames on completion |
| Selective download | `--data-type` organizes only one data type |
| Private datasets | `--token`, or the `HF_TOKEN` environment variable |
| Hub names | A config or split name in the Hub's list that cannot be one folder name (empty, `.` or `..`, or with `/`, `\` or a NUL character), or a config named `README.md`, stops the download with an error before any folder is made |

### Pipeline flow

```mermaid
flowchart TD
    HUB["HF Hub"] --> DL["source download"]
    DL --> DUMPS["data/dumps/source/config/split/*.parquet: 1-to-1 mirror"]
    DUMPS -->|"organize"| EXT["data/extracted/source/data_type/*.parquet: grouped, all fields"]
    EXT --> PARSE["run parse"]
    PARSE --> PARSED["data/parsed/source/data_type/*.parquet: field subset, typed"]
    PARSED --> PGI["run postgres_ingest"]
    PARSED --> SRI["run sr_ingest"]
    PGI --> PG["PostgreSQL: field subset"]
    SRI --> SR["StarRocks: field subset"]
    EXT --> MI["run mongo_ingest"]
    MI --> MG["MongoDB: all fields, raw parquet to NDJSON to mongoimport"]
```

The dumps folder keeps the original HF repo structure for inspection and re-organization. PostgreSQL and StarRocks get the configured field subset through parse. MongoDB can ingest raw parquet directly from `data/extracted/`, keeping all original HF columns (minus any `mongo_exclude_fields`).

## Adding a new platform

There are two ways to support a new platform.

| Way | When | Code needed |
|-----|------|-------------|
| Custom platform (recommended) | Data is standard JSON/NDJSON, CSV or Parquet | None |
| Built-in platform with its own parser | The platform needs specialized logic (computed fields, format handling), like Reddit's deletion detection or base-36 id conversion | A parser, a template, and changes in setup and `sdp.py` |

### Custom platform

Run `python sdp.py source add <name>` with any name other than `reddit`. The source becomes `custom/<name>`, and the interactive setup generates `config/sources/<name>/platform.yaml` with file patterns, fields, types and indexes. See [Your own data and Hugging Face](../user-guide/custom-data.md).

### Built-in platform

A built-in platform needs code in several places, because only Reddit is wired in today.

**1. Create the platform template.** Write `config/templates/<platform>.yaml` with all sections (`db_schema`, `data_types`, `file_patterns`, `indexes`, `field_types`, `fields`). Setup reads only `config/templates/reddit.yaml` today (`setup/source.py`, `generate_reddit_platform_yaml`, and `setup/reddit.py`, `REDDIT_TEMPLATE`), so a new template is read only once setup is changed to copy it into `config/sources/<name>/platform.yaml`.

**2. Create the parser module.** Write `social_data_pipeline/platforms/<platform>/parser.py` with these functions:

```python
def transform_json(data, dataset, fields_to_extract, file_format='csv'):
    """Transform a single JSON record into a list of values, without casting them."""
    ...

def process_single_file(input_file, output_file, data_type, data_type_config, fields_to_extract,
                        file_format='csv', parquet_row_group_size=0):
    """Process a single JSON file to Parquet/CSV through the row type check. Returns (input_size, output_file)."""
    ...

def parse_to_csv(input_file, output_dir, data_type, platform_config, use_type_subdir=True):
    """Main entry point. Parse a JSON file to Parquet/CSV. Returns output path."""
    ...

def parse_files_parallel(files, output_dir, platform_config, workers):
    """Parse multiple files in parallel. Returns list of (output_path, data_type)."""
    ...
```

**3. Register the parser.** `get_platform_parser()` takes no argument and reads the `PLATFORM` environment variable. It exists in two copies, `social_data_pipeline/orchestrators/parse.py` and `social_data_pipeline/orchestrators/postgres_ingest.py`; add the new platform to both:

```python
def get_platform_parser():
    if PLATFORM == 'reddit':
        from ..platforms.reddit import parser
        return parser
    elif PLATFORM == 'my_platform':
        from ..platforms.my_platform import parser
        return parser
    elif PLATFORM.startswith('custom/'):
        from ..platforms.custom import parser
        return parser
    else:
        raise ConfigurationError(f"Unknown platform: {PLATFORM}. Supported: reddit, custom/<name>")
```

**4. Map the source name to the platform.** The name-to-platform rule (`reddit` or `custom/<name>`) is repeated in each of these places, and each must learn the new name:

| File | Where |
|------|-------|
| `social_data_pipeline/setup/source.py` | `run_questionnaire` (decides the platform), and the `platform == "reddit"` / `startswith("custom/")` branches that pick the questions and the generated files |
| `social_data_pipeline/setup/utils.py` | `require_source_state` |
| `social_data_pipeline/setup/classifiers.py` | The `platform == "reddit"` branches |
| `sdp.py` | `do_run_start` (sets `PLATFORM` for a run), `cmd_source_configure`, `_interactive_mongo_indexes` |

**5. Run.**

```bash
python sdp.py source add <name>
python sdp.py run parse --source <name>
```

## Design decisions

**Custom parsing is configuration, Reddit parsing is code.** Most record dumps need only field selection and typing, which a YAML field list expresses, while Reddit carries years of API changes (removal signals, renamed timestamp fields, base-36 ids) that need real logic. The cost is that a second platform with its own logic is a code change in several files, not a config entry.

**The platform follows from the source name, not from a setting.** There is no platform question to get wrong: `reddit` is Reddit and every other name is custom. The cost is that the name check is repeated in `sdp.py` and the setup modules, and a new built-in platform must change every copy.

**Raw is kept and organizing is a separate step.** Hugging Face downloads go to `dumps/` as a 1-to-1 mirror and only then get copied into `extracted/` by data type, so regrouping configs needs no new download and `dumps/` always shows what the origin published. The cost is that the Parquet files are stored twice, once in each folder.

**Parquet is the default output.** Parquet keeps types and the original text, compresses well, and is read directly by PostgreSQL (`pg_parquet`), StarRocks and the classifiers. The cost is that `file_format` must be in every `platform.yaml`: parse refuses an older one without the key until `file_format` is added.

**A value that does not fit its column stops the file; nothing is converted unless a rule says so.** A cast that accepts neighbouring types, cuts a text or turns a failure into an empty value changes the data without a trace, so the only conversions are the named ones, a missing field stays empty, and a file with any mismatch is not written; reading on to the end of the file shows every kind of problem in one run. The cost is that a dump holding a form nobody has seen yet stops its file until the config or a named rule covers it.

**Parsing streams with bounded memory.** NDJSON and CSV inputs are processed row by row or in batches, and Parquet output is written one row group at a time, so a multi-hundred-gigabyte monthly dump parses in fixed memory. The cost is the Parquet-input exception: the selected columns of each input file are loaded whole into memory before writing.
