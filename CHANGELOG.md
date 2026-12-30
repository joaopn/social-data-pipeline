# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Web UI: the chat builds a document: each question that leads to a figure or a finding becomes an entry with the question, its figures and a few bullets, updated by later questions and rewritten as a report when asked. A figure's queries are kept with it, and the last 20 versions can be restored together with their figures. In a chat from before, ask for the document to have it built. Run `python sdp.py chat rebuild` and `python sdp.py webui rebuild` to pick it up.
- Web UI: the Management window's left column lists the runs alive above the sources, each with its step, its source and where it runs (a GPU worker or this machine), and a click opens its log. The list is read when a page loads. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: the widths of the Overview's columns can be changed by dragging the line at the right edge of a column's title, and are kept in the browser; a double-click gives a column its default width again. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: each notice of the Overview has a ✕ that hides it in this browser until its text changes. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: the Overview's figures of the sources are saved in `.sdp/webui/cache` and are still there after the web UI was restarted or rebuilt. The folder is the only one its container can write to; `python sdp.py webui start` makes it. Run `python sdp.py webui rebuild` to pick it up.

### Changed

- Web UI: a chat's model is chosen in the answer box, beside **Send**, instead of in **This chat**. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: neighbouring tool calls and results of a chat are folded into one line ("4 steps") that opens to them and says when a result is an error. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: the Overview opens at once from the figures last read, however slow the disks are. The figures of the sources are read in the background, one source after the other and without a limit on their number, while the page's head says how far it is and the rows fill in; **Refresh from disk** reads them all again, and figures older than a day are read again by themselves. The left column of the other Management pages is filled the same way. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: an action marks only the figures it changes: one on a source, or a save of one of its configuration files, those of that source; starting and stopping services and the MCP servers', scheduler's, workers', chat's and session's actions no source's. A source's **↻** has up to 75 seconds for each figure instead of 30. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: a run's page opens at the end of its log (the last 64 KiB, with **Show from the start** for the rest) and stays at the bottom as output arrives, until you scroll up. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: the rows of the Overview no longer have a menu **⋯**: its entries are in the menu of the source's own page. The **Problems** column is wide enough for its usual texts. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: each step in the Overview's **Pipeline** column, with its bar, is as wide as its text, so that a step's name is no longer cut. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: a source's configuration files are edited on the source's page, in its new tab **Config files**. **System → Config files** keeps the databases' files, the scheduler's and the shipped defaults; old links to a source's file lead to its new place. Run `python sdp.py webui rebuild` to pick it up.
- `lingua` and `ml` print the share of skipped rows with one decimal: a share under 0.5% was printed as 0%.

### Fixed

- Chat: with `claude-code`, a chat made before an update gets the assistant's current instructions. It kept those of its first question, so asking it to build the document wrote an ordinary file. Run `python sdp.py chat rebuild` to pick it up.
- Web UI: while Docker cannot be asked, a run started in a terminal stays in the Management window's left column, in the list and in the number beside **Runs**; it was taken out as soon as the page had loaded. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: after an update the browser takes the new scripts and stylesheets with the next page; it could use the old ones for up to an hour. Run `python sdp.py webui rebuild` to pick it up.

## [3.3.0]

### Added

- Reddit: `crosspost_parent` and `is_ad` for submissions, `is_edited` and `edited_on` for both data types (from the dump's `edited` and `_meta.is_edited`).
- Reddit: `spoiler` and `post_hint` for submissions, `subreddit_type` for both data types, stored as the dump has them and empty where it does not.
- Reddit: `subreddit_ad_status` for submissions, Reddit's advertising rating of the subreddit: the word in `parent_whitelist_status` as it comes, else the number in `pwls` written as text and not translated, else empty.
- Reddit: `was_initially_deleted` for both data types: true when the dump marks the record as deleted or removed at the first of the dump's two retrievals and available again at the second, false when a second retrieval did not mark it so, empty when the record was not retrieved twice.
- Parse prints, per file, the bytes that are not valid UTF-8 (replaced by U+FFFD), the NUL characters removed and the blank lines skipped, and for Reddit the rows whose `_meta.retrieved_2nd_on` was 0, when a count is not zero.
- `scripts/repair_classifier_outputs.py reparse-report` and `reparse-repair`, for classifier outputs written before the source was parsed again. `reparse-report` changes nothing: per classifier file it lists the ids the new language detection file lacks and the rows whose author, subreddit or retrieval time differ, and optionally the rows whose language is now outside the classifier's list or changed against an older language detection folder. `reparse-repair` writes corrected copies into another folder, with authors and subreddits from the new file and ids that were cut short restored; a row it cannot match to exactly one new row stops its file.
- Web UI: each GPU worker on the Services page has a **Check** button that asks that worker again whether it answers. Restart the broker (`python sdp.py broker stop`, `python sdp.py broker start`) and run `python sdp.py webui rebuild` to pick it up.
- `sdp source pending [name] [--json]`: per step of a source, the files a run would take if it were started now and the files done. It only reads and asks no database.
- Web UI: the Overview lists the runs alive above the sources, each with its files done, **Status** (its log) and **Cancel…**; a click on a column's title sorts the table of sources, and the order is kept in the browser; a button before each source's name reads only that source again. Run `python sdp.py webui rebuild` and restart the broker (`python sdp.py broker stop`, `python sdp.py broker start`), which keeps the code it started with, to pick it up.

### Changed

- **BREAKING:** Parse checks every row it writes from JSON input, for every source: each value must be empty or exactly of its column's type (`integer` a whole number within 32 bits, `bigint` within 64 bits, `float` a finite number within the 32-bit float range, `boolean`, `text`, `char(N)`/`varchar(N)` a text of at most N characters). Nothing is converted: a number given as text, a float given to an integer column or 1 given to a boolean column is a mismatch. Such values were cast, cut or stored empty without a message.
- **BREAKING:** A file with any mismatch, any line that is not valid JSON or not a JSON object, or a Reddit record without an `id` is read to its end and then fails: parse prints a table of the counts per field and kind of value, with one example each, writes no output file and ends with exit code 1. Lines that were not valid JSON used to be logged and skipped while the file passed; they are still written to the error log.
- **BREAKING:** Parse refuses a source, before it reads any file, when a type in `field_types` is not one of the seven forms, when a written column has no type, or when `file_format` is missing or not `csv` or `parquet`.
- **BREAKING:** Custom sources reading CSV or Parquet input: a value that cannot be cast to its declared type fails the file; it used to become empty.
- **BREAKING:** A field the record does not have is stored empty for every source. A missing boolean was stored as false; for Reddit, a missing `subreddit` or `author` was stored as empty text, and `removal_type` is now empty (not empty text) for a record that is not removed.
- **BREAKING:** Parquet output carries the declared widths: `integer` and `float` columns are 32-bit (they were 64-bit).
- **BREAKING:** Only a line feed ends an NDJSON record; a carriage return inside a record stays part of it.
- **BREAKING:** Reddit `id`, `link_id` and `parent_id` are `text` (they were `varchar(7)` and `varchar(10)`), so ids of any length, such as the comment ids of the dumps from 2026-09 on, are stored whole.
- **BREAKING:** Reddit `controversiality` is a `boolean`: 0 and 1 become false and true, and any other value fails the file.
- **BREAKING:** The Reddit parser converts values only through named rules: `created_utc` given as text of digits, or as a number with a decimal point and no fractional part, becomes an integer, `upvote_ratio` given as an integer becomes a float, and a numeric `parent_id` is written in base 36 with `t3_` when it equals the record's `link_id` and `t1_` otherwise. Any other value of the wrong kind fails the file.
- **BREAKING:** Reddit `retrieved_utc` is the first present of `_meta.retrieved_2nd_on`, `retrieved_utc` and `retrieved_on`; a null counts as absent at every level, and a second retrieval of 0 counts as absent.
- **BREAKING:** Reddit `removal_type` stores the source's own words, lowercased: `[removed]` and the `removed` flag give `removed` (they gave `moderator`), `author` is no longer folded into `deleted`, `anti_evil_ops` and `admin` no longer into `reddit`, `trademark_takedown` and any other category are stored as they come (unknown categories gave `moderator`), and `removed by reddit` gives `reddit`. The order of the eight levels is unchanged.
- **BREAKING:** Reddit `is_available` replaces `is_deleted`, which is no longer written. `is_deleted` was true when the record was seen deleted or removed at either of the dump's two retrievals; `is_available` is true when the record was available at the stored retrieval time. It is the opposite of `is_deleted` on every record except those marked as removed at the first retrieval and restored by the second, not marked as deleted again, and with a text (`body` or `selftext`) that is not `[removed]` or `[deleted]`: they had `is_deleted` true and have `is_available` true. Parse refuses a source whose `field_types` or `fields` still name `is_deleted`, before it reads or decompresses any file.
- **BREAKING:** Reddit `id10` is computed only from an id of digits and lowercase letters; any other id fails the file.
- **BREAKING:** Setup (`source add`, `source configure`, the web UI) checks every `platform.yaml` as parse will and writes nothing when parse would refuse it. A field of your own files without a known type is given `text`, and setup says which; a field type typed in for a Hugging Face field must be `integer`, `bigint`, `float`, `boolean`, `text`, `char(N)` or `varchar(N)` (the last two stored as `['char', N]` and `['varchar', N]`); any other text is refused.
- **BREAKING:** `sdp run lingua` and `sdp run ml` exit with code 1 when a file failed, like the other profiles (watch mode is unchanged).
- **BREAKING:** In `lingua` and `ml`, a file that lacks a column its output must carry (a mandatory field of the platform config, or a column named in the classifier's `fields`; for `lingua`, its `fields` only when the `lingua_ingest` copy is written) fails with an error that names the column, instead of producing an output without it.
- **BREAKING:** A name in lingua's `languages` list that Lingua does not know stops the run before any file is processed, instead of being skipped with a warning. Remove the entry; do not correct its spelling, since a corrected name adds a language and changes which rows existing classifier outputs should contain.
- **BREAKING:** Lingua stores no language whose confidence is 0.0. For a text without letters (only emoji, digits or punctuation) `lang`, `lang_prob`, `lang2` and `lang2_prob` are empty and `lang_chars` keeps the text's length; when only the second confidence is 0.0, `lang2` and `lang2_prob` are empty. Such texts got an arbitrary language with a confidence of 0.0, different from one run to the next, and counted as detected in the per-file summary.
- `requirements.txt` and `requirements-starrocks.txt` name one version per package: polars 2.2.0, pyarrow 26.0.1, pyyaml 6.0.5, lingua-language-detector 2.2.0, psycopg 3.3.10, mysql-connector-python 26.10.0.
- Every other requirement file (`requirements-jobs.txt`, `-mongo.txt`, `-sandbox.txt`, `-webui.txt`, `-test.txt`), the `pip install` lines of `Dockerfile.worker` and the end-to-end test image, and `pyproject.toml` name one version per package as well, the newest release of each. `requirements-gpu.txt` is not pinned. In the StarRocks MCP image, `mcp-server-starrocks` stays at 0.3.0 and `pydantic` at 2.13.5, because the query-limit patch does not apply to 0.4.0. The chat sandbox moves to pandas 3.1.2 and numpy 2.5.5.
- **BREAKING:** `sr_ingest` and `sr_ml` stop on a type name in `field_types` that they do not know, and `sr_ingest` on a column without a type, instead of making it a `VARCHAR(1048576)` column.
- **BREAKING:** An existing StarRocks table whose column names, order or types differ from what the current config would create stops the load, and the error lists the differing columns with both sides. Buckets, indexes and compression are not compared.
- **BREAKING:** A Parquet file with a missing or an extra column fails before it is loaded, instead of being loaded without its extra column.
- **BREAKING:** A Parquet file fails before it is loaded when a column's type is of another kind than its StarRocks column's (an integer column takes signed integers and narrower unsigned ones, FLOAT a float of at most 32 bits, DOUBLE any float, BOOLEAN a boolean, text columns text). StarRocks 4.2.1 converted these without a message even in strict mode: a float into INT was cut, an integer into BOOLEAN or VARCHAR converted, a 64-bit number into FLOAT rounded, an unsigned 32-bit integer into INT wrapped.
- **BREAKING:** With `check_duplicates` and an `upsert_order_field` set, `sr_ingest` fails the files of a data type whose columns do not include that field. `sr_ml` still loads a classifier table without it, and says that on a repeated key the row loaded last wins.
- **BREAKING:** A language detection or classifier config that cannot be read is an error: `sr_ingest` with `prefer_lingua: true` no longer falls back to the plain parsed files, and `sr_ml` and `postgres_ml` no longer end as a success having loaded nothing. `prefer_lingua` must be set for `sr_ingest` (the shipped config sets it).
- **BREAKING:** Every StarRocks load sets strict insert mode and a filter ratio of 0 on its own connection, whatever the server's default: a value that does not fit its column fails the whole file, and nothing of it is stored.
- **BREAKING:** `sr_ingest` and `sr_ml` stop before loading anything when a state file lists loaded files for a table that does not exist or is empty. The error names each table and its state file; remove or move the state file to load its files again, or restore the table.
- The web UI's Management window is redesigned. A left column with the Overview, each source (its state, name and size), Services, Runs and System replaces the tab bar. The Overview is a table with one row per source, under one line of services and the notices. A source's page shows its execution graph beside the panel of the step you click, which holds that step's options and its one Run button. Services replaces the Databases and Workers pages: one row for each database, MCP server and GPU worker, and one for the query scheduler. System opens on Health, with Activity (the audit log in words), Config files and Permissions beside it. The figures are kept until you click Refresh, an action is done in the web UI or a run of the source ends, and each page says how old they are. The addresses `/databases`, `/workers` and `/config` lead to the new pages. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: the Management window keeps one set of figures for every login and reads a figure again only on **Refresh**, after an action that can change it, or when a run of its source has ended. Starting or cancelling a run no longer reads everything again, a read that fails keeps the last figure (the page's head then says "Refresh failed"), and Refresh is a button beside the figures' age. Run `python sdp.py webui rebuild` to pick it up.
- Web UI: the Chat window's "Data in reach" is kept in the browser and read again only by the refresh icon beside its heading; it was read again whenever it was older than a minute. A refresh that fails keeps the block and says "Refresh failed". Run `python sdp.py webui rebuild` to pick it up.
- Web UI: the Overview's pipeline is the last column of the table and holds only the steps the source has, each with the files left to run ("6 to run", "up to date", "after parse", "30/36" while it runs, "2 failed"). A click on a step opens it on the source's page, where it is run; the row's Run… button is gone. The figures are what a run would take now, as `sdp source pending` counts them; they were a step's files against those of the steps before it. A source's page shows the same count. Run `python sdp.py webui rebuild` and restart the broker (`python sdp.py broker stop`, `python sdp.py broker start`), which keeps the code it started with, to pick it up.
- The Dockerfiles and the images' requirements files are in `docker/`, and the test requirements in `tests/requirements.txt`. A hand-typed `docker build -f Dockerfile.x .` becomes `docker build -f docker/Dockerfile.x .`; the `sdp` commands and `docker compose build` are unchanged. After updating, restart the broker (`python sdp.py broker stop`, `python sdp.py broker start`).
- `repair_classifier_outputs.py` and `convert_csv_classifier_outputs.py` are in `scripts/`: call them as `python scripts/repair_classifier_outputs.py …` from the repository root.

### Removed

- `run_query.py`, an undocumented script that ran `.sql` files against PostgreSQL. `psql -f <file>` runs such a file.

### Fixed

- `lang_chars` is written as a 32-bit integer, the width its declared type `integer` has in the databases.
- Web UI: the page of a run that ended with another exit code than 0 says "failed · exit N", as the Runs table does; it said "finished".
- Web UI: a source whose size takes longer than 5 seconds to read no longer ends the login when its page is opened; the page says "size not read".
- Broker: a read whose client stopped waiting is ended at once and gives its place back; it ran on for up to 60 seconds, so a few page views of a slow source ended in "busy". Restart the broker (`python sdp.py broker stop`, `python sdp.py broker start`) to pick it up.

### Upgrade notes

- Rebuild the pipeline image that `parse`, `lingua`, `postgres-ingest` and `postgres-ml` share: `docker compose --profile parse build parse`.
- An existing Reddit source keeps its own `config/sources/reddit/platform.yaml`, which a change of the template does not reach. Until it is updated, parse refuses it, because it still names `is_deleted`. With only that corrected, every comments file fails on `controversiality` (written as a boolean into an `integer` column), and ids longer than the old widths fail too. Bring in the new types and fields in one of two ways:
  - Run `python sdp.py source add reddit` and answer yes to "Reconfigure?". It writes `platform.yaml` again from the template and keeps the previous file as `platform.yaml.bak`. It keeps the answers it asks for, offered with the current values: the folders, the file format, the Parquet row-group size, and the StarRocks bucket count when you tick `sr_ingest` among the profiles. Everything else in the file is reset to the template: the schema name, the field lists, the field types, the indexes (`indexes`, `mongo_indexes`, `sr_indexes`, `ml_indexes`, `sr_ml_indexes`) and the file patterns. Then run `python sdp.py source configure reddit` to set a schema name, fields to leave out or PostgreSQL indexes again, and copy any other setting you had changed from `platform.yaml.bak`; on its own, `source configure reddit` does not change the field types. **Reconfigure…** in the web UI also writes `platform.yaml` again from the template, then applies its Reddit answers.
  - Or edit the file: under `field_types`, set `id`, `link_id` and `parent_id` to `text` and `controversiality` to `boolean`, replace `is_deleted` by `is_available` (also `boolean`), and add `was_initially_deleted: boolean`, `crosspost_parent: text`, `is_ad: boolean`, `is_edited: boolean`, `edited_on: integer`, `subreddit_type: text`, `spoiler: boolean`, `post_hint: text` and `subreddit_ad_status: text`; replace `is_deleted` by `is_available` and add `was_initially_deleted` in both `fields` lists; add `crosspost_parent`, `is_ad`, `is_edited`, `edited_on`, `subreddit_type`, `spoiler`, `post_hint` and `subreddit_ad_status` to the submissions `fields` and `is_edited`, `edited_on` and `subreddit_type` to the comments `fields`.
- A source whose `platform.yaml` has no `file_format` is refused: add `file_format: csv` (what parse used to assume) or `file_format: parquet`.
- Files parsed before this change hold the old values (cut ids, `controversiality` as a number, missing booleans as false, the old removal names, 64-bit Parquet columns) and have to be parsed again to get the new ones: parse skips a file whose output exists, so delete it first. A file with a lingua output is skipped as well unless you pass `--no-skip-lingua-files`, and that lingua output, made from the old file, holds the old values too.
- Queries that use the Reddit column `is_deleted` must use `is_available`, which has the opposite sense.
- A database table made before this change keeps the old column types and lacks the new columns: the ingest profiles create a table only when it does not exist. Make the table again before loading the newly parsed files.
- A custom source whose `field_types` leaves a written field untyped, or names a type that is not one of the seven forms, is refused until the config is corrected: fix `field_types` in its `platform.yaml`. For a source of your own files, `python sdp.py source configure <name>` also gives each untyped field `text`.
- Rebuild the images that install the two requirement files or run the changed classifier code: `docker compose --profile parse --profile lingua --profile postgres_ingest --profile postgres_ml --profile ml --profile sr_ingest --profile sr_ml build parse lingua postgres-ingest postgres-ml ml-gpu sr-ingest sr-ml`. Leave out the profiles and services you do not use; `parse`, `lingua`, `postgres-ingest` and `postgres-ml` share one image, as do `sr-ingest` and `sr-ml`.
- On a GPU worker, update its clone and run `worker start` again: the next run rebuilds the GPU image there.
- Language detection outputs (`output/lingua/`, `output/lingua_ingest/`) written before this change hold an arbitrary language with a confidence of 0.0 for texts without letters, and a second language with a confidence of 0.0 for texts given entirely to one language. To make them again, remove them and run `lingua`.
- Before the next `lingua` run, check that every entry of the source's `languages` list is a language Lingua knows; remove any that is not.
- Rebuild the StarRocks load image, which `sr_ingest` and `sr_ml` share: `docker compose --profile sr_ingest --profile sr_ml build sr-ingest sr-ml`. If you use `postgres_ml`, rebuild its image too: `docker compose --profile postgres_ml build postgres-ml`.
- A StarRocks table made with other `fields`, `field_types` or `prefer_lingua` than the current config, or a database dropped while its state files stayed, now stops the next load. What to do in each case is in the docs: Databases, "When a StarRocks load stops".
- The pins of the other requirement files reach an image only when it is rebuilt: `sdp webui rebuild` and `sdp chat rebuild` for the web UI and the chat, `python sdp.py db stop` and `python sdp.py db start jobs` for the scheduler, `docker compose --profile mongo_ingest build mongo-ingest` for the MongoDB loader, and on a GPU machine `worker start` for the worker.

## [3.2.0]

Adds GPU workers, published images and a redesigned Management window, with about 70 fixes.

### Added

- GPU workers (`sdp worker add|list|remove|start|stop`, `sdp run ml --worker <name>`): run classifiers on another machine through a shared folder, from the terminal or the web UI.
- Published images: at a release tag, `sdp` pulls each image from `ghcr.io/joaopn` the first time it is needed instead of building it. The GPU classifier image is still built locally.
- Web UI: an execution graph for each source, switches that choose what happens to a source, and a Config tab that edits override files (also `sdp config list|show|set`).

### Changed

- `sdp run parse` skips files that already have a lingua output. `--no-skip-lingua-files` parses them too.
- The chat no longer bundles Claude Code. Install it with one click in the Chat window, or with `sdp chat claude-code --install`.
- The scheduler takes one statement per job.
- `sdp source` commands refuse a name that cannot be a folder name.

### Fixed

- Security: database passwords stay off command lines, password recovery no longer opens the server, `.tar.gz` dumps extract with ordinary owners and permissions, and the scheduler checks job ids and does not follow links in result folders.
- `--filter` works in `sr_ingest` and `sr_ml`, and matches the file name in `postgres_ml`.
- `ml` classifies sources that have no language detection.
- `mongo_ingest` accepts Parquet input, and skips truncated files when nobody answers its question.
- Reconfiguring a source or a database keeps field types, typed indexes, mounts and Hugging Face settings.
- The scheduler answers MCP requests at `/mcp` without a redirect.
- Everything in 3.1.1.

### Upgrade notes

- After updating, run `sdp webui rebuild` and `sdp chat rebuild` if you use them.
- Reddit comment dumps from 2026-09 on still do not parse (see 3.1.1).

## [3.1.1]

Stops parse from silently cutting values that are longer than their column, and reports failed files in the exit code.

### Fixed

- Parse stops on a value longer than its `char(N)`/`varchar(N)` column, with an error that names the field and the value, instead of cutting it silently.
- `sdp run parse`, `sr_ingest`, `sr_ml`, `mongo_ingest`, `postgres_ingest` and `postgres_ml` exit with code 1 when a file failed.

### Upgrade notes from v3.1.0

- Reddit comment ids have up to 13 characters from 2026-09 on. Earlier versions cut them to 7, so different comments overwrote each other: Reddit comments for 2026-09 and later that were parsed with an earlier version, and their PostgreSQL and StarRocks tables, are wrong (MongoDB loads the dumps unparsed and is not affected). With this version those dumps stop with an error until the id columns are widened in a later release.
- Rebuild the pipeline images: `docker compose --profile parse --profile postgres_ingest --profile postgres_ml --profile sr_ingest --profile sr_ml --profile mongo_ingest build parse postgres-ingest postgres-ml sr-ingest sr-ml mongo-ingest`. Leave out the profiles and services you do not use.

## [3.1.0]

Adds a web UI and an AI chat assistant for the databases. Existing `sdp` commands keep their behaviour, apart from the changes listed below.

### Added

- Web UI (`sdp webui setup|start|stop|rebuild|status|unsetup`): a browser page with three windows. Management sets up databases, sources and classifiers, creates indexes, and starts and follows runs. Queue is the scheduler's queue. Chat is the assistant. It is served over HTTPS behind a management password and runs on Linux only.
- Chat assistant (`sdp chat setup|start|stop|rebuild|status|settings|query-limit|auto-title|prompt`): answers questions from a sandbox container and reads the databases through their read-only MCP servers. It draws Vega-Lite charts and Markdown tables, and sends long queries to the scheduler queue. Back ends: Claude Code or an OpenAI-compatible endpoint.
- Broker (`sdp broker passwd|start|stop|status|audit`): a host process that runs a fixed list of typed actions for web UI sessions, with a hash-chained audit log.
- Recorded runs (`sdp runs list|logs|cancel`): list, read and stop pipeline runs from any terminal.
- `sdp source progress` and `sdp source size`.
- `sdp run ml|lingua|sr_ml --classifier <name>` runs a single classifier.
- StarRocks table compression, chosen at `db setup` (ZSTD suggested; existing installs keep LZ4).
- Indexes on classifier tables (PostgreSQL and StarRocks) and StarRocks bloom-filter indexes.
- Optional query time limit in the MongoDB and StarRocks MCP images (`MCP_QUERY_TIMEOUT_SECONDS`).
- `repair_classifier_outputs.py` and `convert_csv_classifier_outputs.py` bring older classifier outputs to the new format.
- The documentation is published as a site at https://joaopn.github.io/social-data-pipeline/.

### Changed

- Classifier outputs are typed (Float32 scores, Int64 `lang_chars`), zstd-compressed, and their score columns are snake_case.
- `sdp db create-indexes` defaults to bloom filters on StarRocks.
- The jobs scheduler uses mcp 2.x.

### Fixed

- MCP connection URIs percent-encode credentials.
- `sdp db start` no longer aborts on a stale crashed container outside the profiles it starts, and the data folders it creates are owned by the user, not root.
- StarRocks classifier tables: `replication_num = 1` on single-BE clusters, and passthrough columns use the platform's field types.
- Lingua divides worker threads among the file workers it actually starts.
- The StarRocks MCP image pins pydantic below 2.14, and the jobs image declares `python-multipart`.

### Upgrade notes from v3.0.0

- Classifier outputs written by v3.0.0 have string columns, and some score names change (`"Very Negative"` → `very_negative`). Convert them with `repair_classifier_outputs.py` (Parquet) or `convert_csv_classifier_outputs.py` (CSV) before ingesting them next to new outputs.
- Rebuild the pipeline images (`sdp run <profile> --build`) and the MongoDB and StarRocks MCP images (`docker compose --profile mongo --profile mongo_mcp build mongo-mcp`, `docker compose --profile starrocks --profile starrocks_mcp build starrocks-mcp`).

## [3.0.0]

Major release. Adds StarRocks as a first-class OLAP backend, a jobs scheduler with a web UI and MCP server for human-in-the-loop agentic query workflows, GitHub Codespaces support for a click-to-try demo, and a comprehensive authentication hardening sweep across PostgreSQL, MongoDB, and StarRocks.

### Added

**StarRocks support**

- StarRocks `allin1-ubuntu` (FE+BE) database backend with auto-tuned `fe.conf` / `be.conf` written by `sdp db setup`.
- `sr_ingest` profile: ingests parsed Parquet/CSV into StarRocks Primary Key tables via `INSERT INTO ... SELECT FROM FILES()`; native upsert/dedup with conditional `merge_condition`.
- `sr_ml` profile: ingests ML classifier outputs (lingua, toxic_roberta, go_emotions, etc.) into per-classifier tables with auto-inferred schemas.
- StarRocks MCP server (`starrocks_mcp` profile): read-only `mcp-server-starrocks` over streamable HTTP.
- StarRocks RBAC: per-DB `root` admin + `sdp_readonly` role enforced at the database layer; entrypoint syncs the RO user from `.ro_credentials` on every start.
- BITMAP index creation with poll-based parallel async schema-change handling.
- Tablet / bucket management; multi-disk `storage_paths` support with per-disk bind mounts.

**Jobs scheduler (`jobs` profile)**

- FastAPI single-container app bundling a review/approval web UI, an MCP server for query submission, a runner thread, and a result-file writer.
- Backends supported: PostgreSQL, StarRocks, MongoDB; per-backend timeouts; per-target FIFO concurrency cap.
- MCP tools: `submit_postgres_query`, `submit_starrocks_query`, `submit_mongo_query`; pre-submit validation runs `EXPLAIN` against the target before queueing.
- Web UI features: SQL syntax highlighting + formatting, results preview, `EXPLAIN` button, history page with download + copy-to-clipboard, reject-reason popup, disk-usage stats, dark theme toggle, optional auto-accept toggle with per-target FIFO concurrency cap.
- Optional admin authentication on the web UI, configured independently from DB auth.

**MCP improvements**

- MongoDB MCP server bundles three patches applied at build time: `listDatabases` tool + per-tool `database` parameter (multidb), `maxTimeMS` on read tools, and read-only tool-list filter (`insert` / `update` / `createIndex` removed from `tools/list` when `--read-only`).
- Scheduler MCP pre-submit validation: agents see a clear error from `EXPLAIN` instead of silent failures after approval.

**Authentication chain hardening**

- `.ro_credentials` is now a single-line password-only file, host-owned with mode 0600; existing `username:password` format files are auto-converted on first read.
- DB entrypoints fail loud (exit non-zero) when auth is enabled but RO credentials are missing or unreadable.
- Host-side credential reads raise `ConfigurationError` instead of silently returning `None`.
- Container healthchecks probe the RO user when auth is enabled; `depends_on: service_healthy` no longer green-lights MCP boot on a broken-auth DB.
- `sdp db verify` subcommand: exits non-zero on drift across `config/db/*.yaml`, `.env`, `.ro_credentials`, container state, and mount set; supports `--db <name>` and `--json` for CI use.
- `sdp db status` now surfaces per-DB drift information without leaking foreign-source state.
- `sdp db recover-password --regenerate-ro`: orthogonal flag, combinable with admin recovery; rewrites `.ro_credentials` per DB on each branch's final restart.

**New CLI surfaces**

- `sdp db setup --add <db>`: incrementally add a database to an existing install without re-running full setup.
- `sdp db setup-llm`: bundles `setup-mcp` + `setup-jobs` for the agentic-AI path.
- `sdp db reset --db <name>`: drops a database's data while keeping config; recreates clean tables on next ingest.
- `sdp run <profile> --filter <pattern>`: restrict file processing by glob pattern across profiles.
- `sdp run parse --skip-lingua-files`: skip files whose lingua output already exists.
- `DB_EXPORT_PATH` environment variable: bind-mounts a host directory to `/export` inside DB containers for query data extraction.

**Codespaces demo**

- Devcontainer with docker-outside-of-docker, pre-baked Reddit + three-DB workspace, auto-opening `WELCOME.md`, README "Open in Codespace" badge.
- Pre-tuned PostgreSQL for the 8 GB Codespace tier; four MCP servers (PostgreSQL, MongoDB, StarRocks, jobs scheduler) wired into GitHub Copilot.

**Custom platform improvements**

- Optional `primary_key` for custom platforms; StarRocks falls back to Duplicate Key tables when absent.
- Custom platforms now pin `dataset` as a mandatory field at generation time, fixing column-count mismatch on PostgreSQL COPY.
- `check_duplicates: false` is gated to custom platforms only; Reddit always upserts.

**Packaging**

- `pyproject.toml` for clone-only install via `pipx install --editable .`.

### Changed

- **BREAKING:** ML profiles (`postgres_ml`, `sr_ml`) now derive classifier list and per-classifier suffix from the source's `config/sources/<name>/ml.yaml` and `lingua.yaml`. The `suffix` and `enabled` declarations in `config/sr_ml/services.yaml` and `config/postgres_ml/services.yaml` are ignored; those files are reduced to an optional override layer carrying only `enabled`, `source_dir`, and `column_overrides`.
- `gpu_classifiers` / `cpu_classifiers` list entries now accept mixed form: a bare string means "all data types" (existing v2.x behavior), or a `{name, data_types}` dict scopes a classifier to specific data types.
- `gpu_classifiers` ships with `multilingual_sentiment` and `xlmr_toxicity` registered by default.
- `db unsetup` stops all DB + MCP containers upfront before deletion to avoid stale container mounts after `unsetup` + `setup` cycles.
- README rewritten to lead with the agentic pipeline / jobs scheduler / MCP story; quick-start path updated.

### Fixed

- Mongo password recovery handled correctly on existing `directoryPerDB` data layouts.
- `recover-password` no longer races against PostgreSQL socket readiness during the trust-auth swap.
- PostgreSQL ingest repairs orphaned no-PK tables on no-work runs.
- Reddit `retrieved_utc` stays nullable (HF parquet dumps don't always provide it).
- `postgres_ingest` skips index creation and `ANALYZE` for data types with no files in the current run.
- `prefer_lingua` is strict either/or (Reddit-detected or lingua-detected language), not a soft fallback.
- HF reconfigure crash and source-download robustness fixes.
- Layered server bind mounts: parent base mount + per-source override only when needed; out-of-parent sources get pre-created placeholder directories.
- Source / server mount sync warnings on `source add` / `source remove` when a running DB needs restart; `sdp run` validates mounts before launching ingest.
- `db status` no longer leaks foreign-source state; per-DB info surfaces correctly.
- Postgres `.ro_credentials` previously chowned to the in-container `postgres` UID is now host-owned and readable on the host side for verification.
- Default `db status` output is quiet; verbose info gated behind explicit flags.

### Removed

- `pip install -e .` workflow superseded by `pipx install --editable .` (via the new `pyproject.toml`).
- Several vestigial fallback messages and unused imports.

### Compatibility

- **MongoDB on Linux kernel 6.19+ (Ubuntu 26.04 and later):** the `mongo` service in `docker-compose.yml` sets `GLIBC_TUNABLES=glibc.pthread.rseq=1` to work around an mongo 8.x vendored-tcmalloc RSEQ ABI incompatibility. Removing this variable causes mongo to deterministically `SIGSEGV` (exit 139) approximately 30 seconds after start with no crash trace in any log. See the in-file comment in `docker-compose.yml` for details. Do not remove this variable until MongoDB upstream ships a patched tcmalloc.

### Upgrade notes from v2.x

- **ML services.yaml migration (only if you use the `postgres_ml` or `sr_ml` profiles):** move any `enabled` and `suffix` declarations from `config/sr_ml/services.yaml` and `config/postgres_ml/services.yaml` into your source's `config/sources/<name>/ml.yaml` and `lingua.yaml`. If your `services.yaml` only carried `column_overrides` or `source_dir`, no migration is needed.
- **`.ro_credentials` migration:** existing `username:password` format files are auto-converted on first read; no manual action required. If you encounter a permission error mid-upgrade, run `sdp db recover-password --regenerate-ro` to regenerate.
- **Install path:** uninstall the v2.x development install (`pip uninstall social-data-pipeline`) before running `pipx install --editable .` from the v3.0.0 checkout.
