---
title: "CLI reference"
parent: "User guide"
nav_order: 16
---
# CLI reference

Every operation goes through `sdp.py`, in nine command groups. This page lists every command and flag; the other pages explain when to use them.

```bash
python sdp.py <db|source|run|runs|worker|broker|webui|chat|config> [options]
python sdp.py <group> <command> --help      # the options of one command
```

With a `pipx` install (see [Install](install.md)) the same commands are `sdp <group> <command>`.

## Global options

| Option | What it does |
|---|---|
| `--tag` | Prefixes interactive prompts with `[tag_id]` identifiers, for automation tools like pexpect. Give it before the group: `python sdp.py --tag db setup`. |

## Databases (`python sdp.py db`)

| Command | What it does |
|---|---|
| `python sdp.py db setup` | Configure databases (PostgreSQL, MongoDB, StarRocks, optional auth): global, one-time |
| `python sdp.py db setup --add <db>` | Add or reconfigure a single database (`postgres\|mongo\|starrocks`) without touching the others |
| `python sdp.py db setup-mcp` | Configure the MCP servers for AI tool access (ports, read-only mode) |
| `python sdp.py db setup-jobs` | Configure the query scheduler (`jobs` profile): page + MCP for agent query submission |
| `python sdp.py db setup-llm` | Bundle: runs `setup-mcp` followed by `setup-jobs` |
| `python sdp.py db restart-needed` | List the running services whose settings files changed after they started (restart them to apply) |
| `python sdp.py db llm-settings` | Show the current answers of `setup-mcp` and `setup-jobs` (no secrets) |
| `python sdp.py db start [service]` | Start services: `postgres\|mongo\|starrocks\|postgres-mcp\|mongo-mcp\|starrocks-mcp\|jobs` (all configured if unspecified) |
| `python sdp.py db stop [service]` | Stop services: `postgres\|mongo\|starrocks\|postgres-mcp\|mongo-mcp\|starrocks-mcp\|jobs` (all configured if unspecified) |
| `python sdp.py db status [--verbose]` | Show database config, health, MCP and query scheduler status; `--verbose` (`-v`) adds a per-source ingestion breakdown for each configured database |
| `python sdp.py db settings [--json]` | Show the answers `db setup` takes as its defaults when run again (never a password) |
| `python sdp.py db verify [--db <name>] [--json]` | Check config, env, credentials, mounts, MCP and scheduler coherence; exits 1 on drift. Use as a CI or pre-pipeline preflight. `--db` checks a single database (the cross-cutting MCP and scheduler checks still apply); `--json` emits machine-readable JSON |
| `python sdp.py db recover-password [--regenerate-ro]` | Reset the database admin password (requires auth enabled). With `--regenerate-ro`, also rewrite `.ro_credentials` with a fresh password (combinable with the admin recovery; use it when `.ro_credentials` is missing, lost, or known-leaked) |
| `python sdp.py db create-indexes [--source <name>]` | Interactively create database indexes (`-s` for short; auto-selects when only one source is configured) |
| `python sdp.py db index-targets --source <name> --db <db>` | List the tables, columns and existing indexes `create-indexes` offers for one database of a source |
| `python sdp.py db unsetup` | Remove the database configuration; data deletion is behind a double confirmation |
| `python sdp.py db unsetup --db <postgres\|mongo\|starrocks>` | Fully remove one database (config, containers, and data) without touching the others |
| `python sdp.py db reset --db <postgres\|mongo\|starrocks>` | Wipe one database's data while preserving all config, env, MCP, and per-source overrides. Use it to re-ingest from scratch |
| `python sdp.py db unsetup-mcp` | Remove the MCP configuration and stop the MCP containers |
| `python sdp.py db unsetup-jobs` | Remove the query scheduler's configuration and stop the jobs container |

`db setup` generates `.env`, `config/db/*.yaml`, `config/postgres/postgresql.local.conf`, and `config/starrocks/{fe,be}.conf` (plus `pg_hba.local.conf` and `.ro_credentials` when auth is enabled). Teardown comes in three depths:

| Command | Removes | Keeps |
|---|---|---|
| `db unsetup` | Everything (double confirmation) | Nothing |
| `db unsetup --db <db>` | One database end to end: containers, config, data, env and compose entries | The other databases |
| `db reset --db <db>` | That database's data and ingestion state | All config, env, MCP, and per-source overrides; `db start` brings it back up ready for re-ingestion |

## Sources (`python sdp.py source`)

| Command | What it does |
|---|---|
| `python sdp.py source add <name>` | Add a new data source (interactive setup) |
| `python sdp.py source add <name> --hf <dataset_id>` | Add from a Hugging Face dataset (fetches metadata as defaults) |
| `python sdp.py source download <name> [--token <token>] [--data-type <type>]` | Download Hugging Face dataset files (mirrors to `data/dumps/`, organizes to `data/extracted/`). `--token` for private datasets (falls back to the `HF_TOKEN` environment variable); `--data-type` downloads only that data type |
| `python sdp.py source hf-inspect <owner>/<name> [--token <token>]` | Show a Hugging Face dataset's schema groups, as `--hf` will offer them |
| `python sdp.py source configure <name>` | Reconfigure an existing source (platform-specific) |
| `python sdp.py source add-classifiers <name>` | Add ML classifiers for a source |
| `python sdp.py source settings <name> [--json]` | Show the current answers `source configure` takes as its defaults (never a secret) |
| `python sdp.py source classifiers` | Show the GPU classifiers the base configuration (`config/ml/gpu_classifiers.yaml`) defines: the names `source add` and `source add-classifiers` offer, each with its `description` when the file gives one |
| `python sdp.py source remove <name>` | Remove a source's configuration |
| `python sdp.py source list` | List configured sources |
| `python sdp.py source status [name]` | Show source processing and ingestion status (all sources by default) |
| `python sdp.py source progress [name] [--json]` | Show how many files each processing stage (parse, lingua, classifiers) has finished, counted in the stage output folders |
| `python sdp.py source size [name] [--json]` | Show how much disk space each source's dumps, extracted, parsed and output folders take (regular files only, links inside a folder not followed), and their total |
| `python sdp.py source pending [name] [--json]` | Show, for each step the source has, how many files a run would take if it were started now, and how many are done |
| `python sdp.py source error-logs [name] [--profile <profile>]` | Show database ingestion error logs; `--profile` (`-p`) filters by ingestion profile: `postgres_ingest`, `postgres_ml`, `mongo_ingest`, `sr_ingest` or `sr_ml` |

`source add` walks you through platform selection, file patterns, fields, indexes, and optional classifier configuration. The name decides the platform: `reddit` uses the Reddit platform, any other name a platform of your own. With `--hf`, it fetches the Hugging Face dataset's metadata (configs, fields, types) to pre-populate defaults; you still go through the full interactive setup. All per-source config is written to `config/sources/<name>/`.

`source add`, `source configure`, `source add-classifiers`, `source download`, `source status` and `source error-logs` refuse a name that is not one folder name (`.` or `..`, or with `/`, `\` or a control character, or longer than 255 bytes) with exit code 1, before anything under `config/sources/` is read or written.

`source status` reads pipeline state files to show ingestion progress (datasets processed, in progress, failed) without querying the database. `source error-logs` shows the full error details and the relevant mongoimport log output for failed datasets.

`source pending` counts what `run` would take with its usual settings: no `--filter`, and `parse` skips the files that already have a lingua output. Each classifier of `ml` is a step of its own, and `sr_ml` and `postgres_ml` count result files, one per classifier and input file. It only reads: it writes nothing and asks no database, so a load whose state files are gone counts every file until its next run. A step whose config, files or state cannot be read says so and leaves the others. A name that is not a configured source ends with exit code 1. The web UI shows the same figures (see [What "to run" counts](webui.md#what-to-run-counts)).

## Pipeline (`python sdp.py run`)

| Command | What it does |
|---|---|
| `python sdp.py run <profile>` | Run a pipeline profile. Every profile exits with code 1 when a file failed (outside watch mode) |
| `python sdp.py run <profile> --source <name>` | Run for a specific source (`-s`; auto-selects if only one is configured) |
| `python sdp.py run <profile> --build` | Rebuild the Docker image before running |
| `python sdp.py run <profile> --filter <pattern>` | Only process files matching the pattern (`-f`; an fnmatch glob on the file ID, e.g. `"*2024*"`, `"RS_2024-*"`) |
| `python sdp.py run parse --no-skip-lingua-files` | Parse only: also parse files that already have a lingua output (`<OUTPUT_PATH>/lingua/<data_type>/<id><suffix>.{csv,parquet}`, the suffix being the source's `lingua.suffix`). By default parse skips them, so you can delete old extracted and parsed files without re-decompressing on the next run |
| `python sdp.py run parse --skip-lingua-files` | Parse only: skip files that already have a lingua output. This is the default; the flag is kept so existing scripts keep working, and cannot be combined with `--no-skip-lingua-files` |
| `python sdp.py run <profile> --classifier <name>` | `ml`, `lingua` and `sr_ml` only: run a single classifier from the configured list (`-c`; e.g. `toxic_roberta`) instead of all of them |
| `python sdp.py run ml --worker <name>` | On the main machine, `ml` only: run the classifiers on a GPU worker added with `worker add` instead of on this machine. The source's parsed and output folders must be inside the worker's shared folder, and the worker must answer a ping at the same SDP version. The worker's output is followed here until the run ends and the exit code is the run's; Ctrl-C cancels the run on the worker. Refused with `--build`, `--skip-lingua-files` and `--no-skip-lingua-files`. See [A GPU worker](gpu-worker.md) |

Valid profiles: `parse`, `lingua`, `ml`, `postgres_ingest`, `postgres_ml`, `mongo_ingest`, `sr_ingest`, `sr_ml`. The `jobs` profile starts with `python sdp.py db start jobs`, not `run`. `--build` is needed after code or dependency changes; it always builds locally, also at a release tag, where `sdp` otherwise pulls the release's published images (see [Install steps](install.md#install-steps)).

## Runs (`python sdp.py runs`)

| Command | What it does |
|---|---|
| `python sdp.py runs list [--limit N] [--json]` | List the pipeline runs: the recorded runs (started in a terminal on Linux, or from the web UI), newest first and at most N of them (1 to 1000, default 50), then the runs without a record that are alive now; with id, kind, profile, source, state, start and end time and exit code |
| `python sdp.py runs logs <run_id> [--tail LINES] [--follow]` | Print the output of a run; `--tail` prints only the last LINES lines, `--follow` keeps printing until the run ends (Ctrl-C to stop) |
| `python sdp.py runs logs <run_id> [--offset BYTES] [--limit BYTES]` | For a recorded run, start at byte `--offset` of its log (default 0) and print at most `--limit` bytes (default: to its end); for the output Docker holds, `--limit` keeps its end (default 65536 bytes) |
| `python sdp.py runs cancel <run_id>` | Cancel a run: its container is sent the interrupt signal |

On Linux, `python sdp.py run` records every run it starts on this machine, also when the web UI and the broker are off. Once its checks and questions are done it prints the run's id (`Run: r<date>T<time>-<6 hex digits>`) and keeps a record and the output in `.sdp/runs/<id>/`, which only you can read: the run stays in `runs list` with its exit code after its container is gone, and `runs logs <id>` prints its whole output. The record holds the profile, the source, the options, the times and the outcome, never a password. In the saved output the database admin password and the `HF_TOKEN` that the run was given are overwritten with `*`; the terminal shows the output as it is. For `run ml`, when `HF_TOKEN` is not set in the environment, `sdp` first asks `docker compose` for the value it reads from `.env`, so that the token is overwritten however it is written there. For every other run, when the deployment has a `.env`, `sdp` first lets `docker compose` check that it can read the file, because its message about a line it cannot read can quote a credential. When either check fails, the run still starts and is recorded with its exit code, a warning is printed and its output is not saved. Nothing deletes old records and logs: remove a folder under `.sdp/runs/` to free its space. `runs cancel` ends a run as `cancelled`. On a terminal, Ctrl-C goes to the program in the container: a run that it ends (exit code 130) is `cancelled`, and a program that catches it and exits with a code of its own, 3 for example, leaves the run `finished` with that code. When `sdp` itself gets the interrupt, as it does when the output is redirected to a file, the run is `cancelled`.

When the record or the output cannot be saved, the run goes on with its usual exit code and a `Warning:` line on standard error says what is not saved. `sdp` that is killed, or a run whose container outlives the command, leaves no outcome: the run reads `detached` while its container is alive and `lost` afterwards.

A run without a record (on another system, when its record could not be made, or started by an older version) is found through Docker while its container is running, with an id of the form `live-<12 hex digits>`, and its output is at most its last 500 lines. `runs logs` and `runs cancel` take both kinds of id. A pipeline started with `docker compose up` instead of `python sdp.py run` is not listed, and neither is a run that is still in its checks or a run sent to a GPU worker from a terminal (`run ml --worker`), which runs no container here. `runs cancel` sends the run's container the interrupt signal, so the stage ends through its own interrupt handling instead of being killed. The `runs` commands refuse a `.sdp/` folder in the deployment folder that belongs to another user, with the message `the run state folder cannot be used`, and `run` started by another user goes on without a record: run `run`, `runs`, `broker` and every other command that uses this folder as the same user.

## GPU workers (`python sdp.py worker`)

| Command | What it does |
|---|---|
| `python sdp.py worker add <name> --shared-folder <path> --gpus <ids> [--gpu-shared-folder <path>]` | On the main machine. Add a GPU worker: make its folder `<path>/.sdp-workers/<name>/`, record it with its GPUs in `.sdp/workers.json` and print the finished command to run on the GPU machine, `python sdp.py worker start <name> --shared-folder <GPU path>`. The name is 1 to 32 characters from `a-z`, `0-9`, `_` and `-`, starting with a letter or digit; `--shared-folder` is the absolute path at which this machine mounts the shared folder, `--gpu-shared-folder` the one at which the GPU machine mounts it (default: the same); `--gpus` (required) the GPU ids every run on the worker uses, 1 to 16, comma-separated, as `nvidia-smi` numbers them on the GPU machine (`--gpus 0,1`) |
| `python sdp.py worker list [--no-ping]` | On the main machine. Ping every worker (up to 10 seconds) and list them: shared folder, GPUs, responding or not, SDP version, GPU image, the run in hand, and the start line of a worker that does not respond. With `--no-ping` nothing is pinged and nothing waits: the workers are listed without whether they respond |
| `python sdp.py worker remove <name>` | On the main machine. Remove a GPU worker: its record here and its folder in the shared folder. Refused while a run of it is alive, or while it answers a ping naming a run in hand |
| `python sdp.py worker start <name> --shared-folder <path>` | On the GPU machine, in a clone of SDP at the main machine's version. `<path>` is where THIS machine mounts the share. Checks Docker, the shared folder and the worker's folder in it (made by `worker add`; warns when Docker lists no NVIDIA runtime), pulls the worker image at a release or builds `sdp-worker:local` from the clone otherwise, makes `~/.cache/huggingface` and starts the container `sdp-worker-<name>`. Passes `SDP_WORKER_HF_TOKEN` and `SDP_WORKER_POLL_SECONDS` to the worker by name when they are set. Says so and does nothing when the container already runs |
| `python sdp.py worker stop <name>` | On the GPU machine. Stop and remove the container `sdp-worker-<name>`; says so when there is none |

A worker runs the `ml` profile's classifiers on another machine, through a folder both machines share; send it a run with `python sdp.py run ml --worker <name>`. See [A GPU worker](gpu-worker.md).

## Broker (`python sdp.py broker`)

| Command | What it does |
|---|---|
| `python sdp.py broker passwd` | Set the management password with which a session logs in (asked twice, not echoed) |
| `python sdp.py broker start [--foreground]` | Start the broker in the background (or in this terminal with `--foreground`, until Ctrl-C) |
| `python sdp.py broker stop [--force]` | Stop the broker; it lets a running action finish first, `--force` ends that action |
| `python sdp.py broker status` | Say whether the broker runs, its pid, since when, the socket's path, and whether a password is set |
| `python sdp.py broker audit [--limit N] [--json]` | Print the newest N lines (1 to 10000, default 50) of the broker's audit log |
| `python sdp.py broker audit --verify` | Check the chain of the whole audit log (exit code 1 on a break or a log that cannot be read) |

The broker is a host process on a unix socket through which a logged-in web UI session runs a fixed list of typed actions. See [Web UI](webui.md#commands).

## Web UI (`python sdp.py webui`)

| Command | What it does |
|---|---|
| `python sdp.py webui setup` | Ask the port, the addresses the page is opened at besides this machine (IP addresses and names, or `all` for every address) and the certificate (generated or your own); build the image `sdp-webui`; print the certificate's fingerprint |
| `python sdp.py webui start` | Start the web UI's container and say whether the broker answered from inside it |
| `python sdp.py webui stop` | Stop and remove the container (exit code 1 when it was not running) |
| `python sdp.py webui rebuild` | Rebuild the image `sdp-webui` from the saved settings, with no questions, then stop the web UI (when it runs) and start it; logged-in sessions end. A failed build leaves the running web UI as it was (exit code 1). Use it to pick up new code; run `webui setup` only to change the settings. At a release tag the published image is pulled instead and built only when that fails (see [Install steps](install.md#install-steps)). |
| `python sdp.py webui status` | Say whether it runs, where it answers and the certificate's fingerprint and end date (exit code 0 when it runs) |
| `python sdp.py webui unsetup` | After a confirmation, remove the container, the network, the image and `.sdp/webui/` |

See [Web UI](webui.md).

## Chat (`python sdp.py chat`)

| Command | What it does |
|---|---|
| `python sdp.py chat setup` | Choose Pi to connect later, or supply a Claude subscription token or an OpenAI-compatible endpoint, model and key (secrets asked without echo); set the work folder's soft cap; build the images `sdp-gateway` and `sdp-sandbox` |
| `python sdp.py chat connect <operation> [--models <ids>]` | [Connect or disconnect an account](chat.md#connect-an-agent) for the deployment: `login`, open the link in **Configure agent → Pi**, then `finish` for ChatGPT, `api` with `--models` for OpenAI, `claude` for Claude, or `remove-codex`, `remove-api`, `remove-claude`. Enter secrets only at the hidden prompt. |
| `python sdp.py chat start` | Start the gateway and the sandbox, and attach the running MCP server of each database that is on a read-only user; refuses when no database can be read, saying why for each |
| `python sdp.py chat stop` | Stop and remove both containers and the chat's two networks, and detach the databases (exit code 1 when it does not run) |
| `python sdp.py chat rebuild` | Rebuild the images `sdp-gateway` and `sdp-sandbox` from the saved settings, with no questions, then stop the chat (when it runs) and start it. A failed build leaves the running chat as it was (exit code 1). Use it to pick up new code; run `chat setup` only to change the settings. At a release tag the published images are pulled instead and each built only when its pull fails (see [Install steps](install.md#install-steps)). |
| `python sdp.py chat status` | Say whether each container runs, the back end, which databases the chat can read now (and which dropped out since the start) and the work folder's size against its soft cap (exit code 0 when it runs) |
| `python sdp.py chat settings` | Show the chat's settings for the whole deployment: the read-only query limit of its MongoDB and StarRocks MCP servers (`CHAT_QUERY_TIMEOUT_SECONDS`, 90 seconds by default); PostgreSQL ignores it |
| `python sdp.py chat query-limit [<seconds>]` | Show the read-only query limit, or set it (whole seconds, 1 to 3600): written to `.env`, and when the chat runs its MongoDB and StarRocks MCP servers are started again with it (the gateway and the sandbox go on; running chats keep their own waits until `chat stop` and `chat start`) |
| `python sdp.py chat auto-title [on\|off]` | Show whether a new chat gets a short title made from its first question by the chat's model (`CHAT_AUTO_TITLE`, on by default), or set it: written to `.env`, taken by the chat at its next start (`chat stop`, then `chat start`); nothing is restarted |
| `python sdp.py chat claude-code [--install <version>]` | Show the installed Claude Code version and the version the deployment was tested with, or install `stable`, `latest` or an exact version: downloaded on this machine, checked against the release manifest (size and SHA-256), stored under `.sdp/chat/claude-code/` and used by the chat from its next turn on; a failure installs nothing |
| `python sdp.py chat prompt [--instructions-file=<path>] [--queue-file=<path>] [--reset]` | Show the starting prompt of new chats (its instructions and queue instructions; the deployment's facts are always added), set a part from a UTF-8 file (the other part is kept), or go back to the built-in prompt; written to `.sdp/chat/prompt/prompt.json`, used at once by chats made afterwards, while each chat keeps its own |
| `python sdp.py chat unsetup` | After a confirmation, remove the two images, the chat's settings and credentials and the installed Claude Code; after a second one, also all chats and their files (`.sdp/chat/work`). Refused while the chat's containers exist |

You ask the chat in the web UI's Chat window (start the web UI after `chat start`). See [Chat](chat.md).

## Configuration files (`python sdp.py config`)

| Command | What it does |
|---|---|
| `python sdp.py config list` | List the `.yaml` and `.conf` files under `config/` (at most two folders down; no symbolic link, no `user.yaml`), each marked editable or read-only. The editable ones are the deployment's override files: everything under `config/sources/` and `config/db/`, every `*.local.conf` and `config/jobs/config.local.yaml`; the others are shipped defaults |
| `python sdp.py config show <file>` | Print the text of one listed file, named as `config list` shows it (for example `ml/gpu_classifiers.yaml`) |
| `python sdp.py config set <file> --text-file <path>` | Replace an editable file with the text of a UTF-8 file (Windows line endings are read as Unix ones), in one step and keeping the file's mode. Refused, with nothing written, for a read-only file and for a `.yaml` text that does not parse (the error gives its line and column). Nothing is restarted |
