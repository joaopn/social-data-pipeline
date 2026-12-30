---
title: "Broker, web UI and chat"
parent: "Architecture"
nav_order: 9
---
# Broker, web UI and chat

Three pieces let a person drive one deployment from a browser without giving the browser's side any power of its own. The **broker** is a host process, next to the CLI, that listens on a unix socket in the deployment folder and runs a fixed list of typed CLI actions for a logged-in session. The **web UI** is a container that serves the page over HTTPS and holds nothing but the broker's socket folder, its certificate, the folder where it saves its figures and, when they are there, the scheduler's control and results folders and the chat's socket folder. The **chat** is two containers: a sandbox, where the assistant runs, whose only network peer is a gateway that holds the model's credential and reaches the model and the databases' MCP servers for it. This page describes what each piece holds, keeps and checks, and for each what it defends against, and what not. How to use them is in [Web UI](../user-guide/webui.md) and [Chat](../user-guide/chat.md).

## How it connects

```mermaid
flowchart LR
    B[Browser] -->|"HTTPS on the web UI's port"| W["web UI container (network sdp-webui)"]
    W -->|".sdp/socket/broker.sock"| BR[broker on the host]
    BR -->|one process per action| CLI[CLI actions]
    CLI --> D[(Docker, databases, files)]
    W -->|"data/jobs/control/door.sock"| J[query scheduler]
    W -->|".sdp/chat/socket/runner.sock"| S[chat sandbox]
    S -->|sdp-chat, internal| G[chat gateway]
    G -->|sdp-chat-up| M[MCP servers]
    G -->|sdp-chat-up| J
    G --> API[model endpoints]
```

## The broker

The broker runs on the host and listens on `.sdp/socket/broker.sock`. Through that socket a logged-in session can run a fixed list of actions of the CLI: the status commands, starting, listing, reading and cancelling pipeline runs, starting and stopping databases, and a few removals. Its client is `social_data_pipeline/control/client.py`. It runs on Linux only.

### The broker's files

| Path (in the deployment folder) | What it is |
|---|---|
| `.sdp/socket/broker.sock` | The socket, in a folder of mode 0700. The full path must fit in the 108 bytes of a unix socket address; a deployment folder with a longer path is refused at start with a message saying so. |
| `.sdp/broker/password.json` | The management password as a salted scrypt hash, never the password. |
| `.sdp/broker/audit.jsonl` | The audit log: one line per login, logout, session end, refused call, accepted call, ended call and second check of the management password (`step_up_failed`, and `password_checked` for a right one given with `session.check_password`), each naming the hash of the line before it. Failed logins, requests without a valid session and read calls are only counted, in a `counts` line at most once a minute. Secrets are written as `<secret>`. |
| `.sdp/broker/broker.log` | The broker's own lines: start, stop, and the kind of any error it met (never its text). |
| `.sdp/broker/lock` | Held by the running broker; holds its pid and start time. A second broker is refused. |
| `.sdp/broker/write.lock` | Held while an action that changes something runs, by the broker and by the action's process, so that only one such action runs at a time, also after a broker crash. Starting a pipeline run holds it shared, so several runs can be started at once but none while such an action runs. |
| `.sdp/broker/calls/` | The output of an action that changes something, in two files while it runs (read and deleted when it ends). Because the action writes to files and not to the broker, it runs to its end even when the broker crashed; files that no running action owns are deleted at the next start and every 30 seconds while the broker runs, whenever no such action is alive. |

`.sdp/broker` has mode 0700 and its files 0600, whatever the umask.

### What a session can do

A session starts with a login with the management password and lasts at most eight hours. A login names its channel, `local` (the operator's own machine, as the web UI tells it) or `remote` (anything else, and the default), and each channel has its own budget of five failed logins, one given back every 30 seconds, so that failed guesses through the network never lock out a login on the operator's own machine; the audit log counts the failed logins of both as one number.

Every action is a verb of the registry (`social_data_pipeline/control/verbs.py`) with typed fields; a field that is not listed for the verb is refused. Verbs that remove, start, set up or change database services or sources, or create indexes, the chat's query time limit or its connections (`db.start`, `db.reset`, `db.unsetup`, `db.unsetup_mcp`, `db.unsetup_jobs`, `db.setup`, `db.setup_mcp`, `db.setup_jobs`, `source.remove`, `source.add`, `source.configure`, `source.add_classifiers`, `db.create_indexes`, `chat.query_limit`, `chat.connect`, `worker.add`, `worker.remove`) need the management password again with the call; five wrong ones end the session. A session can keep a database admin password, after giving the management password again; it is then added to `run.start` and `db.start` when the call carries none. A client can also have the management password checked again without any action (`session.check_password`); a wrong one counts towards the same five and is written to the audit log like any other failed second check, and a right one is written as `password_checked`.

`db.reset`, `db.unsetup`, `db.unsetup_mcp`, `db.stop` and `source.remove` are refused while a pipeline run is alive, and when Docker cannot be asked whether one is; they look for live runs only once they hold the write lock, so no run can be started between that look and the action. `db.start` of PostgreSQL (or of every service) is refused with a database password that holds a quote, `$`, a backtick or a backslash.

### How an action runs

Each action runs in a process of its own, started in the deployment folder with the request on its standard input and an environment cut down to a short list of names. A read action has at most 60 seconds and 8 run at a time, and is ended when its client has gone; an action that changes something runs to its end even when the client has gone.

A long action that is not a pipeline profile runs as a **task**: a recorded run of kind `task`, under the same supervisor as a pipeline run, with the verb and a label in its record instead of a profile and its secrets passed on standard input only. Only the verbs on the allow-list of `social_data_pipeline/control/tasks.py` run this way, one live task per key. `runs list` and the web UI show a task by its label; a cancel ends the action's process group and says what it does not undo; a task whose supervisor is gone reads `lost` without Docker being asked.

A run of `ml` sent to a GPU worker (`run.start` with a `worker`) is a recorded run whose child starts no container here: it writes the task into the shared folder and follows the worker's state and log into the run's log (see [A GPU worker](../user-guide/gpu-worker.md)). Like a task, it is never looked for in Docker and reads `lost` when its supervisor is gone; its cancel sends the child TERM, on which the child writes the cancel file and waits up to 90 seconds for the worker to report the run cancelled.

What leaves the broker has every database password a session holds or held, every one of at least 8 characters a request carried in its fields (a shorter one is overwritten in that request's own reply only), and the `HF_TOKEN` of its environment, overwritten with `*`, as is the rest of every `$ docker compose` line the CLI prints; an answer too large to go through that is refused rather than sent. The log of a pipeline run that has not ended is served without its last few bytes (as many as the longest of those secrets, less one), so that a secret it is still writing is never shown half written; once the run has ended, its log is served to the end. The audit view (`audit.list`) is overwritten with the sessions' passwords and the environment's token only, so that words sent as passwords cannot blank it.

Not bounded or not done, on purpose: the output files of an action have no size limit (the CLI's actions print little); a process that an action leaves behind after it has ended is not ended by the broker; and whether a group is the operator's private one is best effort where accounts come from a directory service that is not enumerated.

### What the broker defends against, and what not

The broker defends against:

- **Another user of the machine.** The socket's folder is 0700, and a connection from any other user id, read from the kernel, is closed without a reply. The broker refuses to start when the CLI, the package, the `control` package folder or its own folders belong to another user or can be written by the group or by others.
- **Whatever can send bytes to the socket** (the web UI's container). One request per connection, at most 64 KiB and ten seconds to arrive; nothing but `hello` and `login` is answered without a valid session; only the registry's verbs, with typed fields, deny by default.
- **A stolen session token.** It can run the typed verbs only, and needs the management password again for anything that removes or starts services.

It does NOT defend against a program that runs on the host as the operator: such a program already has Docker and the deployment's files.

## The web UI

### What the container holds and what it does not

| It has | It does not have |
|---|---|
| The broker's socket folder (`.sdp/socket`), mounted read-only at `/run/sdp`: it can connect to the socket, not remove or create anything there | The Docker socket, the deployment folder, `.env`, any database password, the broker's own folder, the scheduler's job store (`data/jobs` itself) |
| When they pass their checks at the start: the scheduler's control folder (`data/jobs/control`) read-only at `/run/sdp-jobs`, and its results folder read-only at `/run/sdp-results` | A way to write into either |
| When it passes its check at the start: the chat's socket folder (`.sdp/chat/socket`) read-only at `/run/sdp-chat` | The chat's work folder, its credential or settings |
| The certificate folder (`.sdp/webui/tls`), mounted read-only at `/tls` | Any other mount; a writable root file system (only a 16 MiB `/tmp` without exec) |
| When it can be used at the start: the folder of the saved figures (`.sdp/webui/cache`) at `/run/sdp-cache`, the only mount it can write to | Anything else of the host it could change |
| The broker's client, the rules by which it opens a file, and the web package, and FastAPI, Jinja2 and uvicorn | The CLI, the verb registry, the setup code, PyYAML |
| The operator's user and group id, no capabilities, no new privileges, at most 256 processes and 512 MiB; two listening ports, 8443 and 8444 | A way out to the internet: its network does no masquerading, so it reaches the machine and nothing beyond |

The image pins four script files and checks each against a SHA-256 sum written in `docker/Dockerfile.webui` when it is built: htmx 2.0.4, and for the Chat window's charts Vega 6.4.0, Vega-Lite 6.5.0 and vega-embed 7.3.0 (which bundles vega-tooltip and Vega's expression interpreter). Only the Chat window's pages load the chart files. The stylesheets are the web UI's own: vega-embed and its tooltip are told not to add their own style elements (the content policy would block them), and their rules are in `chat.css`. Its Python packages (FastAPI, uvicorn, Jinja2) are installed from PyPI with lower bounds in `docker/requirements-webui.txt`, not pinned to versions or checked against hashes, as elsewhere in this project; only those static files are checked against recorded sums.

Files on the host, in the deployment folder: `.sdp/webui/` (mode 0700) with `config.json` (0600: the port, addresses, names, the certificate's fingerprint and end date) `tls/` (0700) with `cert.pem` and `key.pem` (0600), and `cache/` (0700), made by the start, with `figures.json` (0600), which the web UI writes (see [The figures of the Management window](#the-figures-of-the-management-window)). `python sdp.py webui unsetup` removes the whole folder.

### The figures of the Management window

The answers of the read actions the Management window is drawn from are kept in the web UI's memory, one set for every login (`webui/kept.py`), each until a Refresh, an action or a run's end marks it out of date. A marked answer is still shown until it was read again, and a read that fails never replaces an answer that succeeded.

Five of these reads look at a source's folders and state files: `source.settings`, `source.pending`, `source.progress`, `source.status` and `source.size`. The Overview and the window's left column never ask for them. One background reader (`webui/reading.py`) does: a single thread that asks the broker for one source after the other, one read at a time, with a time limit (75 s) above the broker's own (60 s), so that it holds one of the broker's eight read places and never gives up a read the broker still works on. It asks with the token of the session that started it last and stops when the broker has ended that session; what it had not read stays marked, and the next page opened goes on. Opening the Overview, or the left column of any other page, starts it when a source has a figure that is missing, marked, or was last asked more than a day ago (a failed read counts, so a figure that cannot be read is not asked at every view). While it works, the Overview asks the web UI every 3 seconds for what is kept (`/overview/figures`), which costs the broker nothing but the question whether the session lives. A source's own page and a row's **↻** still read in the request; the page of a source and the chat's data in reach take a kept size although it is marked, since they wait at most 5 seconds for one.

The successful answers of these five reads and of `source.list`, with their times and whether they are out of date, are saved in `.sdp/webui/cache/figures.json` (one JSON document of at most 16 MiB with a version, written beside the old one and renamed) after each source the reader finishes and after other changes to them, and read when the web UI starts. No token, password or error text is written there. The file is not trusted more than the broker: a file that is missing, damaged, too large or of another version is ignored with one line in the log, as is an answer in it that the pages could not show, and what is drawn from it passes the same checks and escaping as a fresh answer.

### Sessions

A login sends the management password to the broker and keeps nothing of it. The broker's session token stays in the web UI's memory; the browser gets only a random session id in a cookie (`__Host-sdp_session`: HTTPS only, not readable by scripts, not sent by other sites, gone when the browser closes). Every form that changes something carries the session's form token, one per session; a choice that is taken is answered with a redirect, so a reload never sends it again.

A session lasts as long as the broker's (at most eight hours) and ends at the logout, when the broker ends it (the password was changed, the broker was restarted) and when the broker cannot be reached; the login page then says why. A page or an action asks the broker on its way, so a session the broker has ended is found out at the next one: every page of the Management and Queue windows asks it (its yes is believed for 5 seconds, a download asks every time; a Management page then draws its figures from the answers kept since they were read), and every change of the Queue asks it before the scheduler. The logout is passed on to the broker under a bound of its own; when that stays full for a few seconds, the page says that the broker could not be told, and the broker's session then ends by itself within eight hours (its token was only in the web UI's memory, which drops it). Restarting the web UI logs everyone out.

A request body has ten seconds to arrive in full (408 beyond). Slow request headers are bounded only by the server's limit of 256 connections at a time. Every answer of the application carries the security headers described here; two answers come from the server itself and carry only its fixed text: its 503 when that limit is reached, and its 400 for a request it cannot parse.

### Local and remote logins

The container listens on two ports: 127.0.0.1 of this machine is published to its port 8444, every other listen address to its port 8443. A login is sent to the broker as `local` only with two signs: it arrived on 8444, and it comes from the address of the container network's gateway (as which Docker's proxy shows a client on 127.0.0.1). Any other login is `remote`. Each channel draws on the broker's budget of that name (five failed logins, one given back every 30 seconds), so that failed guesses from elsewhere never lock out a login at the machine itself.

One sign is not enough: Docker's proxy can connect from the gateway for a client of any address on 8443, and a machine that routes to the container's network through this one may reach 8444 directly with its own address. "Local" therefore means anyone on this machine who can reach 127.0.0.1, other accounts of the machine included. Where Docker's proxy is switched off for loopback traffic, a login at the machine itself counts as coming from elsewhere, which is the safe direction. With `all` as listen address, every login arrives on the ordinary port and counts as remote.

Besides, the web UI limits each client address (an IPv6 address by its /64; every local login counts as one address) to five failed logins in five minutes. That limit is best effort: the address can be the proxy's, and one IPv6 /48 holds 65,536 /64 networks. The broker's two budgets are the real bound on guessing.

### What the web UI keeps in its memory

Nothing of this is written to a file, and restarting the web UI drops all of it.

| What | How long | How much |
|---|---|---|
| Your session: the broker's token, the form token | Until the logout, the broker's end of the session (at most eight hours) or a restart | 64 sessions; a new login beyond that drops the oldest |
| Pending actions, with a database admin password typed into a form, and for a Queue action its page made once (for an approval with the whole record of the job as the scheduler sent it) | Five minutes, or until confirmed | 16 per session, and at most 4 MiB together, counted with every run of escaped text at 128 bytes besides its characters; the oldest is dropped, and an approval that alone weighs more is not kept (its page says to use the scheduler's own page) |
| Outcomes of confirmed actions: the exit code and the end of the output and the errors; for the Queue what the scheduler answered (the start of an EXPLAIN's plan or error) | As long as the session, among its newest | 32 per session (finished ones are dropped before running ones), 16 KiB of each text |
| Output views: where each open run page reads next, and its unfinished last line | As long as the session | 8 per session (the oldest is dropped; its page then says so), 64 KiB held per view |
| Whether a database admin password was kept at the broker for the session (the password itself is kept by the broker only) | As long as the session | One flag |

So a session holds at most about 5.6 MiB: 1 MiB of outcomes, 512 KiB of unfinished lines and 4 MiB of pending Queue actions (records and their pages' runs, as counted); 64 sessions that each keep approvals of the largest jobs the scheduler sends could reach about 360 MiB of the container's 512 MiB. The management password typed again for an action is passed to the broker and kept nowhere.

### The output of a run

For a run started from the web UI the output is read from its log file in pieces of 64 KiB and appended, from the log's last piece on: the web UI first asks for output past the log's end, which the broker answers with the log's size, then for the 64 KiB before it, and leaves out the line cut at their start. An address with `?offset=<byte>` starts at that byte instead (0: the whole log). The pieces are read every 3 seconds while the run is alive and at once for the rest of a run that has ended; whole lines only are appended, and the unfinished last line is shown apart until its end arrives, so that colour codes and a progress bar that rewrites its line are cleaned as one line (a line longer than 64 KiB without an end is shown as it is). For a run started in a terminal, and for a recorded run whose supervisor is gone while its container still runs, the output is what Docker holds, its last 500 lines, read every 10 seconds and replacing what is shown.

The pieces of all open views are read through four places of their own and Docker's tails through two, apart from the pages, so that open run pages cannot make the other pages busy; when those places are full, the view says it is busy and tries again in 10 seconds. A request for output the view has already shown (a stale tab) adds nothing and stops that view. The view stops when the run has ended and nothing more came, after one empty answer for a run that is lost or whose record cannot be read, and after 4 MiB in one view, where a link continues from that point in a fresh view (`/runs/<run id>?offset=<byte>`). Escape sequences, control characters and characters that change the direction of text are removed before the text is shown.

### How an approval is confirmed, and what the page does not check

Approve acts at once, without a confirm page, and what it approves depends on where it was clicked. A row's Approve sends only the job's id: the web UI asks the broker whether your session lives, reads the job from the scheduler, refuses when it is no longer pending, and approves it with the scheduler's digest of what the job runs (its target, backend, statement, output file, overwrite, collection and database) read at that moment, so it approves the job as the scheduler holds it at the click, which the row does not show. The Approve of the floating window and of the job's page sends the digest of the record they showed, read when they were drawn, so the scheduler approves only the job as it was on screen.

The floating window and the job's page show the target and backend, for MongoDB the collection and database, the output file and "overwrites an existing result" when it does (for any true value of the record's `overwrite`, as the scheduler reads it; a value that is not `true` is shown beside it), the description, and the statement exactly as the scheduler holds it, whole, in a box that scrolls, under a line with its number of lines and characters.

Every character that would not show as itself is written as an escape (`\u202e` for a change of the text's direction, `\u200b` for an invisible space, `\u0000` for a control character, a line or paragraph separator, a private character), marked, and the page says how many it found; the line break and the tab are kept. A lone surrogate (half of a character, which a hand-edited record can hold) arrives as `?`: the scheduler replaces it before it sends. A statement that is not text (a record edited by hand) is shown as its JSON, the page says so, and no hints are computed for it.

Below it are the **hints, not a check**: the words of a short list per backend that the statement holds, ignoring case.

| Backend | Hinted words |
|---|---|
| PostgreSQL | `PROGRAM`, `COPY`, `pg_read_`, `pg_ls_`, `pg_write_`, `lo_import`, `lo_export`, `dblink`, a `;` that is not the last character, a leading `ANALYZE` or `(` option list |
| StarRocks | `INTO OUTFILE`, `FILES(`, `INSERT`, `LOAD`, `SET`, a `;` that is not the last character |
| MongoDB | `$out`, `$merge`, `$function`, `$accumulator`, `$where`, also with the `$` written `\u0024` |

Words count from a word's start (`OFFSET` does not hint `SET`); a PostgreSQL dollar quote does not hide a word (`$q$COPY ...$q$` hints `COPY`); comments before PostgreSQL's leading `ANALYZE` are skipped, nested block comments as PostgreSQL nests them. An empty list proves nothing. Beside Approve, the window and the page say that the query will run with the database's admin login; beside EXPLAIN, that it plans the statement without running it, refuses a query with a second statement and never runs a leading ANALYZE.

The approval carries that digest. The scheduler compares it with the job as it is at that moment: a job that was changed since is refused ("changed"), one that is no longer pending is refused with what it is now, and nothing is approved. A job approved through the web UI names `web-<n>` in the scheduler's record.

### Changes of the Queue

Before the scheduler is asked, the web UI asks the broker whether your session still lives: a session the broker has ended (the management password was changed in a terminal, the broker was restarted) goes to the login page and the scheduler is not asked; a broker that cannot be reached refuses the change. A change whose request was sent and whose answer never came may have been done: its outcome says so. The same is said when the request could not be delivered after the connection was made: the page cannot tell the two apart and says the cautious thing.

Every page and part of the Queue window asks the broker first whether your session still lives (`audit.list` of one line), and believes its yes for 5 seconds; a download asks every time. A session the broker has ended goes to the login page, and a broker that cannot be reached shows its sentence: in both cases nothing is asked of the scheduler and no file is opened.

The Queue window's calls to the scheduler run apart from the Management pages, four at a time ("busy" beyond), with a time limit of 30 seconds for a read, 90 seconds for EXPLAIN and 75 seconds for any other change.

**Queries of the chat's assistant.** A query whose record carries `submitted_by: "assistant"` is labelled as the assistant's. The floating window and the job's page read the job after the broker's check and, for the assistant's query, say beside Approve that the assistant wrote it and beside EXPLAIN that an EXPLAIN of it runs before anyone approved it. Any other value of that field, which only a hand-edited record can have, is shown as nothing. What is sent (the job's id, for an approval its digest, `web-<n>`) is the same as for any query.

### Previews and downloads of the Queue

A part is addressed by its position among the parts (`/queue/<job id>/download/<n>`, counted from 0 in the order the preview lists them), not by its name. The web UI reads the parts itself, from its read-only mount of the results folder, and only for a job the scheduler has in its history as done: the job's folder is opened without following a link, only files named like the job's output file (or `<name>_<number><extension>`) that are regular files are offered (a link, a folder or a FIFO with such a name is not), and the part is sent from the file it opened, as a download (`application/octet-stream`, its name reduced to letters, digits, `.`, `_` and `-`). At most two downloads run at a time; a third is answered "busy".

### Everything from the sandbox is shown as text

The code the assistant writes runs in the sandbox beside the runner, as the same user: it can replace the runner's socket and make it answer anything. So the page treats every answer as hostile.

- **The socket.** Before each connection it checks that the socket's folder and the socket are of your user and closed to everyone else, and sends nothing otherwise.
- **Size and shape.** An answer larger than the runner ever sends (1 MiB) is not read, and one holding more than 20,000 objects and lists is not parsed. Every answer must have exactly the shape the runner sends, numbers within their bounds and a page of events at most 512 KiB of text, as the runner sends (else the page says the sandbox answered something it does not understand, and shows nothing of it), and every event too (else one line says so).
- **What one page shows.** One page of events is shown as at most 100,000 pieces of text, blocks and list items: the first event beyond that is a line with a link that opens the chat from that event on, and the events after it on that page say they follow; an event too long to show even on its own is shown cut, with a line saying so.
- **Text.** Every text is shown as text, with invisible and direction-changing characters as escapes such as `\u202e`. The assistant's answers are drawn by the page's own small renderer: paragraphs, headings, lists, tables, quotes, code blocks, dividers, bold, italic and code; a link, an image or HTML in an answer is shown as its literal text, never followed or loaded. A tool's name is shown only when it is a plain name.
- **Files.** File downloads and images carry `Content-Security-Policy: sandbox` and `nosniff`, so a browser never runs what is in them. A download is read through the runner's socket piece by piece.
- **Charts.** A chart spec (`<name>.vl.json`) is data the page draws with Vega-Lite, so the page's content policy (no inline code, no `eval`: the page uses Vega's expression interpreter; no request to another site) bounds what drawing it can do. What the policy does not stop is checked on the server before the page gets the spec (`/chat/<id>/spec/<name>`, `webui/vlspec.py`): a request to the web UI's own routes with your cookie (data from an address: the key `url` anywhere), a navigation away carrying data (`href`), an image mark, a data loader, a control placed into the page's own forms (`element`), a key that reaches an object's prototype, the embedding library's options set from the spec (`usermeta`, dropped), and specs too large or too deep (at most 2 MiB, 64 levels, 200,000 objects and lists, 50,000 rows, 100 layers or views; strict JSON with no NaN, Infinity, out-of-range number or repeated key). The page gets the spec as Python writes it again, with the same headers as an image, never the file's bytes; the actions menu offers only "Save as SVG" and "Save as PNG", not the editor, which would send the spec to another site.

Every page, part, download and change of the Chat window asks the broker first whether your session still lives (believed 5 seconds for a page or a part, asked again for every change, download and image): a session the broker has ended goes to the login page and nothing is asked of the sandbox. The window's calls run four at a time ("busy" beyond), with a time limit of 10 seconds (30 for sending and deleting).

### What the web UI defends against, and what not

The web UI is written for these threats:

- **Anyone who can reach an address it answers on, without the password.** Nothing but the login page, the health check and the static files is served without a session; failed logins are limited by the broker's two budgets and, best effort, per address; requests over 64 KiB and anything but form data are refused before they are read.
- **A page of another site open in your browser.** Every request that is not a GET must come from the page itself (its `Origin`), and a logged-in request must also carry the session's form token; the page cannot be framed; a foreign `Host` is refused.
- **Hostile text shown on the page** (a source name, a file name, Docker's output). Everything is escaped, the page runs no inline script and allows no script but its own, and a name becomes a link only when it is a plain name.
- **A stolen cookie.** It works only from a browser that can reach the page, only until the logout or the session's end, and only for what the broker lets a session do (typed verbs; the management password again for a database start, a database reset, removing a database, the MCP servers' configuration or the scheduler's configuration, setting up a database, setting up the MCP servers or setting up the scheduler, removing a source, adding a source, reconfiguring a source, adding classifiers to a source, creating indexes, and keeping the database admin password for the session) and for the Queue's actions, which a session the broker has ended cannot make. With it, an approval, a rejection, a kill and an EXPLAIN need no password; switching auto-accept on or raising its limit does.
- **A taken-over web UI process** (someone who gets to run code in it). Such a process holds the broker token of every live session, and reads every management password typed into the page after the takeover, which opens new logins and the verbs that need the password again. When the Queue's folders are mounted it can also ask the scheduler's control socket anything the socket takes (approve any pending query, switch auto-accept on) and read the results. It can probably reach services of this machine that listen on all of its addresses through its network's gateway: the databases, the MCP servers and the scheduler's page are published that way. What stays out of its reach: the Docker socket, the deployment's files, the internet, and anything the broker's typed verbs do not allow.

It does not defend against someone who can run programs on the host as you (that already has Docker and the files), nor against someone who has your management password. "Local" logins are those from anyone on this machine, other accounts included.

## The chat

### The chat's images

`python sdp.py chat setup` builds two images (`python sdp.py chat rebuild` builds them again from the saved settings):

| Image | Built from | What it holds |
|---|---|---|
| `sdp-gateway` | `docker/Dockerfile.gateway` | The gateway package on `python:3.13-slim`, as user 65534 |
| `sdp-sandbox` | `docker/Dockerfile.sandbox` | `python:3.13-slim` with pandas, numpy, matplotlib, pyarrow and the `mcp` package, and the chat's runner, Node.js 24 and Pi 1.12.0; as user 65534. It holds no Claude Code: the operator installs a version on the host with one click in the Chat window's **Configure agent** panel (the write verb `chat.claude_code`, also `python sdp.py chat claude-code --install`; checked against the release manifest), whose folder `chat start` mounts read-only at `/run/sdp-claude-code` |

Each image is built from a context cut down by its ignore file (`docker/Dockerfile.gateway.dockerignore`, `docker/Dockerfile.sandbox.dockerignore`) to the files that Dockerfile copies, so `.sdp` and the credential never reach Docker.

### What chat start makes

After its refusals and the choice of databases (see [What chat start does](../user-guide/chat.md#what-chat-start-does)), the running MCP container of each database is found as the container of this deployment: the compose project `sdp`, the service, and the compose working folder equal to the deployment folder. Then start makes, in order:

1. **The networks.** `sdp-chat-up`, an ordinary bridge, and `sdp-chat`, an internal network (no route out of it), IPv4 only (`--ipv6=false`), made with the IPv4 gateway mode `isolated` (`-o com.docker.network.bridge.gateway_mode_ipv4=isolated`), so that this machine has no IPv4 address on it: a plain internal network gives the machine the network's gateway address, through which a container on it could reach every service of the machine that listens on all addresses. `sdp-chat` is made once so that Docker picks a free subnet, then made again with that subnet given, so that the gateway can be given a fixed address on it: the subnet's second host address. Each time, start reads the network back and requires it to be internal, to carry the isolated gateway mode, to have no gateway address and to have no IPv6 subnet; otherwise it removes what it made and refuses (for IPv6, with a line that names Docker's default network options as the thing to check). A Docker that refuses or ignores the option cannot keep the machine itself off the chat's network: start then refuses and says that a newer Docker is needed (it never falls back to a plain internal network).
2. **The gateway's config**, `.sdp/chat/gateway/config.json`: it listens on its `sdp-chat` address only, with a [port per model connection](#model-connections) and one port per attached database: postgres on 8001, mongo on 8002, starrocks on 8003, each forwarded to that MCP server by an alias on `sdp-chat-up` (`sdp-chat-postgres-mcp`, `sdp-chat-mongo-mcp`, `sdp-chat-starrocks-mcp`) and only on its paths (`/sse` and `/messages/` for postgres, `/mcp` for the other two); with the query queue, port 8004 to the scheduler.
3. **The gateway** (`sdp-gateway`): made on `sdp-chat` at its address, connected to `sdp-chat-up`, started; start waits until it says every listener listens (a gateway that refuses its config ends with its own message, which start prints). The config folder is read-only. Only the dedicated credentials folder (`.sdp/chat/credential/agents` at `/run/sdp-credential/agents`) is writable, for token renewal. The gateway publishes no port and has no environment holding a secret.
4. **The databases are attached**: for MongoDB and StarRocks, start first checks that the image `ghcr.io/joaopn/sdp-<db>-mcp:<tag>` (the tag `sdp` gives Compose, see [Published images](docker.md#published-images)) carries the label `sdp.query-limit=1` (an image built before the limit would ignore it; start refuses then, naming the build command), then runs the chat's own copy of the MCP server (`docker compose --project-directory <deployment> --profile <db> --profile chat_<db>_mcp up --detach --no-deps --wait chat-<db>-mcp`, with `CHAT_QUERY_TIMEOUT_SECONDS` given to Compose as the value start checked) and finds its container by the same compose labels; a copy that does not start fails the start. Each database's MCP container (the copy, or for PostgreSQL the shared `postgres-mcp`) is connected to `sdp-chat-up` under its alias, and with the query queue the scheduler's container under `sdp-chat-jobs`. The compose project's own network is never touched; the copies are on it from Compose, like every service, to reach their database. `chat stop`, and a failed start, remove the copies' containers in any state.
5. **The sandbox** (`sdp-sandbox`): on `sdp-chat` only, with `.sdp/chat/work` at `/work` and `.sdp/chat/socket` at `/run/sdp-chat` (both read-write), `.sdp/chat/prompt` read-only at `/run/sdp-chat-prompt` (the folder of the saved starting prompt, not its file, so a file replaced on this machine is seen at once; start makes the folder when it is missing), `.sdp/chat/claude-code` read-only at `/run/sdp-claude-code` (even when empty, so the next turn sees a new install) and nothing else mounted. The environment gives it `HOME=/work`, the gateway's address (`SDP_CHAT_GATEWAY`), `SDP_CHAT_AGENTS=1` for the live model list, the initial back end (`SDP_CHAT_BACKEND`), the attached databases (`SDP_CHAT_DATABASES`, a comma list), the soft cap in GiB (`SDP_CHAT_CAP_GIB`), `SDP_CHAT_QUEUE=1` with the query queue, and the query time limit in seconds (`SDP_CHAT_QUERY_SECONDS`), none of them a secret. Docker's init runs as its first process (`--init`), so that what a turn's processes leave behind is reaped.

Both containers run as your uid and gid, with a read-only root, no capabilities, no new privileges, no restart, a small `/tmp` in memory, and limits on processes and memory (the sandbox: 512 processes, 4 GiB).

### Model connections

The broker's `chat.connect` verb requires the management password again. The host writes one private file per connection. The web UI gets connection status, model names and any pending sign-in link from the broker's `chat.settings`, not from the sandbox. The sandbox gets only the model list and deployment default, in `agents.json` in the read-only prompt folder. The host replaces that file at start and when connections change.

| Agent and connection | Runner model | Gateway port and request | Private file |
|---|---|---|---|
| Claude Code, Claude subscription | `opus`, `sonnet`, `haiku` | 8080, `POST /v1/messages` | `claude.json` |
| Pi, Codex through ChatGPT (`openai-codex`) | `codex:<id>` | 8081, `POST /codex/responses` | `codex.json` |
| Pi, OpenAI API (`openai`) | `api:<id>` | 8082, `POST /responses` | `api.json` |
| Pi, compatible endpoint when configured | `compatible:<id>` | 8083, `POST /chat/completions` | `compatible.json` |

Each port has its own upstream and allowed models. The gateway discards authorization supplied by the sandbox and sets the matching credentials itself. It refuses disconnected or unlisted models instead of trying another connection. Claude Code's `anthropic-beta` values and model IDs (`claude-opus-5-5`, `claude-sonnet-5-5`, `claude-haiku-5-5`) were measured with the tested version (2.1.328). Pi uses streaming responses and function tools. Its compatible endpoint accepts only the model saved at setup.

For ChatGPT, the host starts OAuth with PKCE and keeps the verifier outside the gateway mount. It checks the returned address, state and expiry before exchanging the authorization code. The gateway refreshes the login and saves rotated tokens atomically, under the same lock as connection changes, so a refresh cannot undo a sign-out. Neither the provider credentials nor the ChatGPT account ID go to the sandbox.

### The assistant's query queue

When the deployment's query scheduler runs (its `jobs` container, found by the same compose labels as the databases) and `data/jobs/control` is a real folder of yours without access for the group or others (the scheduler makes it, see [The control socket](query-scheduler.md#the-control-socket)), start also gives the gateway a way to the scheduler's [assistant endpoint](query-scheduler.md#the-assistants-endpoint):

- It makes sure `data/jobs/control/assistant.secret` holds a valid secret: one that is there and valid is kept (so the secret stays the same across restarts of the chat), one that is not valid is replaced by 32 random bytes as hex, written to a temporary file of mode 0600 that then takes the name, without following a link. A link or anything but a regular file of yours in its place is left as it is, and the chat starts without the queue.
- It copies the secret into `.sdp/chat/gateway/assistant.secret` (0600), which the gateway reads at its start from its read-only mount of that folder. The scheduler's control folder (which holds the control socket) is never mounted into the gateway.
- The gateway's port 8004 forwards `/assistant/mcp` and `/assistant/results/` to `http://sdp-chat-jobs:<port>`, the port being `JOBS_PORT` of the deployment's `.env` (8050 when it is not set), and adds the header `x-sdp-assistant` with the secret to every request on that port, and on no other. A header of that name sent by the sandbox is dropped, like every header not on the gateway's list.

The secret is never printed, put on a command line or in an environment. Queries of the assistant are marked as its own and follow their target's auto-accept like any other query: with it on the scheduler approves them itself within the target's limit, with it off each waits for a person's approval on the scheduler's page or in the web UI's Queue window.

### What the sandbox can and cannot reach

By construction, the sandbox is on `sdp-chat` only, an internal IPv4-only network on which this machine has no IPv4 address (the isolated gateway mode is about IPv4, which is why the network is refused when it comes back with IPv6; the sandbox's interface has no IPv6 address and does not reach the bridge's link-local address, which the script checks), so its only peer is the gateway, which listens there on its own address only.

`tests/e2e/manual/check_chat_isolation.py` checks this against a real Docker: the bridge of `sdp-chat` has no IPv4 and no global IPv6 address of the machine and its read-back is internal, isolated, without a gateway and without IPv6; from inside the sandbox, the gateway's ports on its `sdp-chat` address answer (the model port refuses a path that is not in its table with its own error and forwards nothing; a database's port reaches its MCP server; the port of a database left out is closed), and nothing else is reached: no address and no name on the internet, no MCP server by its own address or its alias, not the gateway's `sdp-chat-up` address, and nothing at any network's gateway address or any address of the machine. That a published port of this machine is not reached could not be shown on the development machine, whose own firewall drops what any container sends to it.

The sandbox sees neither the broker's socket folder, nor Docker's socket, nor the deployment's data folder, nor the credential (no file of it, and the token in no process's environment). It runs as your user, its root is read-only, it has no capabilities, and what it writes to `/work` and `/run/sdp-chat` lands in `.sdp/chat/work` and `.sdp/chat/socket`, owned by you. It reads the saved starting prompt from `/run/sdp-chat-prompt` and runs the installed Claude Code from `/run/sdp-claude-code`, neither of which it can change. From `sdp-chat-up`, the gateway's ports are closed: it listens on `sdp-chat` only.

### What the sandbox runs

The sandbox's command is the chat's runner (`python -m social_data_pipeline.chat`, the package `social_data_pipeline/chat/`), a small server on the unix socket `/run/sdp-chat/runner.sock` (`.sdp/chat/socket/runner.sock` on this machine, mode 0600). The Chat window of the web UI talks to it through that folder, which `python sdp.py webui start` mounts read-only. The runner keeps the chats and, for each message, runs one turn of the assistant.

**The starting prompt.** The editable parts of the role text, the instructions and the queue instructions, come from the chat's own `prompt.json` (see [Starting prompt](../user-guide/chat.md#starting-prompt)); a chat without one runs on the built-in parts, and the deployment's facts are always added. `chat.new` reads the saved prompt from `/run/sdp-chat-prompt/prompt.json` (at most 64 KiB, a link at its name not followed, exactly an object of the two texts, each at most 10,000 bytes of UTF-8 without control characters but tabs and line breaks) and copies it into the new chat's folder before the chat is listed, or refuses `prompt_unreadable` and makes nothing; every turn reads the chat's copy the same way and ends with an error before the back end starts when it cannot. The broker's `chat.prompt` (no second password check; both texts, or `reset` and no text) runs `sdp chat prompt`'s action, which writes `.sdp/chat/prompt/prompt.json` in one step or removes it.

**A Claude Code turn** is one run of Claude Code (`claude -p`, the installed version named by `/run/sdp-claude-code/current`, looked up at every turn) in the chat's folder, with the tools `Bash`, `Read`, `Write`, `Edit`, `Glob` and `Grep` and one MCP server per attached database, each reached through the gateway's port for it (postgres on 8001, mongo on 8002, starrocks on 8003). It is told that it answers questions about your databases through their MCP tools, read-only, that it makes plots with Altair and saves each as `<name>.vl.json` and `<name>.png` in its folder, its data inside the chart (at most 50,000 rows, nothing loaded from an address or a file, no images or links) and its colours left to the page, and names both in its answer unless the chart is in the chat's document, that it keeps the files it makes for you in its folder (subfolders are fine: the web UI lists their `.py`, `.png`, `.jpg`, `.svg`, `.json`, `.csv`, `.txt` and `.md` files up to three folders down) and saves the script that makes a chart beside it as `<name>.py`, so the chart's Code button finds it, that a log y axis goes in a single chart rather than two panels, that a script gets query results with `sdp_data.read_query` instead of copying values by hand, that it cannot reach the internet, and how it keeps the chat's document. It runs without asking for permissions (the listed tools and the databases' MCP tools are allowed, anything else is refused), with no settings, hooks, plugins or memory files loaded, and with an environment of its own that holds no credential: Claude Code is given a placeholder in place of a token and the gateway's address as its API address, and the gateway puts your token in. The environment also holds the gateway's address (`SDP_CHAT_GATEWAY`) and the attached databases (`SDP_CHAT_DATABASES`), which the module `sdp_data` reads: the image installs it in the interpreter's own site-packages, and a script calls `sdp_data.read_query` to get a query's rows through the same MCP server and gateway port as the assistant's tools (see [Query results in a script](../user-guide/chat.md#query-results-in-a-script)).

Each turn gets a new, empty scratch folder `/tmp/sdp-chat-<chat id>` inside the sandbox (in memory; whatever was there before is renamed away first, a link without being followed, and removed in the background, a little at a time when a leftover process keeps writing into it): it is the turn's temporary folder, and its `home/` and `matplotlib/` are the turn's `HOME` and matplotlib settings folder, so that a shell start-up file or a matplotlib setting the assistant leaves behind does not shape its next turn. Claude Code's own folder (`CLAUDE_CONFIG_DIR`) is the chat's `home/`, where its session is kept. The first Claude Code turn starts a session. Subsequent Claude Code turns can resume it.

**The model of a chat.** The runner reads `agents.json` on `hello`, `chat.new` and `chat.send`. Its `hello` reports `backend: agents`, the connected `models` and `model_default` (null if none). A model identifies both the agent and the connection, even if a subscription and an API key offer the same model ID. The browser remembers the last agent and a model per agent for new chats. The runner checks the choice against the list and keeps it in the chat's `meta.json`. A disconnected model requires a new choice or a reconnection. A generated title uses the first question's model. The gateway independently checks the requested model on each port.

**A Pi turn** uses the Pi SDK inside the same sandbox, with the same role text, chat folder, stop and time limit as a Claude Code turn. Each turn creates an in-memory Pi session from the saved history, with only the tools supplied by the runner. Pi sends requests to the gateway, not to the provider directly.

| Piece of the agent | How it works |
|---|---|
| `run_shell` | Runs a command with `bash` in the chat's `files/` folder in a process group of its own. Its output, standard output and error together, cut to 16,000 characters, and its exit code go back to the model. It is ended after 120 seconds, and whatever it leaves running in the background is ended when it returns. |
| Database tools | Every tool of each attached database's MCP server, named `<database>__<tool>`: at most 64 per database; a tool whose name does not fit `[A-Za-z0-9_-]` in 64 characters is left out, its description is cut to 1,000 characters, its input schema is kept only when it is an object under 16 KiB of at most 2,000 objects and lists, and the tools are cut when their schemas together hold more than 100,000. A call has 120 seconds, or the query time limit plus 10 seconds when that is longer and its result is cut to 16,000 characters. |
| Connections | The agent connects to each database's server through the gateway at the start of the turn (the `mcp` package in the image: SSE for postgres, streamable HTTP for mongo and starrocks); one it cannot reach is left out for that turn. |
| The loop | The model's tool calls are run in order and answered; a reply without tool calls is the answer; at most 40 model calls a turn. |
| End of a turn | Reports its time and number of model calls. Pi estimates cost for the OpenAI API, not for subscriptions or compatible endpoints. |

Pi uses the same history format as earlier OpenAI-compatible chats (`home/openai-session.json`, mode 0600). Python keeps tool calls with their results, trims tool outputs to 4,000 characters and drops the oldest whole turns to stay within 400,000 characters. It keeps the newest turn, reducing it to the question and answer if necessary. A malformed history is treated as empty and noted in `backend.log`.

**The query queue in a turn.** When `chat start` attached the queue (otherwise it printed `The assistant cannot use the query queue: <why>.` and the assistant has no such tools), the sandbox gets `SDP_CHAT_QUEUE=1` and both agents add one more MCP server, `jobs`, at the gateway's port 8004 (`http://<gateway>:8004/assistant/mcp`, streamable HTTP): for Claude Code it is in the turn's `mcp.json` and allowed as `mcp__jobs`; Pi offers its tools as `jobs__<tool>`. Its tools are those of the scheduler's [assistant endpoint](query-scheduler.md#the-assistants-endpoint): `list_targets`, `submit_postgres_query`, `submit_starrocks_query`, `submit_mongo_query`, `query_status` and `query_cancel`. The role text then has two more paragraphs: heavy queries go to the queue with these tools, after the assistant compared at least two versions of each with `EXPLAIN COSTS`; a query runs once it is approved, by the scheduler itself when its target's auto-accept is on and has room under its limit, or by you in the Queue window of the web UI, and the assistant cannot approve it, so after a submission it tells you the job id and that the query may already be approved by auto-accept or else waits for your approval, and ends its turn instead of waiting; `query_status` tells where a query stands and `query_cancel` withdraws one of its own while it is pending; the parts of a finished query's result are listed at `http://<gateway>:8004/assistant/results/<job id>` (JSON) and each part is at `http://<gateway>:8004/assistant/results/<job id>/<part number>`, the gateway's address being in `SDP_CHAT_GATEWAY`, fetched from the shell with Python's `urllib` (the sandbox image has no `curl`) into the chat's folder, where they show as the turn's files. With the query time limit, the role text says that a query on MongoDB or StarRocks that may take longer than the limit goes to the scheduler (without the queue it only names the limit). Only the assistant's own queries are visible to it there and through `query_status`. The runner's `hello` says whether the queue is attached (`queue`), and the Chat window shows it.

**The document of a chat** is `files/document.md`, whose rules are part of the role text of both agents (see [A chat's document](../user-guide/chat.md#a-chats-document)). After each turn the runner replaces a line {% raw %}`{{question}}`{% endraw %} by {% raw %}`{{question <n>}}`{% endraw %}, the index of the turn's `user` event in `events.jsonl`, and {% raw %}`{{question: <opening words>}}`{% endraw %} by that of the newest earlier `user` event (else the turn's own) that starts with these words (without a match the line stays). When the turn changed `document.md` or a file of one of its figures, the runner saves a version in the chat's `document/<number>/`, made under a temporary name and renamed, and writes one event `document` (`version`, `added`, `updated`, `text`, `restored`) in place of the `file` events of these files. The request `chat.document` returns the text (at most 64 KiB), the questions its marks name and the kept versions; `chat.document_restore` puts a version back, saves the result as a new one and writes the same event with `restored`, and no turn of the chat starts meanwhile. Every file is opened folder by folder without following a link, at most 100 marks and 100 figures are looked at in a turn, and a document that cannot be read never keeps a turn from ending.

**What carries over** from one turn to the next is only the session itself (the chat's history, kept in `home/`, which the assistant could also edit and so shape its own later turns in the same chat) and the files in `files/` (the scratch folder is new for every turn); agents, commands, output styles, skills and settings files placed in `home/` or in `files/.claude/` were measured not to be loaded.

**Deleting a chat.** A deleted chat leaves the list at once and its files are removed in the background: its folder is first renamed to `<chat id>.old-<8 hexadecimal digits>`; what a process a turn left behind keeps writing is removed a little at a time, at later turns and deletes, when a message is refused over the soft cap, and at the next start; a scratch folder whose chat is no longer listed is removed the same way.

**How a turn ends.** A stopped turn, and one past its time limit, is ended with all its processes as one process group: TERM, then KILL after 5 seconds. A process that detached itself from the group (with `setsid`) is not followed: it lives until the sandbox stops, and when it holds the turn's output open, the runner waits for the output to end for about 5 seconds in all, then lets go of it and ends the turn anyway; nothing such a process prints afterwards reaches the chat.

### How chat unsetup removes

Nothing is removed through a symbolic link: a link in place of a piece is refused and left; inside a removed folder, files, FIFOs, sockets and links are unlinked without being opened or followed, folders of any mode (000 included) and any depth are removed, one folder at a time. A folder on another file system, one of another user, and one that changes while it is removed are not entered and are left; the command then says how many entries could not be removed and exits with 1. A piece that is already gone is not an error. The exit code is 0, or 1 when something could not be removed.

## Design decisions

**The broker runs as you, on the host, not in a container.** It has to drive Docker and edit the deployment's files exactly as the CLI does, and putting that power in a container a browser can reach was the thing to avoid: the web UI's container gets a socket and nothing else. The cost is that the broker runs on Linux only, and it cannot defend against a program that already runs on the host as you.

**Nothing of a request is ever on a command line.** Each action runs in a process of its own with the request on its standard input and an environment cut down to a short list of names, so a process listing shows no input and no password. The cost is one process per action, which is why read actions are bounded to 60 seconds and 8 at a time.

**What leaves the broker is overwritten where it holds a secret.** The database passwords a session holds or held, those a request carried, and the `HF_TOKEN` are overwritten with `*` in every reply and in run logs as they are read. The cost is that this is best effort: a password shorter than 8 characters is overwritten only in its own request's reply, the end of a live log is held back, and an answer too large to search is refused rather than sent.

**The session is the broker's, and the web UI holds a socket, not power.** The web UI's container has no Docker socket, no deployment folder and no database password, and every page, download and action asks the broker on its way whether the session lives, a yes believed for 5 seconds (never for a download), so a session the broker has ended (a password change, a restart) sees nothing more after that, the kept figures of the Management window included. The cost is a broker round trip for every page, and a taken-over web UI process still holds the broker token of every live session.

**No page waits for the disks.** The figures of the sources are read by one background thread, saved in a file and drawn as they are kept, with their age in the page's head, because counting a source's files on hard disks takes longer than anyone waits for a page. The cost is that a figure can be up to a day old when something outside the web UI changed the files, until **Refresh from disk** is clicked, that a refresh of many sources takes as long as all their reads one after the other, and that the container has one folder of the host it can write to: a taken-over web UI process could leave false figures there, nothing more.

**Wrong passwords at the machine and from elsewhere are counted apart.** A login counts as `local` only when it arrived on port 8444 from the address of the container network's gateway, and each channel has its own budget of five failed logins, so guesses from the network never lock out a login at the machine itself. The cost is that "local" means anyone on this machine who can reach 127.0.0.1, and with `all` as listen address every login counts as remote.

**The sandbox holds no credential and reaches only the gateway.** The sandbox gets a placeholder in place of a token on an internal network where this machine has no IPv4 address, and the gateway swaps in the real credential for the model's address only and forwards a fixed table of paths. The cost is that `chat start` needs a Docker that supports the isolated gateway mode and refuses on one that does not, with no fallback to a plain internal network.

**The MCP servers are attached to the chat's network, not the other way round.** `chat start` connects each database's MCP container to `sdp-chat-up` under an alias and never touches the compose project's own network, so `python sdp.py db start` and `db stop` behave exactly as without the chat. The cost is that a database restarted later drops out of the chat (which `python sdp.py chat status` reports) until `python sdp.py chat stop` and `chat start`.
