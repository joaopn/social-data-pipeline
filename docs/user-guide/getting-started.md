---
title: "Getting started in the browser"
parent: "User guide"
nav_order: 2
---
# Getting started in the browser

This page takes you from an [installed](install.md) CLI to a deployment set up, data loaded and a chat answer, all from the web UI in your browser. A few steps still need a terminal; each says so.

## Start the web UI

The web UI needs Linux and a Docker without user-id mapping (see [Requirements](webui.md#requirements)). In a terminal, set the management password, start the broker, then set up and start the web UI:

```bash
python sdp.py broker passwd                 # the management password, asked twice
python sdp.py broker start                  # the host process the page works through
python sdp.py webui setup                   # port (default 8443), addresses, certificate
python sdp.py webui start                   # start the page
```

Open `https://localhost:<port>/`, by default `https://localhost:8443/`. The first visit shows the browser's certificate warning: compare the certificate's SHA-256 fingerprint with the one `webui setup` printed (see [The certificate](webui.md#the-certificate)). Log in with the management password. The web UI opens on the Chat window; **Management** in the top bar opens the pipeline's pages (Overview, Sources, Databases, Runs, System).

![The web UI's login form, asking for the management password](../assets/webui/login.png)

## Set up a database

Open **Databases → Set up a database…**. It asks the questions of `python sdp.py db setup` in steps: the databases, the data base path and the export path, then each database's paths, ports and memory, then authentication and users. A field left empty takes the terminal's default.

To use the chat later, turn authentication on and create a read-only user: the chat reads a database only through its MCP server on the database's read-only user.

![Set up a database, step 1: StarRocks and MongoDB chosen, the data base path and the export path, and the command python sdp.py db setup it stands for](../assets/webui/db-setup.png)

## Add a source

Click **Add source** at the top right. It asks the questions of `python sdp.py source add` in seven steps: **Origin**, **Files**, **Fields**, **What happens to it**, **Classifiers**, **Databases** and **Review**. On **Files** you choose the name, the data types, the four folders and the file format; on **What happens to it** you switch on the steps the source goes through (parsing, language detection, the classifiers, the databases to load) and see its execution graph redrawn as you do.

Then put the dumps in the dumps folder you chose, for Reddit by default `data/dumps/reddit/submissions/` and `data/dumps/reddit/comments/`. This is a file copy outside the browser. A Hugging Face dataset needs no copy: **Download now** on **Review** downloads it.

![The step What happens to it (here while reconfiguring the reddit source): switches for parse, language detection, content classification and the databases, beside the source's execution graph and the list of what will run](../assets/webui/add-source.png)

## Confirm an action

Every action shows a confirm dialog with the `sdp` command it stands for, its inputs and, where it matters, what else it acts on or destroys. It runs only once you click **Confirm**; **Leave it** does nothing. Some actions, such as a database start, a setup or adding a source, ask the management password again. Starting or cancelling a run needs none. The details are in [How an action is confirmed](webui.md#how-an-action-is-confirmed).

![The confirm dialog of python sdp.py db start starrocks: the command, its input, what it does, the management password field, and Leave it or Confirm](../assets/webui/confirm.png)

## Start the databases

Open **Databases → Servers** and click **Start it now** on the card of a stopped database (the outcome of a setup offers it too). With authentication on, give the database admin password in its field. The confirm dialog says what else the start takes along, such as the database's MCP server and the scheduler. The card also has **Start**, **Stop**, **Change…**, **Reset…** and **Remove…**.

![Databases, Servers: StarRocks and MongoDB running with their buttons, and PostgreSQL not set up](../assets/webui/databases.png)

## Run the pipeline

Open the source in **Sources** and click **Run…** in its header (or stay on its **Pipeline** tab). Under the source's execution graph, the **Run** card has one item per profile: pick one (or click its step in the graph), fill its few fields and click **Run <profile>**. Run `parse`, then optionally `lingua` and `ml`, then the ingest profile of your database (`sr_ingest`, `mongo_ingest` or `postgres_ingest`). When the source has `lingua`, run it before the ingest: by default the ingest loads only lingua's output, so the language columns land in the main table.

![The reddit source's Pipeline tab: its files, parse and lingua done, and sr_ingest running into StarRocks](../assets/webui/source-pipeline.png)

Once a run is started, the outcome links to its run page, which follows the run's output as it goes. **Cancel this run** stops it. **Runs** lists every run.

![The run page of sr_ingest on the reddit source: its command, its facts, Cancel this run and the live output](../assets/webui/run.png)

## Keep an eye on it

The **Overview** is the first page of the Management window. On top, one line per thing that wants you, such as ports open beyond this machine, services to restart and queries waiting for your approval. Below, each source is a badge with its platform, its size on disk, its dump files and data types, the state of each step and its failed loads; click a badge to unfold its execution graph (every step it has, with its state and its files; a step opens the source's Pipeline tab) and click again to fold it. The column at the right shows the runs alive, the state of the databases, the MCP servers and the scheduler, and the GPU workers.

![The Overview: alerts for open ports and three queries waiting, a badge per source with one unfolded to its execution graph, and the runs, services and GPU workers at the right](../assets/webui/overview.png)

## Let agents query, through the queue

Set up the read-only MCP servers with **Databases → MCP servers → Change…** and the query scheduler with **Databases → Queue setup → Change…**: the questions of `python sdp.py db setup-mcp` and `python sdp.py db setup-jobs`. Nothing is restarted: start the scheduler with **Start** under **Queue setup**, and restart the services that **Needs attention** names with its **Restart…**.

The Queue window needs the web UI started after the scheduler was set up. Stop and start it in a terminal, then log in again:

```bash
python sdp.py webui stop
python sdp.py webui start
```

Agents submit heavy queries over the scheduler's MCP endpoint. Approve or reject each one in **Queue → Pending**. An approved query runs with the database's admin login: read each statement before you approve it.

![The Queue window's Pending tab: three queries with Approve, Reject, SQL and EXPLAIN, one from the chat's assistant with its SQL open, and the auto-accept panel](../assets/webui/queue.png)

## Ask the chat

The chat is set up and started in a terminal: it asks the back end and its secret, which a browser never sees. Then stop and start the web UI, so that it finds the chat:

```bash
python sdp.py chat setup                    # back end, credential (not echoed), work folder's cap
python sdp.py chat start                    # gateway and sandbox; attaches the databases
python sdp.py webui stop
python sdp.py webui start
```

Open **Chat** and ask a question about your data. The assistant reads each database through its read-only MCP server, and draws its plots in the page. A heavy query goes to the queue instead: it waits in **Queue** until you approve it, and the assistant fetches the result in a later turn.

![A chat where the assistant put a heavy query in the queue, and the side column shows it waiting for approval](../assets/webui/chat.png)

The full detail is in the [Web UI reference](webui.md), [Chat](chat.md), [Query scheduler](query-scheduler.md) and the [CLI reference](cli.md).
