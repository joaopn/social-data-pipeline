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

Open `https://localhost:<port>/`, by default `https://localhost:8443/`. The first visit shows the browser's certificate warning: compare the certificate's SHA-256 fingerprint with the one `webui setup` printed (see [The certificate](webui.md#the-certificate)). Log in with the management password. The web UI opens on the Chat window; **Management** in the top bar opens the pipeline's pages: the column on the left leads to the Overview, each source, Services, Runs and System.

![The web UI's login form, asking for the management password](../assets/webui/login.png)

## Set up a database

Open **Services** in the left column and click **Set up a database…**. It asks the questions of `python sdp.py db setup` in steps: the databases, the data base path and the export path, then each database's paths, ports and memory, then authentication and users. A field left empty takes the terminal's default.

To use the chat later, turn authentication on and create a read-only user: the chat reads a database only through its MCP server on the database's read-only user.

![Set up a database, step 1: StarRocks and MongoDB chosen, the data base path and the export path, and the command python sdp.py db setup it stands for](../assets/webui/db-setup.png)

## Add a source

Click **+ Add** beside **Sources** in the left column. It asks the questions of `python sdp.py source add` in seven steps: **Origin**, **Files**, **Fields**, **What happens to it**, **Classifiers**, **Databases** and **Review**. On **Files** you choose the name, the data types, the four folders and the file format; on **What happens to it** you switch on the steps the source goes through (parsing, language detection, the classifiers, the databases to load) and see its execution graph redrawn as you do.

Then put the dumps in the dumps folder you chose, for Reddit by default `data/dumps/reddit/submissions/` and `data/dumps/reddit/comments/`. This is a file copy outside the browser. A Hugging Face dataset needs no copy: **Download now** on **Review** downloads it.

![The step What happens to it (here while reconfiguring the reddit source): switches for parse, language detection, content classification and the databases, beside the source's execution graph and the list of what will run](../assets/webui/add-source.png)

## Confirm an action

Every action shows a confirm dialog with the `sdp` command it stands for, its inputs and, where it matters, what else it acts on or destroys. It runs only once you click **Confirm**; **Leave it** does nothing. Some actions, such as a database start, a setup or adding a source, ask the management password again. Starting or cancelling a run needs none. The details are in [How an action is confirmed](webui.md#how-an-action-is-confirmed).

![The confirm dialog of python sdp.py db start starrocks: the command, its input, what it does, the management password field, and Leave it or Confirm](../assets/webui/confirm.png)

## Start the databases

Open **Services** and click **Start** on the row of a stopped database (the outcome of a setup offers **Start it now** too). With authentication on, give the database admin password in the panel that opens, then click **Start…**. The confirm dialog says what else the start takes along, such as the database's MCP server and the scheduler. A running database has **Stop** instead, and the menu **⋯** of its row holds **Change the setup…**, **Create indexes…**, **Reset: delete its data…** and **Remove the database…**.

![Services: rows for StarRocks and MongoDB running and PostgreSQL not set up, the two MCP servers and the query scheduler running, each with its button and menu, and no GPU worker added](../assets/webui/services.png)

## Run the pipeline

Click the source in the left column. Its **Pipeline** tab shows its execution graph, and beside it a panel with the selected step's state and figures. Click a step in the graph, open **Options** in the panel if you want other than the defaults, and click its **Run** button (**Run parse**, for instance). Run `parse`, then optionally `lingua` and `ml`, then the ingest profile of your database (`sr_ingest`, `mongo_ingest` or `postgres_ingest`). When the source has `lingua`, run it before the ingest: by default the ingest loads only lingua's output, so the language columns land in the main table.

![The reddit source's Pipeline tab: its files, parse and lingua done and sr_ingest running, with the panel of sr_ingest at the right and its button Follow the run](../assets/webui/source-pipeline.png)

Once a run is started, the outcome links to its run page, which follows the run's output as it goes. **Cancel this run** stops it. **Runs** lists every run.

![The run page of sr_ingest on the reddit source: its command, its facts, Cancel this run and the live output](../assets/webui/run.png)

## Keep an eye on it

The **Overview** is the first page of the Management window. On top, one line says whether the databases, the MCP servers, the scheduler and the GPU workers run. Below it comes one line per thing that wants you, such as ports open beyond this machine, services to restart and queries waiting for your approval. While a run is alive, **Running** lists it with **Status** (its log) and **Cancel…**. Then a table has one row per source: its platform and data types, its size on disk and dump files, its last run, its problems, and each step of its pipeline with the files left to run ("6 to run", "up to date"). Click a column's title to sort the table by it. Click a step to open its panel on the source's page, where you run it.

The figures are kept between views and between logins, and the head of the page says how old they are. They are read again after an action in the web UI that can change them and when a run has ended; click **Refresh** after any other change, such as dumps you copied in, or **↻** before a source's name to read only that source again (see [The pages](webui.md#the-pages)).

![The Overview: the services on one line, notices for open ports and three queries waiting, the Running block with sr_ingest on reddit, 30 of 36 files done, and the table of sources with the steps of each](../assets/webui/overview.png)

## Let agents query, through the queue

On **Services**, under **Access for agents**, set up the read-only MCP servers and the query scheduler with **Set up…** on their rows: the questions of `python sdp.py db setup-mcp` and `python sdp.py db setup-jobs`. Nothing is restarted: start the scheduler with **Start** on its row, and restart the services that the notice "Restart to apply" on the Overview names with its **Restart…**.

The Queue window needs the web UI started after the scheduler was set up. Stop and start it in a terminal, then log in again:

```bash
python sdp.py webui stop
python sdp.py webui start
```

Agents submit heavy queries over the scheduler's MCP endpoint. Approve or reject each one in **Queue → Pending**. An approved query runs with the database's admin login: read each statement before you approve it.

![The Queue window with a query of the chat's assistant opened: its target, output file and description, the whole SQL statement, and Approve, Reject and EXPLAIN](../assets/webui/queue.png)

## Ask the chat

Set up and start the chat in a terminal. To connect Pi to ChatGPT or the OpenAI API in the browser, choose Pi at setup. Then stop and start the web UI, so that it finds the chat:

```bash
python sdp.py chat setup                    # initial connection and work folder's cap
python sdp.py chat start                    # gateway and sandbox; attaches the databases
python sdp.py webui stop
python sdp.py webui start
```

Open **Chat** and use the sliders at the bottom left of the message box to [connect an agent](chat.md#connect-an-agent) and choose **Model**. Ask a question about your data. The assistant reads each database through its read-only MCP server, and draws its plots in the page. A heavy query goes to the queue instead: it waits in **Queue** until you approve it, and the assistant fetches the result in a later turn.

![A chat where the assistant put a heavy query in the queue, and the side column shows it waiting for approval](../assets/webui/chat.png)

The full detail is in the [Web UI reference](webui.md), [Chat](chat.md), [Query scheduler](query-scheduler.md) and the [CLI reference](cli.md).
