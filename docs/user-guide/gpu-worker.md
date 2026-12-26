---
title: "A GPU worker"
parent: "User guide"
nav_order: 9
---
# A GPU worker

A GPU worker runs the `ml` profile's classifiers on another machine, one with NVIDIA GPUs, while the databases and the rest of the pipeline stay on the main machine (the one with the databases and the web UI). Its outputs land in a folder both machines share, where `sr_ml` and `postgres_ml` load them as usual.

## Set it up: two steps

| On the main machine | On the GPU machine |
|---|---|
| **1. Add the worker.** In the web UI: **Management → Services → + Add a worker**, with a name, the shared folder as this machine mounts it and as the GPU machine mounts it (empty: the same path), and the worker's GPUs. In a terminal: `python sdp.py worker add gpu-01 --shared-folder /mnt/shared --gpus 0,1 --gpu-shared-folder /data/shared`. It makes the worker's folder in the shared folder and shows the finished command to run on the GPU machine. | **2. Start the worker.** In a clone of SDP at the same version as the main machine, paste that command: `python sdp.py worker start gpu-01 --shared-folder /data/shared`. It ends with "Worker gpu-01 is running." |

The name is 1 to 32 characters from `a-z`, `0-9`, `_` and `-`, starting with a letter or digit. Each path of the shared folder is the absolute path at which that machine mounts it; the two may differ (`--gpu-shared-folder` defaults to `--shared-folder`). A path may not hold `:`, `,`, a quote or a control character.

The GPUs are a setting of the worker, required when it is added: 1 to 16 GPU ids, comma-separated, as `nvidia-smi` numbers them on the GPU machine (`--gpus 0,1`). Every run sent to the worker uses them, whatever the source's own GPU setting (`gpu_classifiers.gpu_ids` in its `ml.yaml`) says; the source's configuration is not changed, and runs on the main machine keep using it. To change a worker's GPUs, remove it and add it again. A worker added before GPUs were a worker setting has none: `worker list` and the Services page say so, and a run on it is refused until it is removed and added again.

`worker start` checks, each with one sentence that says what to do when it fails: that Docker answers, that the shared folder exists, and that the worker's folder `.sdp-workers/<name>/` is in it (made by step 1). It warns when Docker lists no NVIDIA runtime. Then it pulls the worker image `ghcr.io/joaopn/sdp-worker:<version>` (at a release checkout) or builds `sdp-worker:local` from the clone (otherwise). When the worker is running already with that image, it says so and stops there; when it runs another image (the clone was updated), it stops and removes it, and starts the updated one. It then makes the Hugging Face cache `~/.cache/huggingface`, starts the container `sdp-worker-<name>` and checks that it runs. The container runs as your user with the Docker socket's group, mounts the Docker socket and the shared folder, and restarts unless you stop it. If the classifiers need a Hugging Face token (gated models), set `SDP_WORKER_HF_TOKEN` in the shell before `worker start`: it is passed to the container by name, never as text.

Then run the classifiers from the main machine: in the web UI, a classifier's step on the source's page has **Run on** under **Options**, or in a terminal:

```bash
python sdp.py run ml --source <name> --worker gpu-01
python sdp.py run ml --source <name> --classifier toxic_roberta --filter "RS_2024-*" --worker gpu-01
```

The worker's output follows in the terminal (or on the run's page) until the run ends, and the exit code is the run's. The first run after the worker starts builds the GPU image `sdp-gpu:<version>` there: the first time on a machine this takes a while, later Docker's build cache makes it quick when nothing changed. Later runs reuse it until the worker starts again. NVIDIA's terms keep that image unpublished, so it is always built on the machine that runs it. `python sdp.py run ml` without `--worker` stays on the main machine. `run ml --worker` typed on the GPU machine, where the worker was not added, says that runs are started from the main machine.

## What you need

| Where | What |
|---|---|
| Both machines | The shared folder mounted on both (an NFS mount, for instance), at any path on each; one shared folder per worker. The same SDP version. The same user id, or a shared folder whose permissions let each machine's user write the worker's folder. |
| The main machine | The source's `parsed/` and `output/` folders inside the shared folder (the `paths` of `config/sources/<name>/platform.yaml`), and the source's `ml` configuration (`config/sources/<name>/ml.yaml`). |
| The GPU machine | A clone of SDP and Python 3.11+ with PyYAML, to run `worker start`. Docker with the [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/install-guide.html). Network access to pull the worker image (at a release) and NVIDIA's PyTorch base image when the GPU image is built. |

## How the two machines talk

Only through files in `<shared folder>/.sdp-workers/<name>/`. No port is opened on either machine, neither knows the other's address, and neither gets the other's Docker. The main machine writes a task there; the worker takes it, runs the classifier container on its own Docker, and writes back the run's state and log.

The worker looks at its folder every few seconds and, while idle, writes nothing. When the main machine needs to know whether the worker is there (`worker list` or the Services page, the check before a run, a run whose log and state have been quiet for 5 minutes), it writes `ping.json` with a random token, and the worker answers on its next look with `pong.json`: its SDP version, its GPU image and the run it has in hand. No answer within about 10 seconds means "not responding". The clocks of the two machines are never compared.

```mermaid
flowchart LR
    subgraph MAIN["Main machine"]
        CLI["python sdp.py run ml --worker name, or the web UI"]
        DB[("Databases: sr_ml, postgres_ml")]
    end
    subgraph SHARED["Shared folder, mounted on both machines"]
        EX[".sdp-workers/name/: task, configuration copy, cancel, ping, pong, state, log"]
        DATA["The source's parsed/ and output/"]
    end
    subgraph GPU["GPU machine"]
        W["sdp-worker-name container"]
        C["sdp-gpu classifier container"]
    end
    CLI -->|"writes the task, the ping"| EX
    EX -->|"pong, state, log"| CLI
    W -->|"reads the task and the ping, writes back"| EX
    W -->|"starts on its own Docker"| C
    C -->|"reads parsed/, writes output/"| DATA
    DATA -->|"loads the outputs"| DB
```

## What crosses the shared folder

| Crosses | Does not cross |
|---|---|
| The task: the run id, the source's name, the classifier (or all), the file filter, the paths of the source's `parsed/` and `output/` and of the configuration copy, relative to the shared folder | `.env` and every password |
| A copy of only the configuration the `ml` stage reads: `ml/pipeline.yaml`, `ml/gpu_classifiers.yaml`, `ml/user.yaml` when it exists, and the source's `platform.yaml` and `ml.yaml`, the copy of `ml.yaml` with `gpu_ids` set to the worker's GPUs | Database settings, credentials, and the configuration of other sources |
| The ping and the pong (a token; the worker's SDP version, GPU image state and run in hand) | The Hugging Face token: it is a setting of the worker (`SDP_WORKER_HF_TOKEN`), never written to the shared folder |
| The run's state and log, and a cancel file | Access to either machine's Docker |

The classifier container on the GPU machine mounts the source's `parsed/` read-only, its `output/` read-write, the configuration copy read-only and the worker's Hugging Face cache.

## What is refused

The worker writes why in the run's state, and the run ends with that sentence: a task of another SDP version than its own; a source name that is not a single folder name, or a classifier or file filter of the wrong form; a `parsed`, `output` or configuration path that leaves the shared folder (through `..` or a link) or does not exist; a task file it cannot read.

Before anything is written, `run ml --worker` on the main machine refuses a profile other than `ml`, `--build` (the worker builds its own GPU image), `--skip-lingua-files` and `--no-skip-lingua-files`; a worker not added here, or one without GPUs (added before GPUs were a worker setting); a source without `ml.yaml`, or whose `parsed/` or `output/` is not inside the shared folder, or whose `parsed/` does not exist; and, last, a worker that does not answer the ping or runs another SDP version.

## Cancel and a silent worker

- **Cancel.** Ctrl-C in the terminal, or **Cancel** on the run's page in the web UI, writes a cancel file. The worker stops the container with the interrupt signal (up to 30 seconds' grace) and reports the run cancelled; the main machine waits up to 90 seconds for that report. A second Ctrl-C stops waiting at once; the cancel file stays, so the worker still stops the run when it reads it. What the run wrote until then stays in `output/`.
- **A silent worker.** When a run's log and state have not changed for 5 minutes, the main machine pings the worker. If it does not answer, the output says so once and the run is still followed: it ends only when the worker reports its end, or when you cancel it.
- **One run at a time.** A worker takes one task at a time, oldest first. A run sent while it is busy waits, and the output says so.
- **The worker restarts.** If the worker container stops during a run, the classifier container keeps running; when the worker starts again it follows that container again rather than starting the run twice.

## Stop or remove a worker

On the GPU machine, `python sdp.py worker stop gpu-01` stops and removes the worker's container (a classifier run it had in hand goes on, and the next `worker start` follows it again).

On the main machine, `python sdp.py worker remove gpu-01` (or **Remove the worker…** in the menu of the worker's row on **Services** in the web UI, with the management password) removes the worker's record and its folder in the shared folder (its tasks, run states and logs). It is refused while a run of the worker started from the web UI is alive, and while the worker answers a ping naming a run in hand (it waits up to 5 seconds for that answer).

To update the worker, update its clone on the GPU machine and run the `worker start` line again: it replaces the running worker with the updated one (a classifier run it had in hand goes on, and the new worker follows it again), and the next run rebuilds the GPU image. To move both machines to a new SDP version: update the main machine, then do this on the GPU machine.

## Limits

- A run goes to the worker you name; there is no scheduling across workers.
- A run started in a terminal with `--worker` is followed only by that terminal. It is not a recorded run: `runs list` does not show it, and `worker list` shows it as the worker's run in hand.
- The log arrives in pieces, a few seconds behind the worker (a network file system holds file changes back for a moment).
- If the main machine's follower of a run stops (the terminal closes, the machine restarts), the worker finishes the run anyway.

## Worker settings

`worker start` sets them in the worker's container.

| Variable | Meaning |
|---|---|
| `SDP_WORKER_SHARED_FOLDER` | The shared folder as the GPU machine mounts it (`--shared-folder`), mounted in the worker's container at the same path |
| `SDP_WORKER_NAME` | The worker's name; its folder is `<shared folder>/.sdp-workers/<name>` |
| `SDP_WORKER_HF_CACHE` | The Hugging Face cache on the GPU machine (`~/.cache/huggingface`), mounted into the classifier container |
| `SDP_WORKER_HF_TOKEN` | The Hugging Face token handed to the classifier container; passed on when set in the shell that runs `worker start` (optional) |
| `SDP_WORKER_POLL_SECONDS` | How often the worker looks for a new task, 0.5 to 60 seconds; passed on when set in the shell that runs `worker start` (optional, default 2). The ping is looked at every 2 seconds whatever this is |
