---
title: "A GPU worker"
parent: "User guide"
nav_order: 9
---
# A GPU worker

A GPU worker runs the `ml` profile's classifiers on another machine, one with NVIDIA GPUs, while the databases and the rest of the pipeline stay on this one. You add the worker here, start one container on the GPU machine, and from then on a classifier run started here can run there; its outputs land in a folder both machines share, where `sr_ml` and `postgres_ml` load them as usual.

## How it works

The two machines talk only through files in a folder both of them mount: `<shared folder>/.sdp-workers/<name>/`. No port is opened on either machine, and neither gets the other's Docker. This deployment writes a task there; the worker takes it, runs the classifier container on its own Docker, and writes back its heartbeat, the run's state and the run's log.

```mermaid
flowchart LR
    subgraph MAIN["This machine: the deployment"]
        CLI["python sdp.py run ml --worker name, or the web UI"]
        DB[("Databases: sr_ml, postgres_ml")]
    end
    subgraph SHARED["Shared folder, mounted on both machines"]
        EX[".sdp-workers/name/: task, configuration copy, cancel, heartbeat, state, log"]
        DATA["The source's parsed/ and output/"]
    end
    subgraph GPU["GPU machine"]
        W["sdp-worker-name container"]
        C["sdp-gpu classifier container"]
    end
    CLI -->|"writes the task"| EX
    EX -->|"heartbeat, state, log"| CLI
    W -->|"reads the task, writes back"| EX
    W -->|"starts on its own Docker"| C
    C -->|"reads parsed/, writes output/"| DATA
    DATA -->|"loads the outputs"| DB
```

`python sdp.py run ml` without `--worker` stays on this machine, as before.

## What you need

| Where | What |
|---|---|
| Both machines | The shared folder mounted on both (an NFS mount, for instance), at any path on each. The same SDP version. The same user id, or a shared folder whose permissions let each machine's user write the worker's folder. Clocks that agree to a few seconds (NTP): this machine judges the worker's heartbeat by its own clock. |
| This machine | The source's `parsed/` and `output/` folders inside the shared folder (the `paths` of `config/sources/<name>/platform.yaml`, set with `python sdp.py source add` or `source configure`), and the source's `ml` configuration (`config/sources/<name>/ml.yaml`). |
| The GPU machine | Docker with the [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/install-guide.html). A folder for the Hugging Face cache. Network access to pull the worker image (at a release) and NVIDIA's PyTorch base image when the GPU image is built. No SDP clone is needed at a release. |

## Set it up

**1. Add the worker here.** Give it a name (1 to 32 characters from `a-z`, `0-9`, `_` and `-`, starting with a letter or digit) and the shared folder as the absolute path at which this machine mounts it. It must be an existing folder this user can write, and its path may not hold `:`, `,`, a quote or a control character. The command makes the worker's folder in the shared folder, records the worker in `.sdp/workers.json` and prints the lines to run on the GPU machine.

```bash
python sdp.py worker add gpu-01 --shared-folder /mnt/shared
```

In the web UI: **Management → Workers → Add a worker**, with the management password. The outcome page shows the same lines; copy them then, since no page shows them again.

**2. Run the printed lines on the GPU machine.** The first line sets `SHARED`: replace its value with the path at which the GPU machine mounts the shared folder (the comment above it names this machine's path, which may differ). The lines then make the Hugging Face cache folder (`$HOME/.cache/huggingface`; change both places to use another) and start the worker container `sdp-worker-<name>`. At a release the image is `ghcr.io/joaopn/sdp-worker:<version>`; on a checkout that is not a release, the lines first build `sdp-worker:local` with `docker build -f Dockerfile.worker` in a clone of the same SDP version on that machine. If the classifiers need a Hugging Face token (gated models), export `SDP_WORKER_HF_TOKEN` in that shell first: the line passes it to the container by name, never as text.

The container runs as your user with the Docker socket's group, mounts the Docker socket and the shared folder (at `$SHARED`, the same path inside the container), and restarts unless you stop it.

**3. Check that it checks in.** The worker writes a heartbeat every few seconds. `worker list` shows each worker's shared folder, its last check-in, its SDP version, its GPU image and the run it has in hand; the web UI's **Workers** tab shows the same.

```bash
python sdp.py worker list
```

**4. Run the classifiers on it.** In the web UI, the `ml` form of a source's page has **Run on**: this machine or one of the workers. In a terminal:

```bash
python sdp.py run ml --source <name> --worker gpu-01
python sdp.py run ml --source <name> --classifier toxic_roberta --filter "RS_2024-*" --worker gpu-01
```

The worker's output follows in the terminal (or on the run's page) until the run ends, and the exit code is the run's. The first run on a machine builds the GPU image `sdp-gpu:<version>` there, which takes a while; later runs reuse it. NVIDIA's terms keep that image unpublished, so it is always built on the machine that runs it. Then load the outputs here as usual (`python sdp.py run sr_ml` or `run postgres_ml`).

## What crosses the shared folder

| Crosses | Does not cross |
|---|---|
| The task: the run id, the source's name, the classifier (or all), the file filter, the paths of the source's `parsed/` and `output/` and of the configuration copy, relative to the shared folder | `.env` and every password |
| A copy of only the configuration the `ml` stage reads: `ml/pipeline.yaml`, `ml/gpu_classifiers.yaml`, `ml/user.yaml` when it exists, and the source's `platform.yaml` and `ml.yaml` | Database settings, credentials, and the configuration of other sources |
| The worker's heartbeat (time, SDP version, GPU image state, the run in hand) | The Hugging Face token: it is a setting of the worker (`SDP_WORKER_HF_TOKEN`), never written to the shared folder |
| The run's state and log, and a cancel file | Access to either machine's Docker |

The classifier container on the GPU machine mounts the source's `parsed/` read-only, its `output/` read-write, the configuration copy read-only and the worker's Hugging Face cache.

## What the worker refuses

The worker writes why in the run's state, and the run ends with that sentence:

- a task of another SDP version than its own (or of another version of the file format);
- a source name that is not a single folder name, or a classifier or file filter of the wrong form;
- a `parsed`, `output` or configuration path that is not relative to the shared folder, that leaves the shared folder once joined to the worker's path of it (through `..` or a link), or that does not exist;
- a task file it cannot read.

Before anything is written, `run ml --worker` here refuses a profile other than `ml`, `--build` (the worker builds its own GPU image) and `--skip-lingua-files`; a worker not added here, or one that never checked in, last checked in more than 60 seconds ago or runs another SDP version; a source without `ml.yaml`; and a source whose `parsed/` or `output/` is not inside the shared folder, or whose `parsed/` does not exist.

## Cancel and lost contact

- **Cancel.** Ctrl-C in the terminal, or **Cancel** on the run's page in the web UI, writes a cancel file. The worker stops the container with the interrupt signal (up to 30 seconds' grace) and reports the run cancelled; this side waits up to 90 seconds for that report. A second Ctrl-C stops waiting at once; the cancel file stays, so the worker still stops the run when it reads it. What the run wrote until then stays in `output/`.
- **Lost contact.** A worker silent for more than 60 seconds before the run has ended makes the run end here as "lost contact" (exit code 1). The worker may still finish the run: its outputs count, and a new run skips the files already classified.
- **One run at a time.** A worker takes one task at a time, oldest first. A run sent while it is busy waits, and the output says so.
- **The worker restarts.** If the worker container stops during a run, the classifier container keeps running; when the worker starts again it follows that container again rather than starting the run twice.

## Remove a worker

```bash
python sdp.py worker remove gpu-01
```

It removes the worker's record here and its folder in the shared folder (its tasks, run states and logs). It is refused while a run of the worker started from the web UI is alive, and while the worker reports a run in hand. Then, on the GPU machine, stop and remove its container: `docker rm -f sdp-worker-gpu-01`. In the web UI: **Remove…** on the worker's card, with the management password.

To move both machines to a new SDP version, update this deployment, remove the worker and add it again: `worker add` prints the lines for the new version.

## Limits

- Each machine's user must be able to write the worker's folder: use the same user id on both, or set the shared folder's permissions so that both can.
- A run goes to the worker you name; there is no scheduling across workers.
- A run started in a terminal with `--worker` is followed only by that terminal. It is not a recorded run: `runs list` does not show it, and the Workers tab shows it as the worker's run in hand while the worker reports it.
- The log arrives in pieces, a few seconds behind the worker (a network file system holds file changes back for a moment).
- If this deployment's follower of a run stops (the terminal closes, the machine restarts), the worker finishes the run anyway.

## Worker settings

The `docker run` line sets them; you change them only by hand.

| Variable | Meaning |
|---|---|
| `SDP_WORKER_SHARED_FOLDER` | The shared folder as the GPU machine mounts it (`$SHARED` in the printed lines), mounted in the worker's container at the same path (required) |
| `SDP_WORKER_NAME` | The worker's name; its folder is `<shared folder>/.sdp-workers/<name>` (required) |
| `SDP_WORKER_HF_CACHE` | The Hugging Face cache on the GPU machine, mounted into the classifier container (required) |
| `SDP_WORKER_HF_TOKEN` | The Hugging Face token handed to the classifier container (optional) |
| `SDP_WORKER_POLL_SECONDS` | How often the worker looks for a new task, 0.5 to 60 seconds (optional, default 2) |
