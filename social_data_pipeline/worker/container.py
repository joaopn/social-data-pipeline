"""The Docker argument lists of a worker: the classifier container of a task, with the settings of the `ml-gpu` service of docker-compose.yml (a test reads that file and pins the two together), and the build of the GPU image.

Compose cannot start the container on the worker: a bind source is resolved on the worker's machine, and `./config` is not there. Every call is an argument list for `subprocess`, never a shell line. The Hugging Face token is never in an argument list: the container gets `--env HF_TOKEN` by name, and Docker copies the value from the environment of the `docker` process (`docker_environment`).
"""

import os

from social_data_pipeline.worker.protocol import has_line_break_or_control

GPU_IMAGE_REPOSITORY = "sdp-gpu"
# The label the worker finds its containers by: `sdp.worker.run=<run id>`.
RUN_LABEL = "sdp.worker.run"

# The `ml-gpu` service's command and mount targets.
COMMAND = ("bash", "-c", "umask 0000 && exec python -m social_data_pipeline.orchestrators.ml")
PARSED_TARGET = "/data/parsed"
OUTPUT_TARGET = "/data/output"
CONFIG_TARGET = "/app/config"
HF_CACHE_TARGET = "/root/.cache/huggingface"

# The files of the repository the GPU image is built from, which the worker image holds in its build folder.
GPU_DOCKERFILE = "docker/Dockerfile.gpu"


def gpu_image_tag(sdp_version):
    return f"{GPU_IMAGE_REPOSITORY}:{sdp_version}"


def run_label(run_id):
    return f"{RUN_LABEL}={run_id}"


def _bind(source, target, *, read_only):
    """One `--mount` value. Docker parses it as comma-separated fields, so a source holding a comma or a quote could add fields of its own: it is refused (ValueError), as is a relative path or one with a line break."""
    if not isinstance(source, str) or not source.startswith("/") or any(ch in source for ch in ',"') or has_line_break_or_control(source):
        raise ValueError("a folder path must be absolute and hold no comma, quote or line break to be mounted")
    return f"type=bind,source={source},target={target}" + (",readonly" if read_only else "")


def run_args(task, *, image, parsed, output, config, hf_cache, gpus=True):
    """`docker run --detach ...` for the classifier container of a task: the task gives the run id, source, classifier and file filter; the caller gives the image and the host folders to mount (the task's folders after it resolved them, and its own Hugging Face cache). `gpus=False` is for checks only. Raises ValueError for a folder that cannot be passed to `--mount`."""
    args = [
        "docker", "run", "--detach",
        # The image is built or chosen on this machine; it is never fetched under its name from a registry.
        "--pull", "never",
        "--label", run_label(task["run_id"]),
        "--ipc", "host",
    ]
    if gpus:
        args += ["--gpus", "all"]
    for env in (
        "PROFILE=ml",
        f"SOURCE={task['source']}",
        f"CLASSIFIER={task['classifier'] or ''}",
        f"FILE_FILTER={task['file_filter'] or ''}",
        "PYTHONUNBUFFERED=1",
        # By name only: the value comes from the docker process's environment.
        "HF_TOKEN",
    ):
        args += ["--env", env]
    args += [
        "--mount", _bind(parsed, PARSED_TARGET, read_only=True),
        "--mount", _bind(output, OUTPUT_TARGET, read_only=False),
        "--mount", _bind(config, CONFIG_TARGET, read_only=True),
        "--mount", _bind(hf_cache, HF_CACHE_TARGET, read_only=False),
        image,
        *COMMAND,
    ]
    return args


def docker_environment(base, hf_token):
    """The environment of the `docker run` process: base plus HF_TOKEN (empty when the worker has no token, as Compose passes it)."""
    return {**base, "HF_TOKEN": hf_token or ""}


def build_args(build_folder, tag):
    """`docker build` of the GPU image from the copy of docker/Dockerfile.gpu, docker/requirements-gpu.txt, social_data_pipeline/ and config/ in build_folder."""
    return ["docker", "build", "-f", os.path.join(build_folder, GPU_DOCKERFILE), "-t", tag, build_folder]
