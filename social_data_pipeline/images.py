"""SDP's published images: which tag a deployment folder uses, and how a host-side command fetches a published image under its local name.

Each release (git tag `v<version>`) publishes SDP's images as `ghcr.io/joaopn/<image>:<version>`. A deployment folder that is a clean checkout of that tag, or no git checkout at all (a release archive), uses `<version>`; any other folder uses `local`, a tag that is never published, so Compose builds the images from the folder's own code. Standard library and this package only.
"""

import os
import subprocess

from social_data_pipeline import __version__

REGISTRY = "ghcr.io/joaopn"
LOCAL_TAG = "local"
# The variable `docker-compose.yml` reads the tag from (`${SDP_IMAGE_TAG:-local}`).
TAG_VARIABLE = "SDP_IMAGE_TAG"
GIT_SECONDS = 30


def _git(root, *arguments):
    """The output of `git -C root <arguments>`, stripped, or None when git cannot be run or fails."""
    try:
        result = subprocess.run(["git", "-C", root, *arguments], capture_output=True, text=True, timeout=GIT_SECONDS, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return result.stdout.strip() if result.returncode == 0 else None


def image_tag(root, version=__version__):
    """The tag of SDP's images for the deployment folder `root`: `version` when `root` is not a git checkout (no `.git` in it), or when its HEAD is the commit of the tag `v<version>` and no tracked file differs from it; `local` otherwise, also when git is missing or fails."""
    if not os.path.lexists(os.path.join(root, ".git")):
        return version
    head = _git(root, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    tagged = _git(root, "rev-parse", "--verify", "--quiet", f"refs/tags/v{version}^{{commit}}")
    if not head or head != tagged:
        return LOCAL_TAG
    changes = _git(root, "status", "--porcelain", "--untracked-files=no")
    return version if changes == "" else LOCAL_TAG


def published(image, tag):
    """The registry reference of `image` (its local name, such as `sdp-webui`) with `tag`."""
    return f"{REGISTRY}/{image}:{tag}"


def fetch(docker, image, tag):
    """Make the published `image` at `tag` available under its local name `image` alone: `docker pull`, `docker tag`, then `docker image rm` of the registry name, run through `docker` (a host module's `_docker`; the pull's output printed as it comes). Returns True when it is; False, after printing a line saying so, when it must be built instead (the tag is `local`, which is never published, returns False without a line)."""
    if tag == LOCAL_TAG:
        return False
    reference = published(image, tag)
    print(f"\n  Pulling the image {reference} ...", flush=True)
    if docker(["docker", "pull", reference], capture=False, timeout=3600).returncode != 0:
        print(f"  The published image {reference} was not found: building {image} here.", flush=True)
        return False
    if docker(["docker", "tag", reference, image]).returncode != 0:
        print(f"  The published image {reference} could not be tagged {image}: building {image} here.", flush=True)
        return False
    # Only the local name is kept, so that removing it (unsetup) removes the image; while the local name holds the image this only untags, and a failure leaves an extra name, nothing worse.
    docker(["docker", "image", "rm", reference])
    return True
