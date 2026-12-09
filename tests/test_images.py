"""The tag of SDP's images for a deployment folder (`images.image_tag`): the release's published images only where the folder's code is exactly that release, else `local` (built from the folder). Temporary git repositories; no network, no Docker."""

import subprocess

from social_data_pipeline import images

VERSION = "9.9.9"


def _git(root, *arguments):
    subprocess.run(["git", "-C", str(root), "-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", *arguments], check=True, capture_output=True)


def _release_checkout(root):
    """A repository whose HEAD is the commit of the tag `v<VERSION>`."""
    _git(root, "init", "-q")
    (root / "sdp.py").write_text("print('release')\n")
    _git(root, "add", "sdp.py")
    _git(root, "commit", "-q", "-m", "release")
    _git(root, "tag", f"v{VERSION}")


def test_a_clean_checkout_of_the_release_tag_uses_the_version(tmp_path):
    """Bug class: a release checkout building instead of pulling, or an ignored or untracked file (`.env`, data) counting as a change."""
    _release_checkout(tmp_path)
    (tmp_path / ".env").write_text("SOURCE=x\n")
    assert images.image_tag(str(tmp_path), VERSION) == VERSION


def test_another_commit_or_a_tracked_change_uses_local(tmp_path):
    """Bug class: code and image disagreeing, a published image run against edited or newer code."""
    _release_checkout(tmp_path)
    (tmp_path / "sdp.py").write_text("print('edited')\n")
    assert images.image_tag(str(tmp_path), VERSION) == images.LOCAL_TAG
    _git(tmp_path, "commit", "-q", "-am", "after the release")
    assert images.image_tag(str(tmp_path), VERSION) == images.LOCAL_TAG


def test_a_folder_that_is_no_git_checkout_uses_the_version(tmp_path):
    """Bug class: a release archive (no `.git`) building every image although its code is the release's."""
    (tmp_path / "sdp.py").write_text("print('release')\n")
    assert images.image_tag(str(tmp_path), VERSION) == VERSION
