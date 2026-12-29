"""Tests for the sources' figures between the host's disks and the pages: no page asks for them, and they outlive a restart of the web UI in a file that never breaks one."""

from __future__ import annotations

import dataclasses
import json

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("starlette.testclient")

from webui_helpers import TOKEN, figures_read, log_in, source_list

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.webui import kept, queue

PAGES = ("/overview", "/overview/live", "/overview/figures", "/sources/_rail")


def test_no_page_asks_for_a_sources_figures_not_even_for_one_that_cannot_be_read(make_app, make_client, broker, door, clock):
    """Bug class: an opening that waits for the host's disks again (a figure asked in the request, or a failed one asked at every view), which nothing on the page shows but its slowness."""
    broker.answers["source.list"] = source_list(*({"name": f"s{number}", "profiles": ["parse"]} for number in range(60)))
    broker.answers["source.size"] = lambda fields: broker_client.BrokerError("timeout", "x") if fields["name"] == "s7" else {"data": {"sources": [{"found": True, "total_bytes": 5, "complete": True}]}}
    client = make_client(make_app())
    log_in(client)
    client.get("/overview")
    figures_read(client)
    # Every source is read, however many there are, each figure once.
    assert sorted(verb for verb in broker.verbs_called() if verb in kept.SOURCE_FIGURES) == sorted([*kept.SOURCE_FIGURES] * 60)
    broker.calls.clear()
    clock.now += queue.SESSION_CHECK_SECONDS + 1
    for path in PAGES:
        assert client.get(path).status_code == 200, path
    figures_read(client)
    assert sorted(broker.verbs_called()) == ["audit.list", "run.list", "run.list", "run.list", "worker.list"] and door.ops() == ["counts"]


def test_the_saved_figures_are_drawn_after_a_restart_and_a_bad_file_is_ignored(make_app, make_client, broker, settings, tmp_path):
    """Bug class: figures lost at every restart (or read again, which nobody sees but the disks), and a file that is damaged, too large or not the web UI's failing the start or a page."""
    folder = tmp_path / "cache"
    folder.mkdir()
    saved = folder / kept.FILE_NAME

    def restarted():
        client = make_client(make_app(settings=dataclasses.replace(settings, cache=str(folder))))
        log_in(client)
        broker.calls.clear()
        page = client.get("/overview")
        assert page.status_code == 200 and "1 source" in page.text
        figures_read(client)
        return page.text, {verb for verb in broker.verbs_called() if verb in kept.SAVED_VERBS}

    assert restarted()[1] == kept.SAVED_VERBS
    good = saved.read_bytes()
    assert saved.stat().st_mode & 0o777 == 0o600 and TOKEN.encode() not in good
    page, asked = restarted()
    assert "1.4 GB" in page and "Refresh from disk" in page and asked == set()

    document = json.loads(good)
    bad = [b"", good[:-20], b"\xff\xfe", b"[]", b"null", b"[" * 100_000, good + b" " * kept.FILE_MAX_BYTES, json.dumps({**document, "version": kept.FILE_VERSION + 1}).encode()]
    bad += [json.dumps({**document, "answers": answers}).encode() for answers in (None, ["x"], [{**entry, "at": "now"} for entry in document["answers"]], [{**entry, "answer": {"data": "<script>\ud800"}} for entry in document["answers"]], [{**entry, "answer": {"data": {"sources": 1}}} for entry in document["answers"]])]
    for payload in bad:
        saved.write_bytes(payload)
        assert restarted()[1] == kept.SAVED_VERBS, payload[:60]
    # The bad file is replaced by what was read since, unless something else stands in its place.
    assert restarted()[1] == set()
    saved.unlink()
    saved.symlink_to(tmp_path / "elsewhere")
    assert restarted()[1] == kept.SAVED_VERBS and not (tmp_path / "elsewhere").exists()
