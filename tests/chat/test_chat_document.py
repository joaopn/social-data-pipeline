"""The chat's document in the runner (`chat/runner.py`): the question marks numbered after a turn, the `document` event in place of the `file` events, the kept versions, `chat.document` and `chat.document_restore`, with the stand-in `claude`."""

import os
import time

import pytest
from chat_helpers import INIT, result

from social_data_pipeline.chat import runner


def ask(r, chat, text, files):
    """One turn that writes `files` ({path: text}); returns its events."""
    seen = len(r.wait(chat))
    r.plan([INIT, *(["write", [str(r.work / chat / "files" / path), content]] for path, content in files.items()), result()])
    assert r.call("chat.send", chat=chat, text=text)["ok"]
    return r.wait(chat)[seen:]


def documents(events):
    return [{key: event[key] for key in ("version", "added", "updated", "text", "restored")} for event in events if event["type"] == "document"]


def file_names(events):
    return [event["name"] for event in events if event["type"] == "file"]


def test_a_new_mark_gets_its_turns_number_a_quoted_one_its_questions_and_a_numbered_one_keeps_its_own(chat_runner):
    """Bug class: a question shown over an entry it did not ask, an earlier entry renumbered by a later turn, or a mark without a match replaced by a guess."""
    r = chat_runner()
    chat = r.new()
    ask(r, chat, "Comments per  month,\nplease", {})
    second = ask(r, chat, "Now by year", {"document.md": "{{question}}\r\n- a {{question}}\n{{question: comments per MONTH}}\n{{question: never asked}}\n"})[0]["n"]
    text = f"{{{{question {second}}}}}\r\n- a {{{{question}}}}\n{{{{question 0}}}}\n{{{{question: never asked}}}}\n"
    assert r.call("chat.document", chat=chat)["result"]["text"] == text
    # A quoted opening that the turn's own question shares names the earlier question.
    assert ask(r, chat, "Comments per month, as a document", {"document.md": "{{question: Comments per month}}\n"})
    assert r.call("chat.document", chat=chat)["result"]["text"] == "{{question 0}}\n"
    third = ask(r, chat, "And a log axis", {"document.md": text + "{{question}}\n"})[0]["n"]
    shown = r.call("chat.document", chat=chat)["result"]
    assert shown["text"] == text + f"{{{{question {third}}}}}\n" and shown["cut"] is False
    assert shown["questions"] == [{"n": second, "text": "Now by year"}, {"n": 0, "text": "Comments per  month,\nplease"}, {"n": third, "text": "And a log axis"}]


def test_a_turn_that_changes_a_figure_gives_one_document_event_in_place_of_its_files(chat_runner):
    """Bug class: a figure of the document also shown as a file of the turn, a figure rewritten without the document noticing, or another file's event lost with them."""
    r = chat_runner()
    chat = r.new()
    events = ask(r, chat, "Plot", {"document.md": "{{question}}\n{{figure a: A}}\n{{figure b sr_0123abcd}}\n- up\n", "a.vl.json": "1", "a.py": "1", "b.png": "1", "c.png": "1"})
    assert documents(events) == [{"version": 1, "added": ["a", "b"], "updated": [], "text": True, "restored": None}]
    assert file_names(events) == ["c.png"] and events[-1]["type"] == "end"
    events = ask(r, chat, "Bigger", {"a.vl.json": "22", "c.png": "22"})
    assert documents(events) == [{"version": 2, "added": [], "updated": ["a"], "text": False, "restored": None}] and file_names(events) == ["c.png"]
    events = ask(r, chat, "Only c", {"c.png": "333"})
    assert documents(events) == [] and file_names(events) == ["c.png"]


def test_a_restore_brings_back_the_text_and_the_figures_as_a_new_version_and_is_refused_during_a_turn(chat_runner):
    """Bug class: an old text over the new figures, a restore that loses the state it replaced or a figure the old version did not have, one that runs into a turn's writes, or versions kept without end or outside the disk limit."""
    r = chat_runner()
    chat = r.new()
    files, versions = r.work / chat / "files", r.work / chat / "document"
    (files / "plots").mkdir()
    ask(r, chat, "Plot", {"document.md": "{{figure plots/a: A}}\n{{figure b}}\n", "plots/a.png": "old", "b.png": "same"})
    ask(r, chat, "Again", {"document.md": "{{figure plots/a: B}}\n{{figure new}}\n", "plots/a.png": "new", "new.png": "new"})
    r.plan([INIT, ["sleep", 30]])
    r.call("chat.send", chat=chat, text="slow")
    assert r.call("chat.document_restore", chat=chat, version=1)["error"]["code"] == "busy"
    r.call("chat.stop", chat=chat)
    r.wait(chat)

    assert r.call("chat.document_restore", chat=chat, version=1) == {"ok": True, "result": {"version": 3}}
    assert (files / "document.md").read_text() == "{{figure plots/a: A}}\n{{figure b}}\n"
    assert [(files / name).read_text() for name in ("plots/a.png", "b.png", "new.png")] == ["old", "same", "new"]
    assert (versions / "2" / "plots" / "a.png").read_text() == "new"
    event = {"version": 3, "added": ["b"], "updated": ["plots/a"], "text": True, "restored": 1}
    assert documents(r.wait(chat))[-1] == event
    shown = r.call("chat.document", chat=chat)["result"]
    assert shown["version"] == 3 and [entry["version"] for entry in shown["versions"]] == [3, 2, 1] and {key: shown["versions"][0][key] for key in event} == event
    assert r.call("chat.document_restore", chat=chat, version=9)["error"]["code"] == "no_such_version"

    for _ in range(20):
        assert r.call("chat.document_restore", chat=chat, version=3)["ok"]
    assert sorted(int(name) for name in os.listdir(versions)) == list(range(4, 24))
    (versions / "23" / "plots" / "a.png").write_bytes(b"x" * 100_000)
    assert runner.measure(r.runner.work_fd, 10_000)[0] > 100_000


@pytest.mark.parametrize("hostile", ["link", "fifo", "bytes", "marks", "versions"])
def test_a_hostile_document_still_ends_the_turn_and_reaches_nothing_outside(chat_runner, tmp_path, hostile):
    """Bug class: a turn without its `end` or a runner held up by what the assistant's code left in the folders, a file outside the chat read or overwritten through a link, or bytes of the text changed by the numbering."""
    r = chat_runner()
    chat = r.new()
    files = r.work / chat / "files"
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "a.png").write_text("SECRET")
    (outside / "doc.md").write_text("{{question}}")
    content = "{{question}}\n{{figure out/a}}\n{{figure ../../outside/a}}\n{{figure a}}\n"
    (files / "out").symlink_to(outside)
    (files / "a.png").symlink_to(outside / "a.png")
    os.mkfifo(files / "a.svg")
    if hostile == "link":
        (files / "document.md").symlink_to(outside / "doc.md")
    elif hostile == "fifo":
        os.mkfifo(files / "document.md")
    elif hostile == "versions":
        (r.work / chat / "document").symlink_to(outside)
    elif hostile == "marks":
        content += "".join(f"{{{{question: nothing {i}}}}}\n{{{{figure f{i}}}}}\n" for i in range(10_000))
    # A file the turn itself writes, so that the folder's snapshot changes.
    writes = {} if hostile in ("link", "fifo") else {"document.md": content}
    if hostile == "bytes":
        r.plan([INIT, ["sleep", 0.5], result()])
        assert r.call("chat.send", chat=chat, text="hi")["ok"]
        (files / "document.md").write_bytes(b"\xff\xfe\x00\n" + content.encode())
        events = r.wait(chat)
        assert (files / "document.md").read_bytes().startswith(b"\xff\xfe\x00\n{{question 0}}\n")
    else:
        started = time.monotonic()
        events = ask(r, chat, "hi", {**writes, "z.txt": "1"})
        assert time.monotonic() - started < 10
    assert events[-1]["type"] == "end" and events[-1]["is_error"] is False
    assert len(documents(events)) == (1 if hostile in ("bytes", "marks") else 0)
    shown = r.call("chat.document", chat=chat)
    assert shown["ok"] and (shown["result"]["text"] is None) == (hostile in ("link", "fifo"))
    assert sorted(os.listdir(outside)) == ["a.png", "doc.md"] and (outside / "doc.md").read_text() == "{{question}}"
    for version in shown["result"]["versions"]:
        assert sorted(os.listdir(r.work / chat / "document" / str(version["version"]))) == ["document.md", "version.json"]
        assert r.call("chat.document_restore", chat=chat, version=version["version"])["ok"]
    assert (outside / "a.png").read_text() == "SECRET"
