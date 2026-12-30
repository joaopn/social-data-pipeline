"""The chat's runner: a small threaded server on a unix socket inside the sandbox, which keeps the chats in the work folder and runs their turns through a back end.

- Where: `SDP_CHAT_SOCKET` (default `/run/sdp-chat/runner.sock`), mode 0600; a leftover socket in its place is removed, anything else there refuses the start.
- How much: at most 8 connections at a time (the rest closed at once); one request and one reply per connection, each a `control.framing` frame; a request of at most 64 KiB within 10 seconds; a reply of at most 1 MiB (else `too_large`). A reply is `{"ok": true, "result": ...}` or `{"ok": false, "error": {"code", "message"}}` with a constant message. An unexpected exception is logged by the name of its kind only and answered `internal`.
- The chats: one folder per chat in the work folder (`SDP_CHAT_WORK`, default `/work`): `<id>/` with `home/` (the back end's home), `files/` (the assistant's working folder), `events.jsonl` and `meta.json` (`created`, `title`, `title_by`: who set the title, `question` (its first question, also when the field is missing or of another value), `model` (a generated title) or `user` (`chat.rename`), `session`, `turns`, `resume`, `model`: the chat's model, null for the back end's default). A chat may also hold `prompt.json`, its starting prompt, and `document/`, the kept versions of its document (both below). A chat id is `c_` and 12 hex digits, checked before it is used for anything. At most 200 chats; at most 2 turns at a time in the sandbox, one per chat. Every file of a chat is opened relative to the folder above it without following a link.
- The requests (`op`; every listed field is required, a field in brackets may be left out, nothing else is taken): `hello` -> `{"version", "backend", "databases", "queue", "models", "model_default"}` (`queue`: whether the query queue is attached; `models`: the models a chat may be given, the back end's allow-list; `model_default`: the model a chat without one runs on, null when it is the back end's own default); `chat.list` -> `{"chats": [{"id", "title", "created", "running", "model"}]}`, newest first; `chat.new {[model]}` -> `{"chat"}` (refused `prompt_unreadable` when the deployment's starting prompt is there but cannot be read or is not one: no chat is made); `chat.send {chat, text, [model]}` -> `{"offset"}` (the index of its `user` event; refused `busy`, `too_many`, `over_cap`, `chat_full`); a `model` is one of `models`, or null for the back end's default (anything else is refused `model_not_allowed`): the chat keeps it, and this turn and the next ones run on it until a send gives another; `chat.events {chat, offset, limit}` -> `{"events", "next", "running"}`; `chat.stop {chat}` -> `{"stopping"}`; `chat.delete {chat}` -> `{}` (refused `busy` while a turn runs); `chat.rename {chat, title}` -> `{"title"}` (the title stored, `title_by` `user`: its runs of whitespace, line breaks included, made one space and its ends trimmed; 1 to 80 characters that UTF-8 can hold, else refused `bad_title`; taken while a turn runs; a later question never changes a title that is set); `chat.files {chat}` -> `{"files": [{"name", "size", "mtime"}], "left_out", "unlisted", "more"}` (a name is a path relative to `files/`, its parts joined by `/`: every regular file directly in `files/`, and those of its subfolders up to three folders down whose names end in one of `LISTED_ENDINGS`, folders whose names start with `.` not looked into; `left_out`: the names that are not of the rule; `unlisted`: the files of subfolders left out by their ending); `chat.file {chat, name, offset, limit}` -> `{"data" (base64), "size", "next", "end"}` (`name` a path of the same rule, of any ending); `chat.transcript {chat, offset, limit}` -> `{"found": false}` when the back end keeps no transcript (OpenAI-compatible) or the chat has none yet, else `{"found": true, "data" (base64), "size", "next", "end"}`: a piece of Claude Code's own session file of this chat (`transcript`), read-only; `chat.document {chat}` -> `{"text", "cut", "questions": [{"n", "text"}], "version", "versions": [{"version", "t", "added", "updated", "text", "restored"}]}` (`text`: the chat's document, null when it has none, at most 64 KiB, cut at a line's end with `cut` true; `questions`: the `user` events its numbered marks name, each once, at most 100; `versions`: the kept ones, newest first; `version`: the newest one's number, null without any; when the reply would be too large, long questions are cut to an ending `…` and the older versions' lists of names are empty); `chat.document_restore {chat, version}` -> `{"version"}`, the number of the new version (refused `busy` while a turn runs or another restore does, `no_such_version` when it is not kept).
- The events (one JSON object per line, each at most 64 KiB, the log at most 16 MiB and 1 line per 32 bytes of that, then one `error` event says the chat is full and the turn's `end` follows): `user {text}`, `text {text}`, `tool {name, input}`, `tool_result {text, is_error}`, `file {name, size}`, `end {is_error, cost_usd, duration_ms, turns}`, `error {message}`, `title {text, cost_usd}` (a generated title was stored; `cost_usd` a finite number of at least 0 or null; it belongs to no turn and may come between a turn's events), `document {version, added, updated, text, restored}` (a version of the chat's document was saved, below); each has `n` (its index) and `t` (seconds since the epoch). Every turn ends with exactly one `end`.
- Generated titles (`auto_title`, the sandbox's `SDP_CHAT_AUTO_TITLE`): the first question of a chat that has no title makes its start the title (`title_by` `question`) and starts a title job on a thread of its own: at most 2 run at a time (one that cannot start is skipped), and they are not turns. A job asks the back end's `title(text, seconds)` with the question's first 2,000 characters and a limit of 30 seconds; a failure, or an answer after the limit, is logged by its kind only and the title stays. The answer is model output: its first line that is not empty once cleaned (control characters made spaces, format characters such as direction marks dropped, runs of whitespace made one space, quotes, backticks, `*` and `#` taken off its ends), cut to 80 characters and written only when UTF-8 can hold it. It is stored only while `title_by` is still `question`, the chat is still listed and the runner is not stopping (all checked under the runner's lock, then the chat's): `title_by` becomes `model`, `meta.json` is written and a `title` event appended. `close` does not wait for a job.
- The starting prompt (`chat.prompt`: `{"instructions", "queue"}`, the two editable parts of the role text, each 0 to 10,000 bytes of UTF-8 with no control character but tab and `\n`): the deployment's saved one is `prompt.json` in the folder `SDP_CHAT_PROMPT_DIR` (default `/run/sdp-chat-prompt`, `.sdp/chat/prompt` mounted read-only). `chat.new` reads it (at most 64 KiB, the last part not followed if a link, the exact shape checked) and stores it in the new chat's folder as `prompt.json` before the chat is listed; when there is no such folder or file the chat gets no `prompt.json` and runs on the built-in prompt. So a change of the saved prompt applies to chats made afterwards, and each chat keeps the prompt it was made with. Every turn reads the chat's `prompt.json` the same way (relative to the chat's folder) and passes the pair to the back end (`turn(..., prompt=)`: Claude Code's role text, the OpenAI-compatible agent's `--prompt-file`); one that cannot be read or is not a starting prompt ends the turn before the back end starts, with the `error` event "the chat's starting prompt cannot be read" and its `end`. The sandbox may write a chat's `prompt.json` like any file of its folders: what it puts there is what that chat's next turns run with.
- The document: a chat's `files/document.md`, UTF-8 Markdown the assistant writes. A line that is, once trimmed, `{{question}}`, `{{question: <opening words>}}`, `{{question <n>}}`, or `{{figure <name>: <title>}}` (with ` <job id>` after the name when its data came from the query queue; the title may be missing) is a mark; a figure's files are `<name>` with each of FIGURE_ENDINGS. After a turn (`_document_turn`) the first form becomes the third with the index of the turn's `user` event, and the second with that of the newest earlier `user` event (else the turn's own) whose text starts with these words (whitespace runs made one space, compared without case; without a match it stays). When the turn changed `document.md` or a file of one of its figures, a version is saved and one `document` event takes the place of the `file` events of these files: `added` names the figures the version before did not hold, `updated` the others of which a file changed (at most 50 names each), `text` whether `document.md` itself changed, `restored` null. A version is `<id>/document/<k>/`: `document.md`, the figures' files under their relative paths (none larger than 64 MiB, 512 MiB in all) and `version.json` (the event's fields and `t`), made under a temporary name and renamed; the last 20 are kept, and they count towards the work folder's cap. `chat.document_restore` puts a version's `document.md` and figure files back (a figure file that version did not have is left alone) and saves the result as a new version, with `restored` in its event; no turn starts meanwhile. A document larger than 1 MiB, or one that is not a regular file, is left as any other file. At most 100 marks are numbered in a turn and at most 100 figures looked at; whatever fails here is logged by its kind and never keeps a turn from its `end`.

Standard library, `control.framing`/`errors` and `chat.prompt` only. The runner is not a security boundary: it keeps itself useful and bounded against what the sandbox may do to its folders.
"""

import array
import base64
import contextlib
import itertools
import errno
import json
import os
import re
import selectors
import socket
import stat
import sys
import threading
import time
import unicodedata
import uuid
from dataclasses import dataclass

from social_data_pipeline.control import framing
from social_data_pipeline.control.errors import ControlError

from . import prompt as chat_prompt

PROTOCOL = 1
SOCKET_DEFAULT = "/run/sdp-chat/runner.sock"
WORK_DEFAULT = "/work"
TMP_DEFAULT = "/tmp"
# The deployment's saved starting prompt: the folder `sdp chat start` mounts read-only (`.sdp/chat/prompt`), which may hold `prompt.json`.
PROMPT_DEFAULT = "/run/sdp-chat-prompt"
SOCKET_MODE = 0o600
FOLDER_MODE = 0o700
CHAT_ID = re.compile(r"c_[0-9a-f]{12}")
FILE_NAME = re.compile(r"[A-Za-z0-9._ -]{1,128}")
# A file of a chat is named by its path under `files/`: at most this many folders, then the file, each part of `FILE_NAME` and none `.` or `..`.
FOLDERS_MAX = 3
# The endings (lower-cased) of the files of subfolders that are listed; a file directly in `files/` is listed whatever its ending.
LISTED_ENDINGS = (".py", ".png", ".jpg", ".jpeg", ".svg", ".json", ".csv", ".txt", ".md")
EVENTS_NAME = "events.jsonl"
META_NAME = "meta.json"
META_MAX_BYTES = 64 * 1024
# Room kept at the end of a chat's log for the event that says it is full and the turn's `end`.
LOG_RESERVE = 1024
# The most lines a chat's log may hold is its byte limit divided by this (an event is longer), so its index stays small.
LINE_BYTES_MIN = 32
# The most names read from a folder at a time while it is removed; how often a folder whose listing was complete may be listed again because entries came meanwhile; how many entries one removal takes at most. Beyond either it stops ("kept changing").
REMOVE_BATCH = 10000
REMOVE_PASSES = 3
REMOVE_ENTRIES_MAX = 1_000_000
# The renamed-away folders the sweep removes: a deleted chat's under the work root, an old scratch folder under the tmp root. They never match `CHAT_ID`, so nothing else lists them.
CHAT_OLD = re.compile(r"c_[0-9a-f]{12}\.old-[0-9a-f]{8}")
SCRATCH_OLD = re.compile(r"sdp-chat-c_[0-9a-f]{12}\.old-[0-9a-f]{8}")
SCRATCH = re.compile(r"sdp-chat-(c_[0-9a-f]{12})")
# A chat's document in `files/`, the folder of its versions beside `files/`, and a version's own facts; a version's folder is named by its number.
DOCUMENT_NAME = "document.md"
VERSIONS_NAME = "document"
VERSION_META = "version.json"
VERSION_META_MAX = 128 * 1024
VERSION_NAME = re.compile(r"[1-9][0-9]{0,8}")
VERSION_NEW = re.compile(r"\.new-[0-9a-f]{8}")
VERSION_MAX = 10**9 - 1
VERSIONS_KEPT = 20
# The most entries of one version's folder removed at a time, so that a folder filled by the sandbox does not hold a turn's end.
VERSION_ENTRIES_MAX = 10000
# The document's marks (a line of its own, trimmed), and what a figure's files end in.
QUESTION_NEW = "{{question}}"
QUESTION_QUOTED = re.compile(r"\{\{question:(.*)\}\}")
QUESTION_NUMBERED = re.compile(r"\{\{question ([0-9]{1,9})\}\}")
FIGURE = re.compile(r"\{\{figure ([^\s:]+)(?: (?:sr|mg|pg)_[0-9a-f]{8})?(?::.*)?\}\}")
FIGURE_ENDINGS = (".vl.json", ".png", ".jpg", ".jpeg", ".svg", ".csv", ".tsv", ".parquet", ".py", ".query.json")
MARKS_MAX = 100
FIGURES_MAX = 100
# The most names in each list of a `document` event, and the most bytes of the document's text in a reply.
NAMES_MAX = 50
DOCUMENT_TEXT_MAX = 64 * 1024
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
# The most entries of the back end's folder of projects looked at for a chat's transcript when it is not in the folder its working folder names.
TRANSCRIPT_SCAN = 64
# Who set a chat's title (`meta.json` `title_by`): its first question, a generated title, the operator.
TITLE_BY = ("question", "model", "user")
# The characters taken off the ends of a generated title: spaces, quotes, backticks and markup.
TITLE_EDGES = " \"'`*#\u201c\u201d\u2018\u2019\u201e\u00ab\u00bb\u2039\u203a\u300c\u300d"
# The most characters of a back end's answer looked at for a title; the highest cost of a title taken as a number.
TITLE_ANSWER_MAX = 64 * 1024
TITLE_COST_MAX = 1000.0

OPS = {
    "hello": frozenset(),
    "chat.list": frozenset(),
    "chat.new": frozenset(),
    "chat.send": frozenset({"chat", "text"}),
    "chat.events": frozenset({"chat", "offset", "limit"}),
    "chat.stop": frozenset({"chat"}),
    "chat.delete": frozenset({"chat"}),
    "chat.files": frozenset({"chat"}),
    "chat.file": frozenset({"chat", "name", "offset", "limit"}),
    "chat.transcript": frozenset({"chat", "offset", "limit"}),
    "chat.rename": frozenset({"chat", "title"}),
    "chat.document": frozenset({"chat"}),
    "chat.document_restore": frozenset({"chat", "version"}),
}
# The fields a request may leave out.
OPTIONAL = {"chat.new": frozenset({"model"}), "chat.send": frozenset({"model"})}

MESSAGES = {
    "bad_request": "the request is not one the runner takes",
    "request_too_large": "the request is larger than a request may be",
    "not_found": "there is no chat with this id",
    "no_such_file": "there is no such file in the chat's folder",
    "no_such_version": "this version of the chat's document is not kept",
    "busy": "a turn of this chat is running",
    "too_many": "two turns are running in the sandbox already: try again when one has ended",
    "over_cap": "the work folder is over its soft cap: delete chats to make room",
    "chat_full": "the chat's log is full: start a new chat",
    "too_many_chats": "there are 200 chats already: delete one first",
    "too_large": "the answer is too large to send",
    "not_usable": "the chat's folder cannot be used",
    "model_not_allowed": "the model is not one this back end allows",
    "bad_title": "a title must be 1 to 80 characters on one line",
    "prompt_unreadable": "the deployment's starting prompt cannot be read: set it again or reset it (python sdp.py chat prompt)",
    "unavailable": "the runner is stopping",
    "internal": "the runner could not answer this request",
}

STOPPED = "the turn was stopped"
LIMIT = "the turn took longer than the limit"
CHAT_FULL = "the chat is full"
NOT_STARTED = "the back end could not be started"
PROMPT_UNREADABLE = "the chat's starting prompt cannot be read"
UNREADABLE = "this event could not be read"
_SILENT_FRAME_ERRORS = (framing.FrameTimeout, framing.FrameHeaderIncomplete, framing.FrameIncomplete, framing.FrameReadFailed)


def ended_with(code):
    return f"the back end ended with code {int(code)}"


@dataclass(frozen=True)
class Limits:
    """The runner's limits. The defaults are the ones it runs with; a test passes smaller ones."""

    connections_max: int = 8
    request_bytes: int = 64 * 1024
    request_seconds: float = 10.0
    send_seconds: float = 30.0
    reply_bytes: int = 1024 * 1024
    text_max: int = 32000
    title_max: int = 80
    chats_max: int = 200
    turns_max: int = 2
    events_limit_max: int = 200
    events_bytes: int = 512 * 1024
    event_bytes: int = 64 * 1024
    log_bytes: int = 16 * 1024 * 1024
    files_max: int = 500
    listing_max: int = 10000
    piece_bytes: int = 512 * 1024
    turn_seconds: float = 1800.0
    walk_limit: int = 1_000_000
    titles_max: int = 2
    title_seconds: float = 30.0
    title_text_max: int = 2000
    document_bytes: int = 1024 * 1024
    figure_bytes: int = 64 * 1024 * 1024
    version_bytes: int = 512 * 1024 * 1024


class BackendUnavailable(Exception):
    """Raised by a back end's `turn` or `title` before it starts anything, when what it needs to run is not there (Claude Code not installed). `message` is one line, the turn's `error` event."""

    def __init__(self, message):
        super().__init__(message)
        self.message = message


class _Refusal(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def _ok(result):
    return {"ok": True, "result": result}


def _error(code):
    return {"ok": False, "error": {"code": code, "message": MESSAGES[code]}}


def _log(line):
    sys.stderr.write(f"runner: {line}\n")
    sys.stderr.flush()


# ── files ─────────────────────────────────────────────────────────────────


def _open_folder(parent_fd, name, *, create=False):
    if create:
        os.mkdir(name, FOLDER_MODE, dir_fd=parent_fd)
    return os.open(name, _DIRECTORY, dir_fd=parent_fd)


def _open_regular(parent_fd, name, flags, mode=0o600):
    fd = os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, mode, dir_fd=parent_fd)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise OSError(errno.EINVAL, "not a regular file")
    return fd


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def _read_at_most(fd, limit, offset=0):
    parts, size = [], 0
    while size < limit:
        chunk = os.pread(fd, min(limit - size, 1 << 20), offset + size)
        if not chunk:
            break
        parts.append(chunk)
        size += len(chunk)
    return b"".join(parts)


def _pieces(fd, size):
    """The first `size` bytes of the file `fd`, in pieces."""
    offset = 0
    while offset < size:
        piece = os.pread(fd, min(size - offset, 1 << 20), offset)
        if not piece:
            return
        yield piece
        offset += len(piece)


def _replace(parent_fd, name, data):
    """Put `data` (bytes, or an iterable of them) in the file `name`, written under a temporary name (removed when that fails) and renamed."""
    temporary = f".{name}.{os.urandom(4).hex()}.tmp"
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600, dir_fd=parent_fd)
    try:
        try:
            for piece in (data,) if isinstance(data, bytes) else data:
                _write_all(fd, piece)
        finally:
            os.close(fd)
        os.replace(temporary, name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary, dir_fd=parent_fd)
        raise


@contextlib.contextmanager
def _folder_of(root_fd, path, *, create=False):
    """(a descriptor of the folder that holds the file `path`, one of `is_file_path`, under the folder `root_fd`; the file's own name): opened folder by folder, no link followed; with `create` a missing folder is made."""
    *folders, last = path.split("/")
    fd = os.dup(root_fd)
    try:
        for folder in folders:
            try:
                child = _open_folder(fd, folder)
            except FileNotFoundError:
                if not create:
                    raise
                child = _open_folder(fd, folder, create=True)
            os.close(fd)
            fd = child
        yield fd, last
    finally:
        os.close(fd)


def scan(fd, limit):
    """(at most `limit` names of the folder `fd`, whether it holds more), read through `os.scandir` with the limit applied while iterating: a huge folder is never listed whole."""
    with os.scandir(fd) as entries:
        names = [entry.name for entry in itertools.islice(entries, limit)]
        more = len(names) == limit and next(entries, None) is not None
    return names, more


def measure(folder_fd, limit):
    """(the sum of the sizes of the regular files under the folder `folder_fd`, True), or (the sum so far, False) when it holds more than `limit` entries or the tree moved under the walk. The approach of `chat_host.measure`: iterative, one descriptor at a time, each folder opened without following a link and checked to be the one looked at, the way back up `..` checked against the folder it came from."""
    fd = os.dup(folder_fd)
    total = seen = 0
    try:
        info = os.fstat(fd)
        first, more = scan(fd, limit)
        if more:
            return total, False
        seen = len(first)
        stack = [((info.st_dev, info.st_ino), first)]
        while stack:
            pending = stack[-1][1]
            if pending:
                name = pending.pop()
                try:
                    entry = os.stat(name, dir_fd=fd, follow_symlinks=False)
                except OSError:
                    continue
                if stat.S_ISREG(entry.st_mode):
                    total += entry.st_size
                if not stat.S_ISDIR(entry.st_mode):
                    continue
                try:
                    child = os.open(name, _DIRECTORY, dir_fd=fd)
                except OSError:
                    continue
                opened = os.fstat(child)
                if (opened.st_dev, opened.st_ino) != (entry.st_dev, entry.st_ino):
                    os.close(child)
                    continue
                try:
                    listing, more = scan(child, limit - seen)
                except OSError:
                    os.close(child)
                    continue
                if more:
                    os.close(child)
                    return total, False
                seen += len(listing)
                os.close(fd)
                fd = child
                stack.append(((entry.st_dev, entry.st_ino), listing))
                continue
            stack.pop()
            if not stack:
                break
            up = os.open("..", _DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = up
            if (os.fstat(fd).st_dev, os.fstat(fd).st_ino) != stack[-1][0]:
                return total, False
    finally:
        os.close(fd)
    return total, True


class KeptChanging(OSError):
    """A removal stopped at its bound: entries kept coming while it ran."""


def remove_tree(parent_fd, name, *, passes=REMOVE_PASSES, entries_max=REMOVE_ENTRIES_MAX):
    """Remove `name` of the folder `parent_fd` and everything under it without recursion and without following a link: a link or any other non-folder is unlinked and never opened; each folder is made 0700, opened without following a link and checked to be the one looked at; the way back up is `..`, checked against the folder it came from. An entry that vanishes while it is looked at is skipped (a name made again shows up in the next listing). Bounded: a folder is listed in batches; one whose listing was complete and that holds entries again, or whose removal finds it not empty, is listed again at most `passes` times, and at most `entries_max` entries are removed in all; beyond that it raises KeptChanging. FileNotFoundError means only that `name` itself was not there; any other failure, or the tree moving, raises another OSError."""
    top = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    if not stat.S_ISDIR(top.st_mode):
        os.unlink(name, dir_fd=parent_fd)
        return
    budget = [entries_max]
    for _ in range(passes + 1):
        try:
            os.chmod(name, FOLDER_MODE, dir_fd=parent_fd, follow_symlinks=False)
            fd = os.open(name, _DIRECTORY, dir_fd=parent_fd)
        except FileNotFoundError:
            return
        try:
            _empty(fd, (top.st_dev, top.st_ino), passes, budget)
        except FileNotFoundError:
            raise OSError(errno.ESTALE, "the tree moved") from None
        try:
            os.rmdir(name, dir_fd=parent_fd)
            return
        except FileNotFoundError:
            return
        except OSError as error:
            if error.errno != errno.ENOTEMPTY:
                raise
    raise KeptChanging(errno.EBUSY, "entries kept coming")


def _empty(fd, identity, passes, budget):
    """Empty the folder `fd` (whose device and inode are `identity`) for `remove_tree`, and close `fd`."""
    try:
        if (os.fstat(fd).st_dev, os.fstat(fd).st_ino) != identity:
            raise OSError(errno.ESTALE, "the folder changed")

        def frame(identity, folder_name, relists=0):
            names, more = scan(fd, REMOVE_BATCH)
            # [identity, name, names still to look at, whether the last listing was cut at the batch, times listed again after a complete listing]
            return [identity, folder_name, names, more, relists]

        stack = [frame(identity, None)]
        while stack:
            current = stack[-1]
            if not current[2]:
                names, more = scan(fd, REMOVE_BATCH)
                if names and not current[3]:
                    current[4] += 1
                    if current[4] > passes:
                        raise KeptChanging(errno.EBUSY, "entries kept coming")
                current[2], current[3] = names, more
            if current[2]:
                entry = current[2].pop()
                budget[0] -= 1
                if budget[0] < 0:
                    raise KeptChanging(errno.EBUSY, "too many entries")
                try:
                    info = os.stat(entry, dir_fd=fd, follow_symlinks=False)
                    if not stat.S_ISDIR(info.st_mode):
                        os.unlink(entry, dir_fd=fd)
                        continue
                    os.chmod(entry, FOLDER_MODE, dir_fd=fd, follow_symlinks=False)
                    child = os.open(entry, _DIRECTORY, dir_fd=fd)
                except FileNotFoundError:
                    # It went meanwhile, which is what was wanted; it does not end the removal.
                    continue
                if (os.fstat(child).st_dev, os.fstat(child).st_ino) != (info.st_dev, info.st_ino):
                    os.close(child)
                    raise OSError(errno.ESTALE, "the folder changed")
                os.close(fd)
                fd = child
                stack.append(frame((info.st_dev, info.st_ino), entry))
                continue
            done = stack.pop()
            if not stack:
                break
            up = os.open("..", _DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = up
            if (os.fstat(fd).st_dev, os.fstat(fd).st_ino) != stack[-1][0]:
                raise OSError(errno.ESTALE, "the tree moved")
            try:
                os.rmdir(done[1], dir_fd=fd)
            except FileNotFoundError:
                pass
            except OSError as error:
                if error.errno != errno.ENOTEMPTY:
                    raise
                # Entries came meanwhile: the folder is listed again, as one of its passes.
                if done[4] + 1 > passes:
                    raise KeptChanging(errno.EBUSY, "entries kept coming") from None
                try:
                    child = os.open(done[1], _DIRECTORY, dir_fd=fd)
                except FileNotFoundError:
                    continue
                if (os.fstat(child).st_dev, os.fstat(child).st_ino) != done[0]:
                    os.close(child)
                    raise OSError(errno.ESTALE, "the folder changed") from None
                os.close(fd)
                fd = child
                stack.append(frame(done[0], done[1], done[4] + 1))
    finally:
        os.close(fd)


def is_file_path(name):
    """Whether `name` is a path of a chat's file: 1 to FOLDERS_MAX + 1 parts joined by `/`, each of `FILE_NAME` and none `.` or `..` (so no leading, trailing or double `/`)."""
    if not isinstance(name, str):
        return False
    parts = name.split("/")
    return len(parts) <= FOLDERS_MAX + 1 and all(FILE_NAME.fullmatch(part) and part not in (".", "..") for part in parts)


def listing(files_fd, limits):
    """The regular files under the folder `files_fd` whose paths are of the rule (`is_file_path`): ({path: stat}, how many names were left out by the rule, how many files of subfolders were left out by their ending, whether more entries were there than looked at). Every regular file directly in the folder is listed; a subfolder's only when its name ends in one of LISTED_ENDINGS. Subfolders are walked up to FOLDERS_MAX folders down, never one whose name starts with `.`; each is opened without following a link and checked to be the one looked at, and one descriptor is held per folder level. Links and anything else that is not a regular file are never listed. At most `limits.listing_max` entries are looked at across the whole tree."""
    found, counts, budget = {}, [0, 0], [limits.listing_max]

    def walk(fd, prefix, depth):
        names, more = scan(fd, budget[0])
        budget[0] -= len(names)
        folders = []
        for name in names:
            if not FILE_NAME.fullmatch(name) or name in (".", ".."):
                counts[0] += 1
                continue
            try:
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            except OSError:
                continue
            if stat.S_ISREG(info.st_mode):
                if depth == 0 or name.lower().endswith(LISTED_ENDINGS):
                    found[prefix + name] = info
                else:
                    counts[1] += 1
            elif stat.S_ISDIR(info.st_mode) and depth < FOLDERS_MAX and not name.startswith("."):
                folders.append((name, info))
        for name, info in sorted(folders):
            try:
                child = _open_folder(fd, name)
            except OSError:
                continue
            try:
                opened = os.fstat(child)
                if (opened.st_dev, opened.st_ino) == (info.st_dev, info.st_ino):
                    more = walk(child, f"{prefix}{name}/", depth + 1) or more
            except OSError:
                continue
            finally:
                os.close(child)
        return more

    more = walk(files_fd, "", 0)
    return found, counts[0], counts[1], more


# ── the document ──────────────────────────────────────────────────────────


def _document_bytes(folder_fd, limits):
    """The bytes of `document.md` in the folder `folder_fd`; None when it is missing, not a regular file or larger than `limits.document_bytes`."""
    try:
        fd = _open_regular(folder_fd, DOCUMENT_NAME, os.O_RDONLY)
    except OSError:
        return None
    try:
        data = _read_at_most(fd, limits.document_bytes + 1)
    finally:
        os.close(fd)
    return data if len(data) <= limits.document_bytes else None


def _is_figure_name(name):
    return is_file_path(name) and " " not in name


def figures_of(data):
    """The names of the figures the document `data` (bytes) marks, each once in the document's order, at most FIGURES_MAX."""
    names = {}
    for line in data.decode("utf-8", "replace").split("\n"):
        found = FIGURE.fullmatch(line.strip())
        if found is not None and _is_figure_name(found[1]):
            names[found[1]] = None
            if len(names) == FIGURES_MAX:
                break
    return list(names)


def figure_paths(name):
    return [path for path in (name + ending for ending in FIGURE_ENDINGS) if is_file_path(path)]


def _figure_files(root_fd, figures, limits):
    """(figure, path, descriptor, size) of each file of `figures` that is there under the folder `root_fd`, no link followed; one larger than `limits.figure_bytes`, or that would take the sum over `limits.version_bytes`, is left out. The descriptor is closed once the next is asked for."""
    left = limits.version_bytes
    for figure in figures:
        for path in figure_paths(figure):
            try:
                with _folder_of(root_fd, path) as (folder_fd, last):
                    fd = _open_regular(folder_fd, last, os.O_RDONLY)
            except OSError:
                continue
            try:
                size = os.fstat(fd).st_size
                if size <= min(limits.figure_bytes, left):
                    left -= size
                    yield figure, path, fd, size
            finally:
                os.close(fd)


def _holds(folder_fd, name, source_fd, size):
    """Whether the file `name` of the folder `folder_fd` holds the same `size` bytes as `source_fd`."""
    try:
        fd = _open_regular(folder_fd, name, os.O_RDONLY)
    except OSError:
        return False
    try:
        return os.fstat(fd).st_size == size and all(ours == theirs for ours, theirs in itertools.zip_longest(_pieces(fd, size), _pieces(source_fd, size)))
    finally:
        os.close(fd)


def _version_numbers(versions_fd, limits):
    """The numbers of the versions' folders, newest first."""
    return sorted((int(name) for name in scan(versions_fd, limits.listing_max)[0] if VERSION_NAME.fullmatch(name)), reverse=True)


def _version_entry(version_fd, number):
    """A version's entry as `chat.document` lists it, from its `version.json`; None when that is not one of the version `number`."""
    try:
        fd = _open_regular(version_fd, VERSION_META, os.O_RDONLY)
    except OSError:
        return None
    try:
        doc = framing.decode(_read_at_most(fd, VERSION_META_MAX))
    except (OSError, ControlError):
        return None
    finally:
        os.close(fd)

    def whole(value):
        return isinstance(value, int) and not isinstance(value, bool) and 1 <= value <= VERSION_MAX

    def names(value):
        return isinstance(value, list) and len(value) <= NAMES_MAX and all(_is_figure_name(name) for name in value)

    t = doc.get("t")
    if set(doc) != {"version", "t", "added", "updated", "text", "restored"} or not whole(doc["version"]) or doc["version"] != number or isinstance(t, bool) or not isinstance(t, (int, float)) or not 0 <= t <= 1 << 40:
        return None
    if not names(doc["added"]) or not names(doc["updated"]) or not isinstance(doc["text"], bool) or not (doc["restored"] is None or whole(doc["restored"])):
        return None
    return doc


def _json_bytes(document):
    return len(json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def _opening(text):
    """`text` as the opening words of a question are compared."""
    return " ".join(text.split()).casefold()


# ── the chats ─────────────────────────────────────────────────────────────


class _Chat:
    def __init__(self, chat_id, meta):
        self.id = chat_id
        self.created = meta.get("created", 0)
        self.title = meta.get("title", "")
        self.title_by = meta.get("title_by", "question")
        # A chat without a valid session id gets a new one, started afresh.
        self.session = meta.get("session") or str(uuid.uuid4())
        self.turns = meta.get("turns", 0)
        self.resume = meta.get("resume") is True and "session" in meta
        self.model = meta.get("model")
        self.handoff = meta.get("handoff") is True
        self.lock = threading.Lock()
        self.offsets = None
        self.size = 0
        self.full = False
        # The log's last line has no line end (a write that failed half-way, or someone else's): the next event starts on a new line.
        self.partial = False
        self.running = False
        # A version of its document is being put back (under the runner's lock, as `running`): no turn starts and it is not deleted.
        self.restoring = False
        self.process = None
        self.stop_asked = False
        self.thread = None
        # The running turn's token: events from a reader whose turn is over (its token no longer this one) are dropped.
        self.token = None

    def meta(self):
        return {"created": self.created, "title": self.title, "title_by": self.title_by, "session": self.session, "turns": self.turns, "resume": self.resume, "model": self.model}


def _encodable(document):
    """Whether the document can be sent as a frame: finite numbers only and text that is UTF-8 (a lone surrogate escape decodes, and cannot be written)."""
    try:
        json.dumps(document, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, TypeError, UnicodeEncodeError, RecursionError):
        return False
    return True


def clean_title(answer, title_max):
    """The title made of a back end's answer (model output, hostile): its first line that is not empty once cleaned (control characters made spaces, format characters dropped, runs of whitespace made one space, the characters of TITLE_EDGES taken off its ends), cut to `title_max` characters; None when there is none or UTF-8 cannot hold it."""
    if not isinstance(answer, str):
        return None
    for line in answer[:TITLE_ANSWER_MAX].splitlines():
        kept = []
        for character in line:
            kind = unicodedata.category(character)
            if kind == "Cc":
                kept.append(" ")
            elif kind != "Cf":
                kept.append(character)
        line = " ".join("".join(kept).split()).strip(TITLE_EDGES)
        if line:
            title = line[:title_max].strip(TITLE_EDGES)
            return title if title and _encodable(title) else None
    return None


def clean_cost(value):
    """A title's cost as the event carries it: a number from 0 to TITLE_COST_MAX, else None (not a number, a flag, not finite, negative or absurd)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if 0 <= value <= TITLE_COST_MAX else None


def _checked_meta(data, title_max, models=(), agents=None):
    """The fields of a `meta.json` that have the right types; others are dropped (a title that cannot be sent too, a model that is not one of `models`); `title_by` is `question` unless it is one of TITLE_BY."""
    try:
        doc = framing.decode(data)
    except ControlError:
        return {}
    meta = {}
    if isinstance(doc.get("created"), (int, float)) and not isinstance(doc.get("created"), bool):
        meta["created"] = doc["created"]
    if isinstance(doc.get("title"), str) and _encodable(doc["title"]):
        meta["title"] = doc["title"][:title_max]
    meta["title_by"] = doc["title_by"] if isinstance(doc.get("title_by"), str) and doc["title_by"] in TITLE_BY else "question"
    if isinstance(doc.get("session"), str):
        with contextlib.suppress(ValueError):
            meta["session"] = str(uuid.UUID(doc["session"]))
    if isinstance(doc.get("turns"), int) and not isinstance(doc.get("turns"), bool):
        meta["turns"] = doc["turns"]
    if doc.get("resume") is True:
        meta["resume"] = True
    if agents:
        if doc.get("agents") is True:
            meta["model"] = agents.saved_model(doc.get("model"), True)
            meta["handoff"] = doc.get("handoff") is True
        else:
            meta["legacy"] = doc.get("model")
    elif isinstance(doc.get("model"), str) and doc["model"] in models:
        meta["model"] = doc["model"]
    return meta


class Runner:
    """The chats and their turns. `backend` is the back end object (`claude.ClaudeCode` or `openai.OpenAICompatible`; its `models` are the models a chat may be given, its `model_default` the model of a chat without one, None for its own default; its `title(text, seconds)` makes a title), `backend_name` its name, `databases` the names of the attached databases, `cap_bytes` the work folder's soft cap, `queue` whether the query queue is attached (for `hello`), `auto_title` whether a chat's first question starts a title job (the entry point gives it from `SDP_CHAT_AUTO_TITLE`, on unless switched off), `prompt_folder` the folder of the deployment's saved starting prompt (the entry point gives `SDP_CHAT_PROMPT_DIR`, `PROMPT_DEFAULT` when it is not set; None: there is none, every new chat gets the built-in prompt)."""

    def __init__(self, work, backend, backend_name, databases, cap_bytes, *, queue=False, tmp=TMP_DEFAULT, limits=None, auto_title=False, prompt_folder=None):
        self.limits = limits or Limits()
        self.prompt_folder = prompt_folder
        self.work = os.path.abspath(work)
        self.tmp = tmp
        self.backend = backend
        self.backend_name = backend_name
        self.agents = backend if backend_name == "agents" else None
        self.models, self.model_default = ((), None) if self.agents else (tuple(backend.models), backend.model_default)
        self.databases = list(databases)
        self.queue = bool(queue)
        self.auto_title = bool(auto_title)
        self.cap_bytes = cap_bytes
        self.work_fd = os.open(self.work, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        self._lock = threading.Lock()
        self._chats = {}
        self._running = 0
        # The title jobs that run (under `_lock`); they are not turns.
        self._titling = 0
        self._stopping = False
        self._sweeper = None
        # Whether the sweep thread runs, and whether one more pass was asked for while it ran (at most one is queued).
        self._sweeping = False
        self._sweep_again = False
        # One sweep at a time: two removals of the same folder each take the other's progress for "gone" and return early.
        self._sweep_lock = threading.Lock()
        self._load()
        self._sweep_later()

    def close(self):
        """Stop every running turn and wait for them (bounded), then close the work folder. A title job is not waited for: it writes only under the runner's lock while the runner is not stopping, so nothing of it lands once this began. A second call does nothing (its descriptor number may belong to something else by then)."""
        with self._lock:
            if self._stopping:
                return
            self._stopping = True
            chats = list(self._chats.values())
        for chat in chats:
            self._stop(chat)
        for chat in chats:
            if chat.thread is not None:
                chat.thread.join(60)
        if self._sweeper is not None:
            self._sweeper.join(60)
        with contextlib.suppress(OSError):
            os.close(self.work_fd)

    def _load(self):
        """The chats of the work folder: at most the chat limit, the newest by their folder's time; the folder is read through `scan`."""
        found = []
        with os.scandir(self.work_fd) as entries:
            for entry in itertools.islice(entries, self.limits.listing_max):
                if CHAT_ID.fullmatch(entry.name):
                    with contextlib.suppress(OSError):
                        info = entry.stat(follow_symlinks=False)
                        if stat.S_ISDIR(info.st_mode):
                            found.append((info.st_mtime_ns, entry.name))
        for _, name in sorted(found, reverse=True)[: self.limits.chats_max]:
            try:
                chat_fd = _open_folder(self.work_fd, name)
            except OSError:
                continue
            try:
                meta = {}
                with contextlib.suppress(OSError):
                    fd = _open_regular(chat_fd, META_NAME, os.O_RDONLY)
                    try:
                        meta = _checked_meta(_read_at_most(fd, META_MAX_BYTES), self.limits.title_max, self.models, self.agents)
                    finally:
                        os.close(fd)
                chat = _Chat(name, meta)
                if "legacy" in meta:
                    transcript = self._open_transcript(chat_fd, chat)
                    if transcript is not None:
                        os.close(transcript)
                        chat.resume = True
                    history = False
                    with contextlib.suppress(OSError), _folder_of(chat_fd, "home/openai-session.json") as (home, filename):
                        os.close(_open_regular(home, filename, os.O_RDONLY))
                        history = True
                    chat.model = self.agents.saved_model(meta["legacy"], False, resume=chat.resume, history=history)
            finally:
                os.close(chat_fd)
            self._chats[name] = chat

    @contextlib.contextmanager
    def _chat_fd(self, chat):
        try:
            fd = _open_folder(self.work_fd, chat.id)
        except OSError:
            raise _Refusal("not_usable") from None
        try:
            yield fd
        finally:
            os.close(fd)

    def _save_meta(self, chat, chat_fd):
        """Write the chat's `meta.json` from its fields, replaced whole. A chat that is listed is written under its lock (the caller holds it), with the field it changes set under the same lock, so that a rename and a turn's own writes never put back an older title."""
        meta = chat.meta()
        if self.agents:
            meta["agents"] = True
            meta["handoff"] = chat.handoff
        _replace(chat_fd, META_NAME, (json.dumps(meta, ensure_ascii=False) + "\n").encode("utf-8"))

    # ── the log ───────────────────────────────────────────────────────────

    def _index(self, chat, chat_fd):
        """Build the chat's index of line starts once (under its lock)."""
        if chat.offsets is not None:
            return
        offsets, position = array.array("Q"), 0
        chat.partial = False
        max_lines = self.limits.log_bytes // LINE_BYTES_MIN
        try:
            fd = _open_regular(chat_fd, EVENTS_NAME, os.O_RDONLY)
        except FileNotFoundError:
            fd = None
        if fd is not None:
            try:
                size = os.fstat(fd).st_size
                at_start = True
                while position < min(size, self.limits.log_bytes) and len(offsets) <= max_lines:
                    chunk = os.pread(fd, 1 << 20, position)
                    if not chunk:
                        break
                    i = 0
                    while i < len(chunk):
                        if at_start:
                            if len(offsets) > max_lines:
                                break
                            offsets.append(position + i)
                        j = chunk.find(b"\n", i)
                        at_start = j >= 0
                        if j < 0:
                            break
                        i = j + 1
                    position += len(chunk)
                position = size
                chat.partial = size > 0 and os.pread(fd, 1, size - 1) != b"\n"
            finally:
                os.close(fd)
        chat.offsets, chat.size = offsets, position
        chat.full = position > self.limits.log_bytes - LOG_RESERVE or len(offsets) > max_lines - 2

    def _encode(self, event):
        """The line of an event, at most `event_bytes` (its text cut to fit). It never raises: a code point UTF-8 cannot hold becomes `?`, and an event that is not JSON (a number that is not finite) becomes the unreadable event."""

        def dumps(document):
            return (json.dumps(document, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8", "replace")

        try:
            line = dumps(event)
        except (ValueError, TypeError, RecursionError):
            event = {"n": event["n"], "t": event["t"], "type": "error", "message": UNREADABLE}
            line = dumps(event)
        field = "text" if isinstance(event.get("text"), str) else "input" if "input" in event else None
        while len(line) > self.limits.event_bytes and field is not None and event[field]:
            event[field] = event[field][: len(event[field]) * 3 // 4]
            line = dumps(event)
        return line

    def _append(self, chat, kind, fields, *, last=False, token=None, ending=None):
        """Write one event to the chat's log; returns its index, or None when it was not written. When the log has no more room (bytes or lines), the event that says the chat is full is written instead, once, and the turn is stopped; a turn's `end` (`last`) is still written after it, in the room kept for it. After a failed write the index is built again from the file. With `token`, the event is dropped unless that turn is still the chat's running one; with `ending` (the turn's `end`), that turn's token is withdrawn under the same lock, so no event of its reader can land after its `end`."""
        stop, written = None, None
        with chat.lock:
            if token is not None and chat.token is not token:
                return None
            try:
                with self._chat_fd(chat) as chat_fd:
                    self._index(chat, chat_fd)
                    max_lines = self.limits.log_bytes // LINE_BYTES_MIN
                    lines = []
                    if not chat.full:
                        line = self._encode({"n": len(chat.offsets), "t": round(time.time(), 3), "type": kind, **fields})
                        if chat.size + len(line) <= self.limits.log_bytes - LOG_RESERVE and len(chat.offsets) + 1 <= max_lines - 2:
                            lines.append(line)
                            written = len(chat.offsets)
                            last = False
                        else:
                            lines.append(self._encode({"n": len(chat.offsets), "t": round(time.time(), 3), "type": "error", "message": CHAT_FULL}))
                            chat.full, stop = True, chat.process
                    if last:
                        n = len(chat.offsets) + len(lines)
                        line = self._encode({"n": n, "t": round(time.time(), 3), "type": kind, **fields})
                        if chat.size + sum(map(len, lines)) + len(line) <= self.limits.log_bytes and n + 1 <= max_lines:
                            lines.append(line)
                            written = n
                    if lines:
                        fd = _open_regular(chat_fd, EVENTS_NAME, os.O_WRONLY | os.O_APPEND | os.O_CREAT)
                        try:
                            for line in lines:
                                lead = b"\n" if chat.partial else b""
                                _write_all(fd, lead + line)
                                chat.offsets.append(chat.size + len(lead))
                                chat.size += len(lead) + len(line)
                                chat.partial = False
                        finally:
                            os.close(fd)
            except (OSError, _Refusal):
                _log("an event could not be written to a chat's log")
                chat.offsets, chat.size, chat.full = None, 0, False
                written = None
            finally:
                if ending is not None and chat.token is ending:
                    chat.token = None
        if stop is not None:
            stop.stop("full")
        return written

    def _read_events(self, chat, offset, limit):
        with chat.lock:
            with self._chat_fd(chat) as chat_fd:
                self._index(chat, chat_fd)
            total = len(chat.offsets)
            first = min(offset, total)
            ends = list(chat.offsets[first + 1: first + limit + 1]) + [chat.size]
            starts = list(chat.offsets[first: first + limit])
            running = chat.running
        events, used = [], 0
        if not starts:
            return {"events": [], "next": first, "running": running}
        with self._chat_fd(chat) as chat_fd:
            try:
                fd = _open_regular(chat_fd, EVENTS_NAME, os.O_RDONLY)
            except OSError:
                raise _Refusal("not_usable") from None
            try:
                for i, (start, end) in enumerate(zip(starts, ends)):
                    length = end - start
                    if events and used + min(length, self.limits.event_bytes) > self.limits.events_bytes:
                        break
                    used += min(length, self.limits.event_bytes)
                    event = None
                    if 0 < length <= self.limits.event_bytes:
                        raw = _read_at_most(fd, length, start).rstrip(b"\n")
                        try:
                            event = framing.decode(raw)
                        except ControlError:
                            event = None
                    events.append(event if isinstance(event, dict) and _encodable(event) else {"n": first + i, "t": None, "type": "error", "message": UNREADABLE})
            finally:
                os.close(fd)
        return {"events": events, "next": first + len(events), "running": running}

    # ── turns ─────────────────────────────────────────────────────────────

    def _snapshot(self, chat_fd):
        try:
            files_fd = _open_folder(chat_fd, "files")
        except OSError:
            return {}
        try:
            found = listing(files_fd, self.limits)[0]
        finally:
            os.close(files_fd)
        return {name: (info.st_size, info.st_mtime_ns, info.st_ino) for name, info in found.items()}

    def _questions(self, chat, chat_fd, numbers=None):
        """{index: text} of the `user` events of the chat's log among the indexes `numbers` (None: all of them)."""
        with chat.lock:
            self._index(chat, chat_fd)
            bounds = [*chat.offsets, chat.size]
        found = {}
        try:
            fd = _open_regular(chat_fd, EVENTS_NAME, os.O_RDONLY)
        except OSError:
            return found
        try:
            for n in range(len(bounds) - 1) if numbers is None else numbers:
                if n >= len(bounds) - 1 or bounds[n + 1] - bounds[n] > self.limits.event_bytes:
                    continue
                raw = _read_at_most(fd, bounds[n + 1] - bounds[n], bounds[n])
                # The runner writes an event's type among its first fields: the other lines are not parsed.
                if b'"user"' not in raw[:200]:
                    continue
                try:
                    event = framing.decode(raw)
                except ControlError:
                    continue
                if event.get("type") == "user" and isinstance(event.get("text"), str) and _encodable(event["text"]):
                    found[n] = event["text"]
        finally:
            os.close(fd)
        return found

    def _number_marks(self, chat, chat_fd, data, n):
        """The document `data` with its new and quoted question marks numbered (at most MARKS_MAX looked at), `n` the index of the turn's `user` event; every other byte as it was."""
        lines = data.decode("utf-8", "surrogateescape").split("\n")
        looked, questions = 0, None
        for i, line in enumerate(lines):
            mark = line.strip()
            number = n
            if mark != QUESTION_NEW:
                quoted = QUESTION_QUOTED.fullmatch(mark)
                if quoted is None:
                    continue
                if questions is None:
                    # The turn's own question last: an earlier one that starts with the same words is the one quoted.
                    questions = [(k, _opening(text)) for k, text in sorted(self._questions(chat, chat_fd).items(), key=lambda item: (item[0] < n, item[0]), reverse=True)]
                words = _opening(quoted[1])
                number = next((k for k, text in questions if words and text.startswith(words)), None)
            if number is not None:
                lines[i] = line.replace(mark, f"{{{{question {number}}}}}", 1)
            looked += 1
            if looked == MARKS_MAX:
                break
        return "\n".join(lines).encode("utf-8", "surrogateescape")

    def _document_turn(self, chat, chat_fd, n, before, after):
        """After a turn (`n` the index of its `user` event, `before` and `after` its snapshots of `files/`): number the document's marks, and when the turn changed `document.md` or a file of one of its figures, save a version and write the `document` event. Returns the paths that get no `file` event. Whatever fails is logged by its kind and leaves the files to their `file` events."""
        try:
            files_fd = _open_folder(chat_fd, "files")
            try:
                data = _document_bytes(files_fd, self.limits)
                if data is None:
                    return frozenset()
                numbered = self._number_marks(chat, chat_fd, data, n)
                if numbered != data:
                    _replace(files_fd, DOCUMENT_NAME, numbered)
                changed = {path for path in {*before, *after} if before.get(path) != after.get(path)}
                figures = figures_of(numbered)
                moved = [figure for figure in figures if not changed.isdisjoint(figure_paths(figure))]
                text = DOCUMENT_NAME in changed
                if not text and not moved:
                    return frozenset()
                fields = self._save_version(chat_fd, files_fd, numbered, moved, text)
            finally:
                os.close(files_fd)
            self._append(chat, "document", fields)
            return frozenset([DOCUMENT_NAME, *(path for figure in figures for path in figure_paths(figure))])
        except Exception as error:
            _log(f"a chat's document could not be kept after a turn ({type(error).__name__})")
            return frozenset()

    def _save_version(self, chat_fd, files_fd, data, moved, text, restored=None):
        """Save the document `data` and its figures' files under `files_fd` as the chat's next version, and remove the versions past the last VERSIONS_KEPT. `moved`: the figures of which a file changed; `text`: whether the document's text did. Returns the `document` event's fields."""
        try:
            versions_fd = _open_folder(chat_fd, VERSIONS_NAME)
        except FileNotFoundError:
            versions_fd = _open_folder(chat_fd, VERSIONS_NAME, create=True)
        try:
            kept = _version_numbers(versions_fd, self.limits)
            number = kept[0] + 1 if kept else 1
            if number > VERSION_MAX:
                raise OSError(errno.EOVERFLOW, "no number is left for a version")
            held = ()
            if kept:
                with contextlib.suppress(OSError):
                    last_fd = _open_folder(versions_fd, str(kept[0]))
                    try:
                        held = figures_of(_document_bytes(last_fd, self.limits) or b"")
                    finally:
                        os.close(last_fd)
            figures = figures_of(data)
            fields = {"version": number, "added": [figure for figure in figures if figure not in held][:NAMES_MAX], "updated": [figure for figure in moved if figure in held][:NAMES_MAX], "text": text, "restored": restored}
            temporary = f".new-{os.urandom(4).hex()}"
            try:
                version_fd = _open_folder(versions_fd, temporary, create=True)
                try:
                    _replace(version_fd, DOCUMENT_NAME, data)
                    _replace(version_fd, VERSION_META, json.dumps({**fields, "t": round(time.time(), 3)}).encode("utf-8"))
                    for _, path, fd, size in _figure_files(files_fd, figures, self.limits):
                        with _folder_of(version_fd, path, create=True) as (folder_fd, last):
                            _replace(folder_fd, last, _pieces(fd, size))
                finally:
                    os.close(version_fd)
                os.rename(temporary, str(number), src_dir_fd=versions_fd, dst_dir_fd=versions_fd)
                kept.insert(0, number)
            finally:
                # The versions past the last ones, and what a save that failed (this one or an earlier one) left.
                old = [str(k) for k in kept[VERSIONS_KEPT:]] + [name for name in scan(versions_fd, self.limits.listing_max)[0] if VERSION_NEW.fullmatch(name)]
                for name in old[:VERSIONS_KEPT]:
                    with contextlib.suppress(OSError):
                        remove_tree(versions_fd, name, entries_max=VERSION_ENTRIES_MAX)
        finally:
            os.close(versions_fd)
        return fields

    def _turn(self, chat, text, token, n, model=None):
        started = time.monotonic()
        process = translator = None
        try:
            with self._chat_fd(chat) as chat_fd:
                try:
                    prompt = self._chat_prompt(chat_fd)
                except ValueError:
                    self._append(chat, "error", {"message": PROMPT_UNREADABLE})
                    return
                before = self._snapshot(chat_fd)
                tmp = self._fresh_scratch(chat.id)
                backend = self.agents.select(model) if self.agents else self.backend
                process, translator = backend.turn(chat_fd, os.path.join(self.work, chat.id, "home"), os.path.join(tmp, "home"), os.path.join(self.work, chat.id, "files"), tmp, text, chat.session, chat.resume, model, prompt=prompt)
                with self._lock:
                    chat.process = process
                    if chat.stop_asked:
                        process.stop("stopped")
                timer = threading.Timer(self.limits.turn_seconds, process.stop, ("limit",))
                timer.daemon = True
                timer.start()

                def on_doc(doc):
                    # Called from the reader, which can outlive the turn: it uses only the turn's token, never the turn's descriptors.
                    if chat.token is not token:
                        return
                    for kind, fields in translator.events(doc):
                        self._append(chat, kind, fields, token=token)
                    if translator.init and not chat.resume:
                        chat.resume = True
                        with contextlib.suppress(OSError, _Refusal), self._chat_fd(chat) as meta_fd, chat.lock:
                            self._save_meta(chat, meta_fd)

                try:
                    process.run(on_doc)
                finally:
                    timer.cancel()
                if process.dropped:
                    _log(f"a turn dropped {process.dropped} lines of the back end's output that were not JSON objects")
                after = self._snapshot(chat_fd)
                held = self._document_turn(chat, chat_fd, n, before, after)
                for name in sorted(after):
                    if before.get(name) != after[name] and name not in held:
                        self._append(chat, "file", {"name": name, "size": after[name][0]})
        except BackendUnavailable as unavailable:
            self._append(chat, "error", {"message": unavailable.message})
        except (OSError, _Refusal):
            if process is None or not process.started:
                self._append(chat, "error", {"message": NOT_STARTED})
        except Exception as error:
            _log(f"a turn failed ({type(error).__name__})")
            if process is None or not process.started:
                self._append(chat, "error", {"message": NOT_STARTED})
        finally:
            self._finish(chat, process, translator, started, token)

    def _fresh_scratch(self, chat_id):
        """The turn's scratch folder `<tmp>/sdp-chat-<id>` (its `TMPDIR`, with `home/`, the turn's `HOME`, and `matplotlib/`), new and empty for every turn, so that nothing a turn left there (a `.bashrc`, a `matplotlibrc`) shapes the next one. Whatever is in its place (a folder, a link, a file) is renamed away (a link itself, never followed) to `sdp-chat-<id>.old-<8 hex>` and removed afterwards by `sweep` on a thread of its own, so a leftover process that keeps writing into it cannot hold the turn; the new folder is made exclusively and its two folders through its own descriptor."""
        name = f"sdp-chat-{chat_id}"
        root_fd = os.open(self.tmp, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            with contextlib.suppress(FileNotFoundError):
                os.rename(name, f"{name}.old-{os.urandom(4).hex()}", src_dir_fd=root_fd, dst_dir_fd=root_fd)
            os.mkdir(name, FOLDER_MODE, dir_fd=root_fd)
            scratch_fd = _open_folder(root_fd, name)
            try:
                for inside in ("home", "matplotlib"):
                    os.mkdir(inside, FOLDER_MODE, dir_fd=scratch_fd)
            finally:
                os.close(scratch_fd)
        finally:
            os.close(root_fd)
        self._sweep_later()
        return os.path.join(self.tmp, name)

    def _sweep_later(self):
        """Run `sweep` on a thread of its own. While one runs, one more pass is queued (at most one), so a folder renamed away after that pass listed its roots is still removed."""
        with self._lock:
            if self._stopping:
                return
            if self._sweeping:
                self._sweep_again = True
                return
            self._sweeping, self._sweep_again = True, False
            self._sweeper = threading.Thread(target=self._sweep_loop, name="sweep", daemon=True)
            try:
                self._sweeper.start()
            except RuntimeError:
                self._sweeping = False

    def _sweep_loop(self):
        """The sweeper's passes. The decision to end and the clearing of `_sweeping` are one step under the lock a request takes, so a request can never see a sweeper that has already decided to end; an exception that ends the thread clears the flag as well."""
        ended = False
        try:
            while True:
                self.sweep()
                with self._lock:
                    if not self._sweep_again or self._stopping:
                        self._sweeping = False
                        ended = True
                        return
                    self._sweep_again = False
        finally:
            if not ended:
                with self._lock:
                    self._sweeping = False

    def sweep(self):
        """Remove the renamed-away folders: deleted chats (`c_<id>.old-<8 hex>`) under the work root and old scratch folders (`sdp-chat-<id>.old-<8 hex>`) under the tmp root, each by the bounded `remove_tree`; before that, the scratch folder `sdp-chat-<id>` of a chat that is not listed (a rename at its delete failed) is renamed away too. What is left is counted in the runner's log and swept again at the next turn, the next delete and the next start. Returns how many were left. A call waits for a sweep that runs already, then makes its own pass."""
        with self._sweep_lock:
            left = self._sweep_root(self.work_fd, CHAT_OLD)
            try:
                root_fd = os.open(self.tmp, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
            except OSError:
                root_fd = None
            if root_fd is not None:
                try:
                    self._rename_stray_scratch(root_fd)
                    left += self._sweep_root(root_fd, SCRATCH_OLD)
                finally:
                    os.close(root_fd)
        if left:
            _log(f"{left} renamed-away folders could not be removed (their files kept changing); they are tried again later")
        return left

    def _rename_stray_scratch(self, root_fd):
        """Rename away each `sdp-chat-<id>` of the tmp root whose chat is not listed (so has no turn), relative to the root's descriptor and never following a link."""
        try:
            names, _ = scan(root_fd, self.limits.listing_max)
        except OSError:
            return
        for name in names:
            found = SCRATCH.fullmatch(name)
            if found is None:
                continue
            with self._lock:
                if found.group(1) in self._chats:
                    continue
                with contextlib.suppress(OSError):
                    os.rename(name, f"{name}.old-{os.urandom(4).hex()}", src_dir_fd=root_fd, dst_dir_fd=root_fd)

    def _sweep_root(self, root_fd, pattern):
        left = 0
        try:
            names, _ = scan(root_fd, self.limits.listing_max)
        except OSError:
            return 0
        for name in names:
            if pattern.fullmatch(name):
                try:
                    remove_tree(root_fd, name)
                except FileNotFoundError:
                    pass
                except OSError:
                    left += 1
        return left

    def _finish(self, chat, process, translator, started, token):
        try:
            end = translator.end if translator is not None else None
            reason = process.stopped if process is not None and process.started else "not_started"
            if reason in ("stopped", "limit"):
                self._append(chat, "error", {"message": STOPPED if reason == "stopped" else LIMIT})
            elif reason is None and end is None:
                self._append(chat, "error", {"message": ended_with(process.returncode if process.returncode is not None else -1)})
            if end is None or reason is not None:
                end = {"is_error": True, "cost_usd": end["cost_usd"] if end else None, "duration_ms": int((time.monotonic() - started) * 1000), "turns": end["turns"] if end else None}
            if chat.handoff and not end["is_error"]:
                with contextlib.suppress(OSError, _Refusal), self._chat_fd(chat) as meta_fd, chat.lock:
                    chat.handoff = False
                    self._save_meta(chat, meta_fd)
            self._append(chat, "end", end, last=True, ending=token)
        finally:
            with chat.lock:
                if chat.token is token:
                    chat.token = None
            with self._lock:
                chat.running = False
                chat.process = None
                chat.stop_asked = False
                self._running -= 1

    def _stop(self, chat):
        with self._lock:
            if not chat.running:
                return False
            chat.stop_asked = True
            process = chat.process
        if process is not None:
            process.stop("stopped")
        return True

    # ── requests ──────────────────────────────────────────────────────────

    def answer(self, request):
        op = request.get("op")
        if not isinstance(op, str) or op not in OPS or not OPS[op] <= set(request) - {"op"} <= OPS[op] | OPTIONAL.get(op, frozenset()):
            return _error("bad_request")
        try:
            return _ok(getattr(self, "_op_" + op.replace(".", "_"))(request))
        except _Refusal as refusal:
            return _error(refusal.code)

    def _chat_of(self, request):
        value = request["chat"]
        if not isinstance(value, str) or CHAT_ID.fullmatch(value) is None:
            raise _Refusal("bad_request")
        with self._lock:
            chat = self._chats.get(value)
        if chat is None:
            raise _Refusal("not_found")
        return chat

    def _model_of(self, request, chat=None):
        """The request's `model`: a name of the allow-list or None (the back end's default); refused `bad_request` when it is not text or null, `model_not_allowed` when it is not in the list."""
        models, default = self.agents.catalog() if self.agents else (self.models, None)
        value = request.get("model")
        if value is None:
            if not self.agents:
                return None
            value = chat.model if chat else default
            if value is None and not chat:
                return None
            if value is None:
                raise _Refusal("model_not_allowed")
        if not isinstance(value, str):
            raise _Refusal("bad_request")
        if value not in models:
            raise _Refusal("model_not_allowed")
        return value

    def _whole(self, request, key, low, high):
        value = request[key]
        if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
            raise _Refusal("bad_request")
        return value

    def _op_hello(self, request):
        models, default = self.agents.catalog() if self.agents else (self.models, self.model_default)
        return {"version": PROTOCOL, "backend": self.backend_name, "databases": list(self.databases), "queue": self.queue, "models": list(models), "model_default": default}

    def _op_chat_list(self, request):
        with self._lock:
            chats = sorted(self._chats.values(), key=lambda c: (c.created, c.id), reverse=True)
            return {"chats": [{"id": c.id, "title": c.title, "created": c.created, "running": c.running, "model": c.model} for c in chats]}

    def _deployment_prompt(self):
        """The deployment's saved starting prompt as a pair, or None when there is none (no folder, no file). Raises `_Refusal("prompt_unreadable")` for a file that cannot be read or is not a starting prompt."""
        if self.prompt_folder is None:
            return None
        try:
            folder_fd = os.open(self.prompt_folder, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        except FileNotFoundError:
            return None
        except OSError:
            raise _Refusal("prompt_unreadable") from None
        try:
            return chat_prompt.load(chat_prompt.NAME, folder_fd)
        except (OSError, ValueError):
            raise _Refusal("prompt_unreadable") from None
        finally:
            os.close(folder_fd)

    def _chat_prompt(self, chat_fd):
        """The chat's own starting prompt (its `prompt.json`) as a pair, or None when it has none (the built-in prompt). Raises ValueError for a file that cannot be read or is not a starting prompt."""
        try:
            return chat_prompt.load(chat_prompt.NAME, chat_fd)
        except OSError:
            raise ValueError("not readable") from None

    def _op_chat_new(self, request):
        model = self._model_of(request)
        prompt = self._deployment_prompt()
        with self._lock:
            if self._stopping:
                raise _Refusal("unavailable")
            if len(self._chats) >= self.limits.chats_max:
                raise _Refusal("too_many_chats")
            chat_id = "c_" + os.urandom(6).hex()
            while chat_id in self._chats:
                chat_id = "c_" + os.urandom(6).hex()
            chat = _Chat(chat_id, {"created": round(time.time(), 3), "session": str(uuid.uuid4()), **({"model": model} if model is not None else {})})
            try:
                chat_fd = _open_folder(self.work_fd, chat_id, create=True)
                try:
                    for name in ("home", "files"):
                        os.mkdir(name, FOLDER_MODE, dir_fd=chat_fd)
                    if prompt is not None:
                        _replace(chat_fd, chat_prompt.NAME, chat_prompt.encode(*prompt))
                    self._save_meta(chat, chat_fd)
                finally:
                    os.close(chat_fd)
            except OSError:
                raise _Refusal("not_usable") from None
            self._chats[chat_id] = chat
        return {"chat": chat_id}

    def _handoff(self, chat):
        """On an explicit agent change share recent visible conversation, not the other agent's private session or tool output."""
        offset = max(0, len(chat.offsets) - self.limits.events_limit_max)
        lines = []
        while offset < len(chat.offsets):
            page = self._read_events(chat, offset, self.limits.events_limit_max)
            for event in page["events"]:
                if event.get("type") in ("user", "text") and isinstance(event.get("text"), str):
                    role = "User" if event["type"] == "user" else "Assistant"
                    lines.append(f"{role}: {event['text']}")
            offset = page["next"]
        recent = "\n".join(lines)[-self.limits.text_max:]
        return f"Recent conversation before switching agents:\n{recent}\n\nCurrent question:\n" if recent else ""

    def _op_chat_send(self, request):
        chat = self._chat_of(request)
        text = request["text"]
        if not isinstance(text, str) or not 1 <= len(text) <= self.limits.text_max:
            raise _Refusal("bad_request")
        try:
            text.encode("utf-8")
        except UnicodeEncodeError:
            raise _Refusal("bad_request") from None
        model = self._model_of(request, chat) if self.agents or "model" in request else chat.model
        with self._lock:
            if self._stopping:
                raise _Refusal("unavailable")
            if chat.running or chat.restoring:
                raise _Refusal("busy")
            if self._running >= self.limits.turns_max:
                raise _Refusal("too_many")
            chat.running = True
            self._running += 1
        try:
            size, complete = measure(self.work_fd, self.limits.walk_limit)
            if not complete or size > self.cap_bytes:
                # Deleted chats still count until the sweep has removed them: ask for one, so a send after it is taken.
                self._sweep_later()
                raise _Refusal("over_cap")
            with chat.lock:
                with self._chat_fd(chat) as chat_fd:
                    self._index(chat, chat_fd)
                full = chat.full
            if full:
                raise _Refusal("chat_full")
            # A failed switch still selects the new model, but the history remains with the previous agent until a successful turn. Switching back cancels the pending handoff.
            handoff = chat.handoff
            if self.agents and chat.turns and (chat.model is None or (":" in model) != (":" in chat.model)):
                handoff = not handoff
            turn_text = self._handoff(chat) + text if handoff else text
            offset = self._append(chat, "user", {"text": text})
            if offset is None:
                raise _Refusal("chat_full")
            with self._chat_fd(chat) as chat_fd, chat.lock:
                titled = not chat.title
                if titled:
                    chat.title = " ".join(text.split())[: self.limits.title_max]
                    chat.title_by = "question"
                chat.turns += 1
                chat.model = model
                chat.handoff = handoff
                with contextlib.suppress(OSError):
                    self._save_meta(chat, chat_fd)
            token = chat.token = object()
            chat.thread = threading.Thread(target=self._turn, args=(chat, turn_text, token, offset, model), name=f"turn-{chat.id}", daemon=True)
            chat.thread.start()
        except BaseException:
            with self._lock:
                chat.running = False
                self._running -= 1
            raise
        if titled and self.auto_title:
            self._title_later(chat, text, model)
        return {"offset": offset}

    # ── generated titles ──────────────────────────────────────────────────

    def _title_later(self, chat, text, model):
        """Start a title job for the chat's first question, when fewer than `titles_max` run; else it is skipped and the question's title stays."""
        with self._lock:
            if self._stopping:
                return
            if self._titling >= self.limits.titles_max:
                _log("a title was not made: as many titles as may run at once are being made")
                return
            self._titling += 1
        thread = threading.Thread(target=self._title_job, args=(chat, text[: self.limits.title_text_max], model), name=f"title-{chat.id}", daemon=True)
        try:
            thread.start()
        except RuntimeError:
            _log("a title was not made: its thread could not be started")
            with self._lock:
                self._titling -= 1

    def _title_job(self, chat, text, model):
        """Ask the back end for a title and store it (`_store_title`); whatever fails is logged by its kind only and the question's title stays."""
        try:
            started = time.monotonic()
            try:
                if self.agents:
                    answer = self.agents.title(text, self.limits.title_seconds, model)
                else:
                    answer = self.backend.title(text, self.limits.title_seconds)
            except Exception as error:
                _log(f"a title could not be made ({type(error).__name__})")
                return
            if time.monotonic() - started > self.limits.title_seconds:
                _log("a title was dropped: it came after the limit")
                return
            if not isinstance(answer, tuple) or len(answer) != 2:
                _log("a title was dropped: the back end's answer is not a title and a cost")
                return
            title = clean_title(answer[0], self.limits.title_max)
            if title is None:
                _log("a title was dropped: the answer held none that can be used")
                return
            self._store_title(chat, title, clean_cost(answer[1]))
        except Exception as error:
            _log(f"a title job failed ({type(error).__name__})")
        finally:
            with self._lock:
                self._titling -= 1

    def _store_title(self, chat, title, cost):
        """Under the runner's lock (so neither a delete nor `close` can come between), then the chat's: only while the runner is not stopping, the chat is still listed and its title is still the question's, set the title, `title_by` `model`, write `meta.json` and append the `title` event."""
        with self._lock:
            if self._stopping or self._chats.get(chat.id) is not chat:
                return
            try:
                with self._chat_fd(chat) as chat_fd, chat.lock:
                    if chat.title_by != "question":
                        return
                    old = chat.title
                    chat.title, chat.title_by = title, "model"
                    try:
                        self._save_meta(chat, chat_fd)
                    except OSError:
                        chat.title, chat.title_by = old, "question"
                        raise
            except (OSError, _Refusal):
                _log("a title could not be stored: the chat's folder cannot be used")
                return
            self._append(chat, "title", {"text": title, "cost_usd": cost})

    def _op_chat_events(self, request):
        chat = self._chat_of(request)
        offset = self._whole(request, "offset", 0, 1 << 40)
        limit = self._whole(request, "limit", 1, self.limits.events_limit_max)
        return self._read_events(chat, offset, limit)

    def _op_chat_stop(self, request):
        return {"stopping": self._stop(self._chat_of(request))}

    def _op_chat_delete(self, request):
        """Refused while a turn or a restore runs. The chat's work folder and its scratch folder are renamed away (`<id>.old-<8 hex>`, relative to their roots' descriptors, never following a link) and the chat leaves the list at once; `sweep` removes them in the background. When the work folder cannot be renamed, the chat stays as it is (`not_usable`)."""
        chat = self._chat_of(request)
        with self._lock:
            if chat.running or chat.restoring:
                raise _Refusal("busy")
            with chat.lock:
                suffix = f".old-{os.urandom(4).hex()}"
                try:
                    os.rename(chat.id, chat.id + suffix, src_dir_fd=self.work_fd, dst_dir_fd=self.work_fd)
                except FileNotFoundError:
                    pass
                except OSError:
                    raise _Refusal("not_usable") from None
                try:
                    tmp_fd = os.open(self.tmp, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
                    try:
                        os.rename(f"sdp-chat-{chat.id}", f"sdp-chat-{chat.id}{suffix}", src_dir_fd=tmp_fd, dst_dir_fd=tmp_fd)
                    finally:
                        os.close(tmp_fd)
                except FileNotFoundError:
                    pass
                except OSError:
                    _log("a deleted chat's scratch folder could not be renamed away")
                del self._chats[chat.id]
        self._sweep_later()
        return {}

    def _op_chat_rename(self, request):
        """Set the chat's title (`bad_title` unless 1 to `title_max` characters of text UTF-8 can hold once its whitespace is collapsed) and write `meta.json` under the chat's lock, as a turn writes it; taken while a turn runs."""
        chat = self._chat_of(request)
        title = request["title"]
        if not isinstance(title, str):
            raise _Refusal("bad_title")
        title = " ".join(title.split())
        if not 1 <= len(title) <= self.limits.title_max or not _encodable(title):
            raise _Refusal("bad_title")
        with self._chat_fd(chat) as chat_fd, chat.lock:
            old = chat.title, chat.title_by
            chat.title, chat.title_by = title, "user"
            try:
                self._save_meta(chat, chat_fd)
            except OSError:
                chat.title, chat.title_by = old
                raise _Refusal("not_usable") from None
        return {"title": title}

    @contextlib.contextmanager
    def _files_fd(self, chat):
        with self._chat_fd(chat) as chat_fd:
            try:
                files_fd = _open_folder(chat_fd, "files")
            except OSError:
                raise _Refusal("not_usable") from None
            try:
                yield files_fd
            finally:
                os.close(files_fd)

    def _op_chat_files(self, request):
        chat = self._chat_of(request)
        with self._files_fd(chat) as files_fd:
            found, left_out, unlisted, more = listing(files_fd, self.limits)
        names = sorted(found)
        more = more or len(names) > self.limits.files_max
        return {"files": [{"name": n, "size": found[n].st_size, "mtime": round(found[n].st_mtime, 3)} for n in names[: self.limits.files_max]], "left_out": left_out, "unlisted": unlisted, "more": more}

    def _op_chat_file(self, request):
        chat = self._chat_of(request)
        name = request["name"]
        if not is_file_path(name):
            raise _Refusal("bad_request")
        offset = self._whole(request, "offset", 0, 1 << 50)
        limit = self._whole(request, "limit", 1, self.limits.piece_bytes)
        with self._files_fd(chat) as files_fd:
            try:
                with _folder_of(files_fd, name) as (folder_fd, last):
                    fd = _open_regular(folder_fd, last, os.O_RDONLY)
            except OSError:
                raise _Refusal("no_such_file") from None
            try:
                size = os.fstat(fd).st_size
                data = _read_at_most(fd, limit, offset)
            finally:
                os.close(fd)
        return {"data": base64.b64encode(data).decode("ascii"), "size": size, "next": offset + len(data), "end": offset + len(data) >= size}

    def _versions(self, chat_fd):
        """The entries of the chat's kept versions, newest first."""
        try:
            versions_fd = _open_folder(chat_fd, VERSIONS_NAME)
        except OSError:
            return []
        found = []
        try:
            for number in _version_numbers(versions_fd, self.limits)[:VERSIONS_KEPT]:
                with contextlib.suppress(OSError):
                    version_fd = _open_folder(versions_fd, str(number))
                    try:
                        entry = _version_entry(version_fd, number)
                    finally:
                        os.close(version_fd)
                    if entry is not None:
                        found.append(entry)
        finally:
            os.close(versions_fd)
        return found

    def _op_chat_document(self, request):
        """The document's text, the questions its marks name and its versions, kept within the reply's limit: past a quarter of it the older versions' lists of names are left empty, and when the questions do not fit in the rest, each is cut to its share."""
        chat = self._chat_of(request)
        text, cut, questions = None, False, {}
        with self._files_fd(chat) as files_fd:
            try:
                fd = _open_regular(files_fd, DOCUMENT_NAME, os.O_RDONLY)
            except OSError:
                fd = None
            if fd is not None:
                try:
                    data = _read_at_most(fd, DOCUMENT_TEXT_MAX + 1).decode("utf-8", "replace").encode("utf-8")
                finally:
                    os.close(fd)
                cut = len(data) > DOCUMENT_TEXT_MAX
                if cut:
                    data = data[:DOCUMENT_TEXT_MAX]
                    data = data[: data.rfind(b"\n") + 1] or data
                text = data.decode("utf-8", "ignore")
        with self._chat_fd(chat) as chat_fd:
            if text is not None:
                marks = (QUESTION_NUMBERED.fullmatch(line.strip()) for line in text.split("\n"))
                numbers = dict.fromkeys(int(mark[1]) for mark in marks if mark is not None)
                questions = self._questions(chat, chat_fd, list(numbers)[:MARKS_MAX])
            versions = self._versions(chat_fd)
        room = self.limits.reply_bytes // 4
        for entry in versions:
            room -= _json_bytes(entry)
            if room < 0:
                entry["added"], entry["updated"] = [], []
        # 1 KiB for the rest of the reply; 32 bytes for a question's own keys and number.
        room = self.limits.reply_bytes - 1024 - _json_bytes([text, versions])
        if sum(_json_bytes(question) + 32 for question in questions.values()) > room:
            share = room // len(questions) - 32
            for n, question in questions.items():
                if _json_bytes(question) > share:
                    while question and _json_bytes(question + "…") > share:
                        question = question[: len(question) * 3 // 4]
                    questions[n] = question + "…"
        return {"text": text, "cut": cut, "questions": [{"n": n, "text": question} for n, question in questions.items()], "version": versions[0]["version"] if versions else None, "versions": versions}

    def _op_chat_document_restore(self, request):
        """Put a kept version of the chat's document back (`_restore`) and write its `document` event; the chat is held meanwhile, so that no turn starts, it is not deleted and no other restore runs."""
        chat = self._chat_of(request)
        version = self._whole(request, "version", 1, VERSION_MAX)
        with self._lock:
            if self._stopping:
                raise _Refusal("unavailable")
            if chat.running or chat.restoring:
                raise _Refusal("busy")
            chat.restoring = True
        try:
            with self._chat_fd(chat) as chat_fd, self._files_fd(chat) as files_fd:
                try:
                    fields = self._restore(chat_fd, files_fd, version)
                except OSError:
                    raise _Refusal("not_usable") from None
            self._append(chat, "document", fields)
        finally:
            with self._lock:
                chat.restoring = False
        return {"version": fields["version"]}

    def _restore(self, chat_fd, files_fd, version):
        """Put back the figure files of `version` that differ from the present ones, then its `document.md`, and save the result as a new version. Returns the `document` event's fields."""
        try:
            versions_fd = _open_folder(chat_fd, VERSIONS_NAME)
            try:
                version_fd = _open_folder(versions_fd, str(version))
            finally:
                os.close(versions_fd)
        except OSError:
            raise _Refusal("no_such_version") from None
        try:
            data = _document_bytes(version_fd, self.limits)
            if data is None or _version_entry(version_fd, version) is None:
                raise _Refusal("no_such_version")
            moved = {}
            for figure, path, fd, size in _figure_files(version_fd, figures_of(data), self.limits):
                with _folder_of(files_fd, path, create=True) as (folder_fd, last):
                    if not _holds(folder_fd, last, fd, size):
                        _replace(folder_fd, last, _pieces(fd, size))
                        moved[figure] = None
        finally:
            os.close(version_fd)
        text = _document_bytes(files_fd, self.limits) != data
        if text:
            _replace(files_fd, DOCUMENT_NAME, data)
        return self._save_version(chat_fd, files_fd, data, list(moved), text, version)

    def _open_transcript(self, chat_fd, chat):
        """A descriptor of the chat's transcript, or None. Where it is comes from the back end (`transcript(cwd, session)`: the folders under the chat's folder, the folder its working folder names, the file's name; a back end without it keeps none): every folder is opened without following a link, the file too, and it must be a regular file with one link (a hard link to another chat's file is not read). When the named folder does not hold it, at most TRANSCRIPT_SCAN other folders there are looked in (the naming of another Claude Code version)."""
        place = getattr(self.backend, "transcript", None)
        if place is None:
            return None
        folders, preferred, name = place(os.path.join(self.work, chat.id, "files"), chat.session)
        fds = []
        try:
            parent = chat_fd
            for folder in folders:
                try:
                    parent = _open_folder(parent, folder)
                except OSError:
                    return None
                fds.append(parent)
            try:
                candidates, _ = scan(parent, TRANSCRIPT_SCAN)
            except OSError:
                candidates = []
            for folder in [preferred, *sorted(set(candidates) - {preferred})]:
                try:
                    folder_fd = _open_folder(parent, folder)
                except OSError:
                    continue
                try:
                    fd = _open_regular(folder_fd, name, os.O_RDONLY)
                except OSError:
                    continue
                finally:
                    os.close(folder_fd)
                if os.fstat(fd).st_nlink != 1:
                    os.close(fd)
                    continue
                return fd
            return None
        finally:
            for fd in fds:
                os.close(fd)

    def _op_chat_transcript(self, request):
        chat = self._chat_of(request)
        offset = self._whole(request, "offset", 0, 1 << 50)
        limit = self._whole(request, "limit", 1, self.limits.piece_bytes)
        with self._chat_fd(chat) as chat_fd:
            fd = self._open_transcript(chat_fd, chat)
        if fd is None:
            return {"found": False}
        try:
            size = os.fstat(fd).st_size
            data = _read_at_most(fd, min(limit, max(0, size - offset)), offset)
        finally:
            os.close(fd)
        return {"found": True, "data": base64.b64encode(data).decode("ascii"), "size": size, "next": offset + len(data), "end": offset + len(data) >= size}


# ── the socket ────────────────────────────────────────────────────────────


class StartError(Exception):
    """The runner cannot start; the text says why."""


def bind(path):
    """The listening socket at `path`, mode 0600, bound through a descriptor of its folder (so the length of the folder's path does not matter). A leftover socket there is removed; anything else refuses the start."""
    folder, name = os.path.split(os.path.abspath(path))
    try:
        folder_fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError:
        raise StartError("the runner's socket folder cannot be opened") from None
    try:
        try:
            leftover = os.stat(name, dir_fd=folder_fd, follow_symlinks=False)
        except FileNotFoundError:
            leftover = None
        if leftover is not None and not stat.S_ISSOCK(leftover.st_mode):
            raise StartError("something other than a socket is in the place of the runner's socket")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        old = os.umask(0o177)
        try:
            if leftover is not None:
                os.unlink(name, dir_fd=folder_fd)
            listener.bind(f"/proc/self/fd/{folder_fd}/{name}")
            os.chmod(name, SOCKET_MODE, dir_fd=folder_fd, follow_symlinks=False)
            listener.listen(32)
        except OSError:
            listener.close()
            raise StartError("the runner's socket could not be made") from None
        finally:
            os.umask(old)
    finally:
        os.close(folder_fd)
    return listener


class Server:
    """The socket's accept loop and its connections, each answered on a thread of its own."""

    def __init__(self, runner, path):
        self.runner = runner
        self.limits = runner.limits
        self.path = path
        self.listener = bind(path)
        self._identity = (os.stat(path).st_dev, os.stat(path).st_ino)
        self._lock = threading.Lock()
        self._connections = set()
        self._stopping = threading.Event()
        self._wake_read, self._wake_write = os.pipe2(os.O_CLOEXEC | os.O_NONBLOCK)
        self._acceptor = threading.Thread(target=self._accept_loop, name="runner-accept", daemon=True)

    def start(self):
        self._acceptor.start()

    def close(self):
        if self._stopping.is_set():
            return
        self._stopping.set()
        with contextlib.suppress(OSError):
            os.write(self._wake_write, b"x")
        if self._acceptor.ident is not None:
            self._acceptor.join(5)
        self.listener.close()
        with contextlib.suppress(OSError):
            info = os.stat(self.path)
            if (info.st_dev, info.st_ino) == self._identity:
                os.unlink(self.path)
        with self._lock:
            threads = list(self._connections)
        for thread in threads:
            thread.join(self.limits.request_seconds + self.limits.send_seconds)
        for fd in (self._wake_read, self._wake_write):
            with contextlib.suppress(OSError):
                os.close(fd)

    def _accept_loop(self):
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(self.listener, selectors.EVENT_READ)
                selector.register(self._wake_read, selectors.EVENT_READ)
                while not self._stopping.is_set():
                    for key, _ in selector.select():
                        if key.fileobj is self.listener and not self._stopping.is_set():
                            self._accept()
        except Exception as error:
            _log(f"the socket stopped taking connections ({type(error).__name__})")

    def _accept(self):
        try:
            connection, _ = self.listener.accept()
        except OSError:
            self._stopping.wait(0.05)
            return
        thread = None
        with self._lock:
            if len(self._connections) < self.limits.connections_max:
                thread = threading.Thread(target=self._handle, args=(connection,), name="runner-connection", daemon=True)
                self._connections.add(thread)
        if thread is None:
            connection.close()
            return
        try:
            thread.start()
        except RuntimeError:
            with self._lock:
                self._connections.discard(thread)
            connection.close()

    def _handle(self, connection):
        try:
            reply = self._read_and_answer(connection)
            if reply is not None:
                self._send(connection, reply)
        except Exception as error:
            _log(f"a request failed ({type(error).__name__})")
            with contextlib.suppress(Exception):
                self._send(connection, _error("internal"))
        finally:
            with contextlib.suppress(OSError):
                connection.close()
            with self._lock:
                self._connections.discard(threading.current_thread())

    def _read_and_answer(self, connection):
        deadline = time.monotonic() + self.limits.request_seconds

        def read(count):
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError()
            connection.settimeout(left)
            return connection.recv(count)

        try:
            request = framing.read_frame(read, max_bytes=self.limits.request_bytes, deadline=deadline)
        except framing.FrameTooLarge:
            return _error("request_too_large")
        except _SILENT_FRAME_ERRORS:
            return None
        except framing.FrameError:
            return _error("bad_request")
        return self.runner.answer(request)

    def _send(self, connection, reply):
        try:
            frame = framing.encode(reply, max_bytes=self.limits.reply_bytes)
        except framing.FrameTooLarge:
            frame = framing.encode(_error("too_large"), max_bytes=self.limits.reply_bytes)
        except framing.FrameError:
            frame = framing.encode(_error("internal"), max_bytes=self.limits.reply_bytes)
        try:
            connection.settimeout(self.limits.send_seconds)
            connection.sendall(frame)
        except OSError as error:
            _log(f"a reply could not be sent ({type(error).__name__})")
