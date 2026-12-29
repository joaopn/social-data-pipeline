"""The figures the Management window keeps, one set for every login, so that a page is drawn without starting the host's reads again.

`Kept` holds the answers of the kept read verbs (`KEPT_VERBS`), each under the verb and its fields with the wall-clock time its read began. A page asks through a `Reader`: a kept verb is answered from the store when it is there and not out of date, otherwise the broker is asked and the answer kept. A read that fails never takes a figure away: the last answer that succeeded stays, with its own time, and is not asked again on every view. Without one the failure itself is kept, but for the broker's "busy"; an answer that ends the login's session is never kept. Every other verb passes through, and an answer of `run.list` also tells which kept figures are out of date (`Kept.see_runs`). Otherwise a figure stays until Refresh, an action that changes what the figures show (`Kept.outdate`) or a check of one worker, which marks the workers' answer alone.

The figures of a source (`SOURCE_FIGURES`) take minutes on a slow disk, so the Overview and the window's left column never ask for them: one background reader does (`reading`), also for those older than a day (`is_old`), and the pages draw what is kept.

The successful answers of `SAVED_VERBS`, and nothing else, are also written to one JSON file of the folder the application was given (`Kept.save`) and read when it starts, so that they outlive a restart of the web UI. A file that is missing, too large, damaged or of another version is ignored, as is an answer in it the pages could not show; without a folder that can be used the figures are in memory only.

`stamp` is what a page's head says of its figures: their age, whether reading them again failed, and the way to read them again. Standard library, the broker's file rules (`control.files`) and this package only.
"""

import json
import logging
import threading
import time
import urllib.parse
from datetime import datetime, timezone
from typing import NamedTuple

from social_data_pipeline.control import client as broker_client
from social_data_pipeline.control import files
from social_data_pipeline.webui import pages
from social_data_pipeline.webui.calls import SESSION_ENDING_CODES, session_ends

KEPT_VERBS = frozenset({"source.list", "source.status", "source.progress", "source.pending", "source.settings", "source.size", "source.error_logs", "db.status", "db.verify", "db.restart_needed", "worker.list"})
# What a run changes of its source: read again when a run of it has ended.
RUN_VERBS = frozenset({"source.status", "source.progress", "source.pending", "source.size", "source.error_logs"})
# How old a source's finished files and files to run may be while a run of it is alive.
PROGRESS_SECONDS = 60
# The figures of a source, which the background reader (`reading`) reads.
SOURCE_FIGURES = frozenset({"source.settings", "source.pending", "source.progress", "source.status", "source.size"})
# The answers written to the file, and how long ago the last read of one may be before it is read again by itself.
SAVED_VERBS = SOURCE_FIGURES | {"source.list"}
SAVED_SECONDS = 24 * 60 * 60
FILE_NAME = "figures.json"
FILE_VERSION = 1
FILE_MAX_BYTES = 16 * 1024 * 1024

log = logging.getLogger("social_data_pipeline.webui")


def code_ends(error):
    """Whether the broker said that the session has ended: the rule of the parts a page asks once it has loaded and of a page's read with a time limit of its own (a source's size), which show a read without a reply in its place, where a page's other reads end the session on it (`calls.session_ends`)."""
    return getattr(error, "code", None) in SESSION_ENDING_CODES


class Entry(NamedTuple):
    """A kept answer as `calls.call_broker` gives it, the time its read began, the time the last read of it began (a later one when that read failed), and whether it is out of date: still shown, but asked again by the next `Reader`."""

    answer: tuple
    at: float
    tried: float
    outdated: bool = False


def is_old(entry):
    """Whether the last read of a kept answer, a failed one too, began more than SAVED_SECONDS ago."""
    return time.time() - entry.tried > SAVED_SECONDS


class Kept:
    """The kept answers, one store for the whole web UI, under one lock: reads run in worker threads. `folder`: where `SAVED_VERBS` are saved, read now (None: memory only); `usable(verb, name, answer)` says whether an answer of the file can be shown."""

    def __init__(self, folder=None, usable=None):
        self._lock = threading.Lock()
        # (verb, *sorted fields) to its `Entry`.
        self._answers = {}
        # The runs alive in the last `run.list`: run id to its row (`pages.run_row`); and that answer, for a part that draws the sources' rows without asking for the runs.
        self._alive = {}
        self._runs = None
        # Counts what made figures out of date, for everything and per source (None: what is of no source): an answer whose read began before the last count that concerns it is not kept.
        self._all_changes = 0
        self._changes = {}
        self._folder = folder
        self._save_lock = threading.Lock()
        self._unsaved = False
        if folder is not None:
            self._load(usable)

    def _put(self, key, entry):
        self._answers[key] = entry
        self._unsaved = self._unsaved or key[0] in SAVED_VERBS

    def _change(self, source):
        self._changes[source] = self._changes.get(source, 0) + 1

    def outdate(self, sources=None):
        """Mark every kept answer out of date, or with `sources` (names, perhaps none) those of these sources and those that are of no source (the list of sources, the databases', the workers'); a change, so an answer whose read began before is not kept."""
        with self._lock:
            for key, entry in list(self._answers.items()):
                if sources is None or _source(key) is None or _source(key) in sources:
                    self._put(key, entry._replace(outdated=True))
            if sources is None:
                self._all_changes += 1
            else:
                for source in {None, *sources}:
                    self._change(source)

    def outdate_one(self, key):
        """Mark the answer kept under `key`, if any, out of date; a change for what is of the same source, or of none."""
        with self._lock:
            if key in self._answers:
                self._put(key, self._answers[key]._replace(outdated=True))
            self._change(_source(key))

    def outdate_after(self, call, sources=None):
        """Run `call`, a call that changes something, and mark what it changes (`sources` as `outdate` takes it) out of date once it has ended, whatever it answered; returns its answer."""
        try:
            return call()
        finally:
            self.outdate(sources)
            self.save()

    def age(self):
        """Mark the list of sources out of date when it is old (`is_old`). A source's old figures are not marked, so that no page waits for them: the background reader alone reads them again."""
        with self._lock:
            entry = self._answers.get(("source.list",))
            if entry is not None and not entry.outdated and is_old(entry):
                self._put(("source.list",), entry._replace(outdated=True))

    def find(self, key):
        """(the kept `Entry`, or None; the count of changes, for `keep`)."""
        with self._lock:
            return self._answers.get(key), self._count(key)

    def _count(self, key):
        return self._all_changes, self._changes.get(_source(key), 0)

    def answer(self, verb, **fields):
        """The kept answer of a verb with these fields, out of date or not, or None: for a page that draws what is kept without asking."""
        found, _ = self.find((verb, *sorted(fields.items())))
        return found.answer if found else None

    def keep(self, key, answer, at, changes):
        """Keep an answer whose read began at `at`, when nothing that concerns it was marked out of date since `find` gave `changes`; returns (the `Entry` to show, whether it is the last answer that succeeded in the place of this failed one). The broker's "busy" is not kept. A source's figure whose read ended without a reply (a page's own short time limit) stays marked: the background reader, which waits longer, reads it."""
        with self._lock:
            last = self._answers.get(key)
            failed = answer[0] == "error" and last is not None and last.answer[0] == "ok"
            unanswered = key[0] in SOURCE_FIGURES and answer[0] == "error" and getattr(answer[1], "reason", None) == broker_client.NO_REPLY
            entry = last._replace(tried=at, outdated=unanswered) if failed else Entry(answer, at, at, unanswered)
            busy = answer[0] == "error" and getattr(answer[1], "code", None) == "busy"
            if changes == self._count(key) and (failed or not busy):
                self._put(key, entry)
            return entry, failed

    def alive(self):
        """The row (`pages.run_row`) of each run alive in the last answer of `run.list`, with the runs of the answers before it that may still be alive when Docker could not be asked."""
        with self._lock:
            return list(self._alive.values())

    def runs(self):
        """The last answer of `run.list` that succeeded, or None: for a part that must not ask for the runs."""
        with self._lock:
            return self._runs

    def oldest(self, names):
        """The time of the oldest successful figure (`SOURCE_FIGURES`) kept of these sources, or None without one."""
        with self._lock:
            return min((entry.at for key, entry in self._answers.items() if key[0] in SOURCE_FIGURES and _source(key) in names and entry.answer[0] == "ok"), default=None)

    def see_runs(self, answer):
        """Mark what an answer of `run.list` shows to be out of date: the figures (`RUN_VERBS`) of a source of which a run has ended since they were last asked, and the finished files and files to run last asked more than PROGRESS_SECONDS ago of a source with a run alive. A run has ended when its row says so (`ended`), or when it was alive in the last answer and is not any more: a run started in a terminal leaves the list without an end, and a lost run has none."""
        if answer[0] != "ok":
            return
        try:
            runs = pages.runs_block(answer[1])
        except Exception:
            # An answer of another shape: the page says so where it shows the runs.
            return
        alive = {row["id"]: row for row in runs["rows"] if row["alive"]}
        running = {row["source"] for row in alive.values()}
        ended = {}
        for row in runs["rows"]:
            at = _seconds(row["ended"])
            if at is not None:
                ended[row["source"]] = max(at, ended.get(row["source"], at))
        now = time.time()
        with self._lock:
            self._runs = answer
            if runs["docker_available"]:
                gone = {row["source"] for run, row in self._alive.items() if run not in alive}
                self._alive = alive
            else:
                # The runs started in a terminal are not listed: one that is missing may still be alive; one that is listed is what its row says.
                gone, listed = set(), {row["id"] for row in runs["rows"]}
                self._alive = {**{run: row for run, row in self._alive.items() if run not in listed}, **alive}
            for source in gone:
                self._change(source)
            for key, entry in list(self._answers.items()):
                verb, source = key[0], _source(key)
                # A run's end is written in whole seconds.
                over = verb in RUN_VERBS and (source in gone or (source in ended and ended[source] >= int(entry.tried)))
                old = verb in ("source.progress", "source.pending") and source in running and now - entry.tried > PROGRESS_SECONDS
                if (over or old) and not entry.outdated:
                    self._put(key, entry._replace(outdated=True))

    def save(self):
        """Write the successful answers of `SAVED_VERBS`, with their times and marks, to the file when one of them changed since the last time. A failure is one line of the log: the figures stay in memory."""
        if self._folder is None:
            return
        with self._save_lock:
            with self._lock:
                if not self._unsaved:
                    return
                self._unsaved = False
                answers = [(key, entry) for key, entry in self._answers.items() if key[0] in SAVED_VERBS and entry.answer[0] == "ok"]
            try:
                document = {"version": FILE_VERSION, "answers": [{"verb": key[0], "name": _source(key), "at": entry.at, "tried": entry.tried, "outdated": entry.outdated, "answer": entry.answer[1]} for key, entry in answers]}
                payload = json.dumps(document, ensure_ascii=False).encode("utf-8")
                if len(payload) > FILE_MAX_BYTES:
                    raise ValueError("too large")
                with files.folder(self._folder) as folder:
                    if folder is None:
                        raise FileNotFoundError
                    files.replace_file(folder, FILE_NAME, payload)
            except Exception as error:
                log.warning("the figures could not be saved (%s)", type(error).__name__)

    def _load(self, usable):
        try:
            with files.folder(self._folder) as folder:
                payload = None if folder is None else files.read_file(folder, FILE_NAME, FILE_MAX_BYTES)
            if payload is None:
                return
            document = json.loads(payload.decode("utf-8"), parse_constant=_refuse)
            if document["version"] != FILE_VERSION:
                raise ValueError("version")
            found = {}
            for item in document["answers"]:
                verb, name, answer = item["verb"], item["name"], item["answer"]
                # A text no page could be sent with (a lone surrogate) raises here.
                json.dumps(answer, ensure_ascii=False).encode("utf-8")
                if verb not in SAVED_VERBS or type(item["outdated"]) is not bool:
                    raise ValueError("answer")
                if not usable(verb, name, answer):
                    continue
                # A time after now (the clock was set back) counts as now, so that the figure still gets old.
                at, tried = (min(_time(item[key]), time.time()) for key in ("at", "tried"))
                found[(verb,) if name is None else (verb, ("name", name))] = Entry(("ok", answer), at, tried, item["outdated"])
            self._answers = found
        except Exception as error:
            log.warning("the saved figures were ignored (%s): they are read again", type(error).__name__)


class Reader:
    """One request's way to ask: called as `ask(verb, fields=None, *limit)`, the function it wraps, and answering as it does. `fresh` asks every kept verb again; without it a kept answer of a verb in `marked_too` is taken although it is out of date (a figure this request has too little time to read, which the background reader reads); with `old_too` one that is old (`is_old`) is asked again as if it were marked (the background reader's way); `ends(error)` says whether an error ends the session where this request reads (`code_ends` for a call with a time limit of its own): such an answer is neither kept nor taken from the store. `times` are the times of the kept verbs' answers it gave, `failed` whether one of them stands in the place of a read that failed."""

    def __init__(self, kept, ask, *, fresh=False, ends=session_ends, marked_too=(), old_too=False):
        self._kept, self._ask, self._fresh, self._ends, self._marked_too, self._old_too = kept, ask, fresh, ends, marked_too, old_too
        self.times = []
        self.failed = False

    def __call__(self, verb, fields=None, *limit):
        fields = fields or {}
        if verb not in KEPT_VERBS:
            answer = self._ask(verb, fields, *limit)
            if verb == "run.list":
                self._kept.see_runs(answer)
            return answer
        ends = code_ends if any(limit) else self._ends
        key = (verb, *sorted(fields.items()))
        found, changes = self._kept.find(key)
        current = found is not None and (not found.outdated or verb in self._marked_too) and not (self._old_too and is_old(found))
        if current and not self._fresh and not _is_ending(found.answer, ends):
            self.times.append(found.at)
            return found.answer
        at = time.time()
        answer = self._ask(verb, fields, *limit)
        if _is_ending(answer, ends):
            self.times.append(at)
            return answer
        entry, failed = self._kept.keep(key, answer, at, changes)
        self.failed = self.failed or failed
        self.times.append(entry.at)
        return entry.answer


def _source(key):
    """The source a kept answer is of, from its key, or None."""
    return dict(key[1:]).get("name")


def _refuse(constant):
    raise ValueError(constant)


def _time(value):
    """A time of the saved file, a number of seconds from 0 on."""
    if type(value) not in (int, float) or value < 0:
        raise ValueError("time")
    return value


def _is_ending(answer, ends):
    return answer[0] == "error" and ends(answer[1])


def _seconds(value):
    """The time of a run's row (`2026-11-21T10:15:00Z`) in seconds since the epoch, or None."""
    try:
        return datetime.fromisoformat(value).timestamp()
    except (ValueError, OverflowError):
        return None


def ago(value):
    """The template filter `ago`: a time as the pages say it, from an ISO time (UTC when it names no zone) or a timestamp, as {"text", "title"}, the title for the element that shows the text: the exact time in UTC. The text is its age under a day ("just now", "9 min ago", "2 h ago"), then the clock in UTC ("yesterday 14:02", "15 Dec 09:00", another year's "15 Dec 2025"). A value that is no time is shown as it is, with no title."""
    try:
        at = datetime.fromisoformat(value) if isinstance(value, str) else datetime.fromtimestamp(value, timezone.utc)
        at = (at if at.tzinfo else at.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        return {"text": value, "title": None}
    now = datetime.fromtimestamp(time.time(), timezone.utc)
    seconds = (now - at).total_seconds()
    if seconds < 60:
        said = "just now"
    elif seconds < 3600:
        said = f"{int(seconds // 60)} min ago"
    elif seconds < 86400:
        said = f"{int(seconds // 3600)} h ago"
    elif (now.date() - at.date()).days == 1:
        said = f"yesterday {at:%H:%M}"
    else:
        said = f"{at.day} {at:%b %H:%M}" if at.year == now.year else f"{at.day} {at:%b %Y}"
    return {"text": said, "title": f"{at:%Y-%m-%d %H:%M:%S} UTC"}


def wants_fresh(request):
    return request.query_params.get("fresh") == "1"


def stamp(request, ask):
    """What a page's head says of the figures its `Reader` gave (`_stamp.html`): `at`, the oldest of their times, `failed`, whether reading one of them again failed, and `href`, the page's own address with `fresh=1`."""
    query = [(key, value) for key, value in request.query_params.multi_items() if key != "fresh"] + [("fresh", "1")]
    return {"at": min(ask.times), "failed": ask.failed, "href": f"{request.url.path}?{urllib.parse.urlencode(query)}"}
