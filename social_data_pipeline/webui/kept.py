"""The figures the Management window keeps per login, so that a page is drawn without starting the host's reads again.

`Kept` holds the answers of a login's kept read verbs (`KEPT_VERBS`), each under the verb and its fields with the wall-clock time its read began, in memory only. A page asks through a `Reader`: a kept verb is answered from the store when it is there, otherwise the broker is asked and the answer kept, a failed one too (a slow read is not tried again on every view); an answer that ends the login's session and the broker's "busy" are not kept. Every other verb passes through, and an answer of `run.list` also tells which kept figures are out of date (`Kept.see_runs`). Otherwise a figure stays until it is read again (Refresh), until the store is emptied, which every action does, or until it is dropped (`Kept.drop`: the workers' answer, by a check of one worker).

`stamp` is what a page's head says of its figures: their age and the way to read them again. Standard library and this package only.
"""

import threading
import time
import urllib.parse
from datetime import datetime, timezone

from social_data_pipeline.webui import pages
from social_data_pipeline.webui.calls import SESSION_ENDING_CODES, session_ends

KEPT_VERBS = frozenset({"source.list", "source.status", "source.progress", "source.settings", "source.size", "source.error_logs", "db.status", "db.verify", "db.restart_needed", "worker.list"})
# What a run changes of its source: read again when a run of it has ended.
RUN_VERBS = frozenset({"source.status", "source.progress", "source.size", "source.error_logs"})
# How old a source's finished files may be while a run of it is alive.
PROGRESS_SECONDS = 60


def code_ends(error):
    """Whether the broker said that the session has ended: the rule of the parts a page asks once it has loaded and of a page's read with a time limit of its own (a source's size), which show a read without a reply in its place, where a page's other reads end the session on it (`calls.session_ends`)."""
    return getattr(error, "code", None) in SESSION_ENDING_CODES


class Kept:
    """The kept answers of one login, under one lock: reads run in worker threads."""

    def __init__(self):
        self._lock = threading.Lock()
        # (verb, *sorted fields) to (the answer as `calls.call_broker` gives it, the time its read began).
        self._answers = {}
        # The runs alive in the last `run.list`: run id to source.
        self._alive = {}
        # Counts what made figures out of date: an answer whose read began before the last of them is not kept.
        self._changes = 0

    def empty(self):
        with self._lock:
            self._answers.clear()
            self._changes += 1

    def drop(self, key):
        """Forget the answer kept under `key`, if any; a change as `empty` is one, so an answer whose read began before is not kept."""
        with self._lock:
            self._answers.pop(key, None)
            self._changes += 1

    def empty_after(self, call):
        """Run `call`, a call that changes something, and empty the store once it has ended, whatever it answered; returns its answer."""
        try:
            return call()
        finally:
            self.empty()

    def find(self, key):
        """(the kept answer and its time, or None; the count of changes, for `keep`)."""
        with self._lock:
            return self._answers.get(key), self._changes

    def keep(self, key, answer, at, changes):
        with self._lock:
            if changes == self._changes:
                self._answers[key] = (answer, at)

    def alive(self):
        """The source of each run alive in the last answer of `run.list`, one entry per run."""
        with self._lock:
            return list(self._alive.values())

    def see_runs(self, answer):
        """Drop what an answer of `run.list` shows to be out of date: the figures (`RUN_VERBS`) of a source of which a run has ended since they were read, and the finished files read more than PROGRESS_SECONDS ago of a source with a run alive. A run has ended when its row says so (`ended`), or when it was alive in the last answer and is not any more: a run started in a terminal leaves the list without an end, and a lost run has none."""
        if answer[0] != "ok":
            return
        try:
            runs = pages.runs_block(answer[1])
        except Exception:
            # An answer of another shape: the page says so where it shows the runs.
            return
        alive = {row["id"]: row["source"] for row in runs["rows"] if row["alive"]}
        ended = {}
        for row in runs["rows"]:
            at = _seconds(row["ended"])
            if at is not None:
                ended[row["source"]] = max(at, ended.get(row["source"], at))
        now = time.time()
        with self._lock:
            if runs["docker_available"]:
                gone = {source for run, source in self._alive.items() if run not in alive}
                self._alive = alive
            else:
                # The runs started in a terminal are not listed: one that is missing may still be alive.
                gone = set()
                self._alive = {**self._alive, **alive}
            if gone:
                self._changes += 1
            for key, (_, at) in list(self._answers.items()):
                verb, source = key[0], dict(key[1:]).get("name")
                # A run's end is written in whole seconds.
                over = verb in RUN_VERBS and (source in gone or (source in ended and ended[source] >= int(at)))
                old = verb == "source.progress" and source in alive.values() and now - at > PROGRESS_SECONDS
                if over or old:
                    del self._answers[key]


class Reader:
    """One request's way to ask: called as `ask(verb, fields=None, *limit)`, the function it wraps, and answering as it does. `fresh` asks every kept verb again; `ends(error)` says whether an error ends the session where this request reads (`code_ends` for a call with a time limit of its own): such an answer is neither kept nor taken from the store. `times` are the times of the kept verbs' answers it gave."""

    def __init__(self, kept, ask, *, fresh=False, ends=session_ends):
        self._kept, self._ask, self._fresh, self._ends = kept, ask, fresh, ends
        self.times = []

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
        if found is not None and not self._fresh and not _is_ending(found[0], ends):
            self.times.append(found[1])
            return found[0]
        at = time.time()
        answer = self._ask(verb, fields, *limit)
        self.times.append(at)
        if not _is_ending(answer, ends) and not (answer[0] == "error" and getattr(answer[1], "code", None) == "busy"):
            self._kept.keep(key, answer, at, changes)
        return answer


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


def stamp(request, times):
    """What a page's head says of its figures (`_stamp.html`): `at`, the oldest of `times`, and `href`, the page's own address with `fresh=1`."""
    query = [(key, value) for key, value in request.query_params.multi_items() if key != "fresh"] + [("fresh", "1")]
    return {"at": min(times), "href": f"{request.url.path}?{urllib.parse.urlencode(query)}"}
