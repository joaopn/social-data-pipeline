"""The background reader of the sources' figures: one thread that asks the broker for them, so that no page waits for the host's disks.

A source's figures (`overview.SOURCE_READS`) count the files of whole folder trees, which takes minutes on hard disks and network shares. `Reading.go_on` looks which sources of the kept list have a figure that is missing, out of date or older than a day (`kept.is_old`), and has them read in a daemon thread: one source after the other, one read after the other, so that it holds one of the broker's read places, each with the time limit of a page's read, which is above the broker's own, so that no read is given up while the broker still works on it. It asks through a `kept.Reader`, so any other figure is not asked again: to refresh is to mark the figures and to go on.

It reads with the token of the session that asked for it last, and stops when the broker has ended that session or cannot be reached: what it had not read stays missing or marked, and the next page goes on. Standard library and this package only.
"""

import threading

from social_data_pipeline.webui import kept, overview
from social_data_pipeline.webui.calls import session_ends


class Reading:
    """One reader for the application. `figures` is its `kept.Kept`, `ask(token, verb, fields)` asks the broker as `calls.call_broker` answers."""

    def __init__(self, figures, ask):
        self._figures, self._ask = figures, ask
        self._lock = threading.Lock()
        self._thread = None
        self._token = None
        # The sources of this reading by name: those to read, the one being read (and whether to look at it once more), those read.
        self._waiting = []
        self._now = None
        self._again = False
        self._done = set()
        self._failed = False

    def go_on(self, token):
        """Read what is missing, out of date or old of the sources in the kept list, with this session's token; nothing when there is nothing to read. A reading under way takes them into its list. The answers kept since the last time are saved."""
        self._figures.age()
        listed = self._figures.answer("source.list")
        block = overview.build_block("source.list", listed) if listed else {"ok": False}
        names = [row["name"] for row in block["rows"] if row["href"] and self._wanting(row["name"])] if block["ok"] else []
        self._figures.save()
        if names:
            self._start(names, token)

    def state(self):
        """{"reading", "done" (the sources read), "total" (the sources given), "failed" (whether a read of this reading, or of the last one, failed)}."""
        with self._lock:
            return {"reading": self._thread is not None, "done": len(self._done), "total": len(self._done) + len(self._waiting) + (self._now is not None), "failed": self._failed}

    def wait(self, seconds=10):
        """Wait until nothing is read, for a test; whether that came in time."""
        thread = self._thread
        if thread is not None:
            thread.join(seconds)
        return self._thread is None

    def _wanting(self, name):
        def entry(verb):
            return self._figures.find((verb, ("name", name)))[0]

        settings = entry("source.settings")
        return any(entry(verb) is None or entry(verb).outdated or kept.is_old(entry(verb)) for _, verb in overview.reads_of(name, settings and settings.answer))

    def _start(self, names, token):
        with self._lock:
            self._token = token
            if self._thread is None:
                self._done, self._failed = set(), False
            for name in names:
                if name == self._now:
                    self._again = True
                elif name not in self._waiting:
                    self._done.discard(name)
                    self._waiting.append(name)
            if self._thread is None:
                thread = threading.Thread(target=self._run, name="sdp-webui-reading", daemon=True)
                thread.start()
                self._thread = thread

    def _run(self):
        try:
            while self._next():
                ended = self._read(self._now)
                self._figures.save()
                with self._lock:
                    if ended is not None and ended == self._token:
                        return
                    # Asked for again while it was read, or read with the token of a session that ended: once more.
                    if self._again or ended is not None:
                        self._waiting.insert(0, self._now)
                    else:
                        self._done.add(self._now)
                    self._now = None
        finally:
            with self._lock:
                # Not when the reading was over in `_next`: another one can have begun since.
                if self._thread is threading.current_thread():
                    self._waiting, self._now, self._thread = [], None, None

    def _next(self):
        """Take the next source; False without one, and the reading is over in the same step, so that a source given later starts a new one."""
        with self._lock:
            self._now, self._again = (self._waiting.pop(0) if self._waiting else None), False
            if self._now is None:
                self._thread = None
            return self._now is not None

    def _read(self, name):
        """Read what a source needs; the token whose session ended the reading, or None."""
        ended = []

        def ask(verb, fields):
            if ended:
                return ended[0][1]
            token = self._token
            answer = self._ask(token, verb, fields)
            if answer[0] == "error" and session_ends(answer[1]):
                ended.append((token, answer))
            elif answer[0] == "error":
                self._failed = True
            return answer

        overview.read_source(name, kept.Reader(self._figures, ask, old_too=True))
        return ended[0][0] if ended else None
