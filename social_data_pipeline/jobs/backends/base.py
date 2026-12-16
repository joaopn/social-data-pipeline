"""Shared protocol + helpers for backend adapters."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Protocol

from ..store import Job


# Path inside PG / SR containers where the jobs results folder is bind-mounted.
# The host directory is <result_root>; the mount is added to the DB services
# via docker-compose.override.yml when setup-jobs runs.
JOBS_EXPORT_CONTAINER_PATH = "/jobs_export"


class BackendError(RuntimeError):
    """Backend rejected a submission or raised during execution."""


@dataclass
class ExecutionHandle:
    """Opaque reference to a running query. Persisted into running/<id>.json
    so the web UI's Kill button can read it and call cancel() from a separate
    HTTP handler thread."""

    backend_pid: int | None = None
    connection_id: int | None = None


@dataclass
class ExecutionResult:
    """Outcome metadata written to the job JSON after a successful execute()."""

    rows: int | None = None
    size_bytes: int | None = None
    result_path: str | None = None


HandleCallback = Callable[[ExecutionHandle], None]


class Backend(Protocol):
    name: str

    def validate(self, job: Job) -> None:
        """Raise BackendError with a clear message if the submission is malformed."""
        ...

    def execute(
        self,
        job: Job,
        timeout_seconds: int,
        on_handle: HandleCallback,
    ) -> ExecutionResult:
        """Blocks until the query completes. Calls ``on_handle(handle)`` once
        as soon as the connection exposes a PID / connection_id so the UI Kill
        path has something to target."""
        ...

    def cancel(self, handle: ExecutionHandle, job: "Job | None" = None) -> None:
        """Terminate a running query identified by the handle (plus the job
        for backends that need more context, like Mongo's comment-based
        lookup). Opens its own admin connection — must not share state with
        execute()."""
        ...


# ----------------------------------------------------------------------------
# Helpers shared by backends.


# The longest query text taken, in characters: the same value as the assistant endpoint's cap (`ASSISTANT_SQL_MAX` in mcp_tools.py), checked before any parsing.
SQL_MAX_CHARS = 1_000_000


def refuse_long_sql(sql: str) -> None:
    """Raise `BackendError` when the text is longer than `SQL_MAX_CHARS`."""
    if len(sql) > SQL_MAX_CHARS:
        raise BackendError(f"sql is longer than {SQL_MAX_CHARS:,} characters")


_FILENAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_ALLOWED_EXTS: frozenset[str] = frozenset({".parquet", ".csv"})


def validate_filename(name: str, allowed_exts: frozenset[str] = _ALLOWED_EXTS) -> str:
    """Reject paths, path traversal, and unknown extensions. Returns the ext."""
    if "/" in name or "\\" in name or name in ("", ".", ".."):
        raise BackendError(f"output_filename must be a basename (no slashes): {name!r}")
    if not _FILENAME_RE.match(name):
        raise BackendError(
            f"output_filename must match [A-Za-z0-9._-], 1-128 chars: {name!r}"
        )
    ext = Path(name).suffix.lower()
    if ext not in allowed_exts:
        raise BackendError(
            f"output_filename extension {ext!r} not supported (expected one of {sorted(allowed_exts)})"
        )
    return ext


def strip_trailing_semicolon(sql: str) -> str:
    """Strip outer whitespace and every trailing semicolon, in one scan from each end and one slice."""
    end = len(sql)
    while end and (sql[end - 1] == ";" or sql[end - 1].isspace()):
        end -= 1
    start = 0
    while start < end and sql[start].isspace():
        start += 1
    if start == end:
        raise BackendError("sql is empty")
    return sql[start:end]


def refuse_multiple_statements(sql: str) -> None:
    """Raise `BackendError` when the text, its trailing semicolons already stripped, holds a `;` anywhere. Both databases separate statements only with `;`, and no lexer here reads strings and comments exactly as they do, so a `;` inside a string or a comment counts too."""
    if ";" in sql:
        raise BackendError("one statement per job: no ';' except at the end (a ';' inside a string or a comment counts too; write it another way)")


def dir_size_bytes(path: Path) -> int:
    total = 0
    for p in path.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except FileNotFoundError:
                continue
    return total
