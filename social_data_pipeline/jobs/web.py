"""Web UI routes: Pending / Running / History + approve/reject/kill actions."""

from __future__ import annotations

import logging
import time
from pathlib import Path

import os
import shutil
import stat
import threading

import sqlparse
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from fastapi.templating import Jinja2Templates

from . import auth
from .auto_accept import AutoAcceptStore
from .config import JobsConfig
from .runner import Runner
from .store import Store


log = logging.getLogger(__name__)


TEMPLATES_DIR = Path(__file__).parent / "templates"


def build_router(
    cfg: JobsConfig,
    store: Store,
    runner: Runner,
    auto_accept: AutoAcceptStore,
) -> APIRouter:
    templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    templates.env.globals["relative_time"] = _relative_time
    templates.env.globals["absolute_time"] = _absolute_time
    templates.env.globals["duration"] = _duration
    templates.env.globals["human_bytes"] = _human_bytes
    templates.env.globals["sql_preview"] = _sql_preview
    templates.env.globals["format_sql"] = _format_sql
    templates.env.globals["job_body"] = _job_body
    templates.env.globals["job_body_lang"] = _job_body_lang
    templates.env.globals["host_path"] = _make_host_path_translator(cfg)
    templates.env.globals["auth_enabled"] = cfg.auth_enabled
    templates.env.globals["disk_stat"] = lambda: _disk_stat(cfg)

    require_auth = auth.require_auth_dep(cfg.auth_enabled)

    # Two routers: the public one serves /login, /logout, /static (mounted at
    # app level). The protected one gets require_auth applied at router level
    # so we don't have to thread it through every UI handler.
    router = APIRouter()
    protected = APIRouter(dependencies=[Depends(require_auth)])

    # --- Login / logout (always public) -----------------------------------

    @router.get("/login", response_class=HTMLResponse)
    async def login_page(request: Request, error: str | None = None):
        if not cfg.auth_enabled:
            return RedirectResponse(url="/pending", status_code=302)
        if auth.is_authenticated(request):
            return RedirectResponse(url="/pending", status_code=302)
        return templates.TemplateResponse(
            request=request,
            name="login.html",
            context={"error": error},
        )

    @router.post("/login")
    async def login_submit(request: Request, password: str = Form(default="")):
        if not cfg.auth_enabled:
            return RedirectResponse(url="/pending", status_code=303)
        if auth.check_password(password):
            resp = RedirectResponse(url="/pending", status_code=303)
            auth.set_auth_cookie(resp)
            log.info("login succeeded from %s", request.client.host if request.client else "?")
            return resp
        log.warning(
            "login failed from %s",
            request.client.host if request.client else "?",
        )
        return templates.TemplateResponse(
            request=request,
            name="login.html",
            context={"error": "Invalid password."},
            status_code=401,
        )

    @router.post("/logout")
    async def logout():
        resp = RedirectResponse(url="/login", status_code=303)
        auth.clear_auth_cookie(resp)
        return resp

    # --- Protected UI routes ----------------------------------------------

    def _counts() -> dict[str, int]:
        return {
            "pending": len(list(store.pending.glob("*.json"))),
            "approved": len(list(store.approved.glob("*.json"))),
            "running": len(list(store.running.glob("*.json"))),
        }

    @protected.get("/", response_class=HTMLResponse)
    async def root():
        return RedirectResponse(url="/pending", status_code=302)

    @protected.get("/pending", response_class=HTMLResponse)
    async def pending(request: Request):
        jobs = store.list_phase("pending")
        return templates.TemplateResponse(
            request=request,
            name="pending.html",
            context={
                "tab": "pending",
                "jobs": jobs,
                "counts": _counts(),
            },
        )

    @protected.get("/running", response_class=HTMLResponse)
    async def running(request: Request):
        return templates.TemplateResponse(
            request=request,
            name="running.html",
            context={
                "tab": "running",
                "running": store.list_phase("running"),
                "approved": store.list_phase("approved"),
                "now": time.time(),
                "counts": _counts(),
            },
        )

    @protected.get("/fragments/running", response_class=HTMLResponse)
    async def running_fragment(request: Request):
        return templates.TemplateResponse(
            request=request,
            name="_running_rows.html",
            context={
                "running": store.list_phase("running"),
                "approved": store.list_phase("approved"),
                "now": time.time(),
            },
        )

    @protected.get("/history", response_class=HTMLResponse)
    async def history(request: Request):
        jobs = store.iter_history(limit=cfg.history_retention)
        return templates.TemplateResponse(
            request=request,
            name="history.html",
            context={
                "tab": "history",
                "jobs": jobs,
                "retention": cfg.history_retention,
                "counts": _counts(),
            },
        )

    @protected.post("/actions/approve/{job_id}")
    async def approve(job_id: str):
        try:
            store.approve(job_id)
            log.info("approved %s via web UI", job_id)
        except KeyError:
            log.warning("approve: %s not pending", job_id)
        return RedirectResponse(url="/pending", status_code=303)

    @protected.post("/actions/reject/{job_id}")
    async def reject(job_id: str, reason: str = Form(default="")):
        try:
            store.reject(job_id, reason=(reason.strip() or None))
            log.info("rejected %s via web UI", job_id)
        except KeyError:
            log.warning("reject: %s not pending", job_id)
        return RedirectResponse(url="/pending", status_code=303)

    @protected.post("/actions/kill/{job_id}")
    async def kill(job_id: str):
        ok = runner.request_cancel(job_id)
        if not ok:
            log.warning("kill: %s not currently running", job_id)
        return RedirectResponse(url="/running", status_code=303)

    @protected.get("/actions/explain/{job_id}", response_class=HTMLResponse)
    async def explain(request: Request, job_id: str):
        try:
            plan = runner.explain(job_id)
            return templates.TemplateResponse(
                request=request,
                name="_explain_result.html",
                context={"plan": plan, "error": None},
            )
        except Exception as e:
            return templates.TemplateResponse(
                request=request,
                name="_explain_result.html",
                context={"plan": None, "error": f"{type(e).__name__}: {e}"},
            )

    @protected.get("/actions/download/{job_id}")
    async def download(job_id: str):
        located = store.find(job_id)
        if not located:
            raise HTTPException(status_code=404, detail="job not found")
        phase, job = located
        if phase != "history" or job.status != "done":
            raise HTTPException(status_code=404, detail="no result available")
        try:
            buf = _build_result_zip(store.job_result_dir(job_id), job.output_filename)
        except (FileNotFoundError, RuntimeError) as e:
            # The detail can name container paths: it goes to the log only.
            log.warning("download of %s refused: %s: %s", job_id, type(e).__name__, e)
            raise HTTPException(status_code=404, detail="result not available")

        def _iter():
            try:
                while True:
                    chunk = buf.read(64 * 1024)
                    if not chunk:
                        break
                    yield chunk
            finally:
                buf.close()

        filename = f"{job_id}.zip"
        return StreamingResponse(
            _iter(),
            media_type="application/zip",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    @protected.get("/actions/preview/{job_id}", response_class=HTMLResponse)
    async def preview(request: Request, job_id: str):
        located = store.find(job_id)
        if not located:
            return templates.TemplateResponse(
                request=request,
                name="_preview_result.html",
                context={"columns": None, "rows": None, "error": "job not found"},
            )
        phase, job = located
        if phase != "history" or job.status != "done":
            return templates.TemplateResponse(
                request=request,
                name="_preview_result.html",
                context={"columns": None, "rows": None, "error": "no result available"},
            )
        # The folder from the checked id, never the record's result_path, and no link followed. CSV and NDJSON through the door's preview; Parquet here, because the door previews only a Parquet file of at most 1 MiB.
        from . import door

        try:
            folder = store.job_result_dir(job_id)
            if isinstance(job.output_filename, str) and job.output_filename.lower().endswith(".parquet"):
                columns, rows = _preview_parquet_part(folder, job.output_filename, limit=20)
            else:
                found = door.preview(folder, job.output_filename)
                columns, rows = found["columns"], found["rows"][:20]
            return templates.TemplateResponse(
                request=request,
                name="_preview_result.html",
                context={"columns": columns, "rows": rows, "error": None},
            )
        except door._Refusal as refusal:
            return templates.TemplateResponse(
                request=request,
                name="_preview_result.html",
                context={"columns": None, "rows": None, "error": refusal.code.replace("_", " ")},
            )
        except Exception as e:
            # The detail can name container paths: it goes to the log only.
            log.warning("preview of %s failed: %s: %s", job_id, type(e).__name__, e)
            return templates.TemplateResponse(
                request=request,
                name="_preview_result.html",
                context={"columns": None, "rows": None, "error": "preview not available"},
            )

    # --- Auto-accept controls --------------------------------------------

    def _auto_accept_context(request: Request) -> dict:
        state = auto_accept.get_state()
        # Render rows for every configured target so the user sees a full
        # list, including ones never toggled before. Untouched targets
        # surface limit = max_limit so the slider renders at its top end
        # (and matches what set_target writes on first toggle).
        rows = []
        for t in cfg.targets.values():
            tstate = state.targets.get(t.name)
            rows.append({
                "name": t.name,
                "backend": t.backend,
                "database": t.database,
                "enabled": bool(tstate.enabled) if tstate else False,
                "limit": int(tstate.limit) if tstate else auto_accept.max_limit,
            })
        enabled_count = sum(1 for r in rows if r["enabled"])
        return {
            "request": request,
            "max_limit": auto_accept.max_limit,
            "rows": rows,
            "enabled_count": enabled_count,
            "total_targets": len(rows),
        }

    @protected.get("/fragments/auto_accept", response_class=HTMLResponse)
    async def auto_accept_fragment(request: Request):
        return templates.TemplateResponse(
            request=request,
            name="_auto_accept.html",
            context=_auto_accept_context(request),
        )

    @protected.post("/actions/auto_accept/target/{name}", response_class=HTMLResponse)
    async def auto_accept_target(request: Request, name: str):
        if name not in cfg.targets:
            raise HTTPException(status_code=404, detail=f"unknown target: {name}")
        form = await request.form()
        enabled_bool, limit = _parse_auto_accept_form(form)
        auto_accept.set_target(name, enabled=enabled_bool, limit=limit)
        log.info(
            "auto-accept target %s set: enabled=%s limit=%s",
            name, enabled_bool, limit,
        )
        return templates.TemplateResponse(
            request=request,
            name="_auto_accept.html",
            context=_auto_accept_context(request),
        )

    router.include_router(protected)
    return router


def _parse_auto_accept_form(form) -> tuple[bool | None, int | None]:
    """Parse the auto-accept POST body into ``(enabled, limit)``.

    Reads via multidict membership rather than ``Form(default=None)``:
    Pydantic v2 collapses ``enabled=`` (present with empty value) back
    to None, which is indistinguishable from "field absent". We need
    the distinction — empty value means "switch off", absent means
    "no change". A missing or non-numeric ``limit`` returns None
    (no change) rather than raising — a stale tab posting garbage
    shouldn't 500.
    """
    enabled: bool | None = None
    if "enabled" in form:
        enabled = bool(form["enabled"])  # "" → False, "on" → True
    limit: int | None = None
    if "limit" in form:
        try:
            limit = int(form["limit"])
        except (TypeError, ValueError):
            limit = None
    return enabled, limit


# ----------------------------------------------------------------------------
# Formatting helpers (registered as Jinja globals).


def _relative_time(ts: float | None) -> str:
    if not ts:
        return "—"
    delta = max(0.0, time.time() - ts)
    return _duration(delta) + " ago"


def _absolute_time(ts: float | None) -> str:
    if not ts:
        return "—"
    lt = time.localtime(ts)
    return time.strftime("%Y-%m-%d %H:%M:%S", lt)


def _duration(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    seconds = max(0.0, float(seconds))
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        m, s = divmod(int(seconds), 60)
        return f"{m}m {s}s"
    if seconds < 86400:
        h, rem = divmod(int(seconds), 3600)
        m = rem // 60
        return f"{h}h {m}m"
    d, rem = divmod(int(seconds), 86400)
    h = rem // 3600
    return f"{d}d {h}h"


def _human_bytes(n: int | None) -> str:
    if n is None:
        return "—"
    n = int(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if n < 1024 or unit == "TiB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{n} B"
        n /= 1024
    return f"{n:.1f} TiB"


def _sql_preview(sql: str, width: int = 90) -> str:
    flat = " ".join(sql.split())
    if len(flat) <= width:
        return flat
    return flat[: width - 1] + "…"


def _format_sql(sql: str | None) -> str:
    if not sql:
        return ""
    try:
        return sqlparse.format(
            sql,
            reindent=True,
            keyword_case="upper",
            use_space_around_operators=True,
        )
    except Exception:
        return sql


def _job_body(job) -> str:
    """Body text shown in the expanded SQL/pipeline panel.

    For PG/SR this pretty-prints the SQL. For Mongo jobs, the stored
    payload is already JSON; return it as-is so Prism's language-json
    picks it up without sqlparse mangling JSON punctuation.
    """
    if getattr(job, "backend", None) == "mongodb":
        return job.sql or ""
    return _format_sql(job.sql)


def _job_body_lang(job) -> str:
    return "language-json" if getattr(job, "backend", None) == "mongodb" else "language-sql"


def _open_scanned_parts(folder: Path, output_filename: str):
    """(folder descriptor, [(name, size, (device, inode))]) of a finished job's result parts: the folder opened once without following a link and listed once by the assistant's results helpers (the output file and its numbered parts, regular files only, looked at without following a link). Raises FileNotFoundError or RuntimeError; the caller closes the descriptor."""
    from .assistant import _NotFound, _Unavailable, _open_folder, _scan

    try:
        folder_fd = _open_folder(folder, output_filename)
    except _NotFound:
        raise FileNotFoundError(f"result folder missing: {folder}") from None
    except _Unavailable:
        raise RuntimeError(f"result parts could not be read in {folder}") from None
    try:
        parts = _scan(folder_fd, output_filename)
    except (_NotFound, _Unavailable):
        os.close(folder_fd)
        raise RuntimeError(f"result parts could not be read in {folder}") from None
    if not parts:
        os.close(folder_fd)
        raise RuntimeError(f"no result parts in {folder}")
    return folder_fd, parts


def _open_scanned_part(folder_fd: int, name: str, identity: tuple[int, int]) -> int:
    """Descriptor of the listed part `name`, opened relative to `folder_fd` without following a link and without waiting; RuntimeError unless it is the regular file that was listed. The caller closes it."""
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=folder_fd)
    except OSError:
        raise RuntimeError(f"result part {name} could not be read") from None
    try:
        info = os.fstat(fd)
    except OSError:
        os.close(fd)
        raise RuntimeError(f"result part {name} could not be read") from None
    if not stat.S_ISREG(info.st_mode) or (info.st_dev, info.st_ino) != identity:
        os.close(fd)
        raise RuntimeError(f"result part {name} changed while it was read")
    return fd


# The longest Parquet footer (file metadata) the page's preview lets pyarrow read.
PARQUET_FOOTER_MAX = 16 * 1024 * 1024


def _preview_parquet_part(folder: Path, output_filename: str, limit: int = 20) -> tuple[list, list]:
    """(columns, rows) of a Parquet result's first part: at most `limit` rows of at most the door's PREVIEW_COLUMNS columns, read from the first row group only. Only the folder and that part are opened, neither through a link.

    What is checked, against what the file itself declares: the `PAR1` magic at its end; a footer length of at most PARQUET_FOOTER_MAX; in the first row group, no chunk with a negative size or offset, none claiming more compressed bytes than the file holds, and the selected columns' chunks together at most the door's PARQUET_ROW_GROUP_MAX compressed bytes. A failed check raises RuntimeError. These checks do not bound the read of a crafted file (pyarrow reads the footer again itself, and compressed sizes say nothing about what a page decompresses to)."""
    import pyarrow.parquet as pq

    from . import door

    folder_fd, parts = _open_scanned_parts(folder, output_filename)
    try:
        name, _size, identity = parts[0]
        fd = _open_scanned_part(folder_fd, name, identity)
    finally:
        os.close(folder_fd)
    try:
        src = os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise
    with src:
        # The footer is written by whoever wrote the file: its declared length is checked before pyarrow reads it.
        size = os.fstat(src.fileno()).st_size
        tail = os.pread(src.fileno(), 8, size - 8) if size >= 12 else b""
        if len(tail) != 8 or tail[4:] != b"PAR1":
            raise RuntimeError("not a Parquet file")
        if int.from_bytes(tail[:4], "little") > PARQUET_FOOTER_MAX:
            raise RuntimeError("the Parquet footer is too large to preview")
        parquet = pq.ParquetFile(src)
        names = list(parquet.schema_arrow.names)[: door.PREVIEW_COLUMNS]
        columns = [door._cell(column) for column in names]
        if parquet.metadata.num_row_groups == 0:
            return columns, []
        group = parquet.metadata.row_group(0)
        selected = 0
        for index in range(group.num_columns):
            chunk = group.column(index)
            if chunk.total_compressed_size < 0 or chunk.file_offset < 0 or chunk.data_page_offset < 0:
                raise RuntimeError("the first row group declares a negative size or offset")
            if chunk.total_compressed_size > size:
                raise RuntimeError("the first row group claims more bytes than the file holds")
            path = chunk.path_in_schema
            # A leaf belongs to a selected column when its path is that column's name or begins with it (a name holding a dot can only count a leaf too many).
            if any(path == column or path.startswith(column + ".") for column in names):
                selected += chunk.total_compressed_size
        if selected > door.PARQUET_ROW_GROUP_MAX:
            raise RuntimeError("the first row group is too large to preview")
        batch = next(parquet.iter_batches(batch_size=limit, row_groups=[0], columns=names), None)
        if batch is None:
            return columns, []
        table = batch.to_pydict()
        count = min(limit, batch.num_rows)
        return columns, [[door._cell(table[column][index]) for column in names] for index in range(count)]


def _build_result_zip(folder: Path, output_filename: str):
    """Zip the parts of a finished job's result (the output file and its numbered parts, regular files only; the folder opened and listed once, each part opened relative to it, nothing through a link) into a SpooledTemporaryFile and return it positioned at offset 0.

    ZIP_STORED: parquet is already compressed and deflate would burn CPU for
    almost no win. CSV/NDJSON pay a small size cost in exchange for streaming
    being I/O-bound. Spools to disk past 10 MiB so result folders larger than
    RAM still work.

    Caller owns the returned file and must close it.
    """
    import tempfile
    import zipfile

    folder_fd, parts = _open_scanned_parts(folder, output_filename)
    buf = tempfile.SpooledTemporaryFile(max_size=10 * 1024 * 1024)
    try:
        with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_STORED) as zf:
            for name, listed_size, identity in parts:
                with os.fdopen(_open_scanned_part(folder_fd, name, identity), "rb") as src:
                    stamp = max(time.localtime(os.fstat(src.fileno()).st_mtime)[:6], (1980, 1, 1, 0, 0, 0))
                    with zf.open(zipfile.ZipInfo(name, date_time=stamp), "w", force_zip64=True) as out:
                        # At most the size the part was listed with: a part that grows is cut there.
                        left = listed_size
                        while left > 0:
                            chunk = src.read(min(1024 * 1024, left))
                            if not chunk:
                                break
                            out.write(chunk)
                            left -= len(chunk)
    except OSError:
        buf.close()
        raise RuntimeError(f"result parts could not be read in {folder}") from None
    except BaseException:
        buf.close()
        raise
    finally:
        os.close(folder_fd)
    buf.seek(0)
    return buf


_DISK_CACHE_TTL_SECONDS = 10.0
_disk_cache: dict = {"ts": 0.0, "value": None}
_disk_cache_lock = threading.Lock()


def _disk_stat(cfg: JobsConfig) -> dict | None:
    """Return ``{"results_bytes": int, "free_bytes": int}`` for the results
    folder: bytes taken by existing job outputs and bytes free on the
    filesystem that holds them.

    Cached for ~10s so the scan cost doesn't bite the Running tab's 2s
    poll even when many job folders are present.
    """
    now = time.time()
    with _disk_cache_lock:
        if _disk_cache["value"] is not None and now - _disk_cache["ts"] < _DISK_CACHE_TTL_SECONDS:
            return _disk_cache["value"]

    try:
        usage = shutil.disk_usage(str(cfg.result_root))
    except OSError:
        return None

    results_bytes = _sum_tree_bytes(cfg.result_root)
    value = {"results_bytes": results_bytes, "free_bytes": usage.free}

    with _disk_cache_lock:
        _disk_cache["ts"] = now
        _disk_cache["value"] = value
    return value


def _sum_tree_bytes(root) -> int:
    """Sum file sizes under ``root``. Fast in the common layout
    (<job_id>/<file> two levels deep); safe-ish against concurrent writes
    via per-file try/except on stat."""
    total = 0
    try:
        it = os.scandir(root)
    except OSError:
        return 0
    with it:
        for entry in it:
            try:
                if entry.is_file(follow_symlinks=False):
                    total += entry.stat(follow_symlinks=False).st_size
                elif entry.is_dir(follow_symlinks=False):
                    total += _sum_tree_bytes(entry.path)
            except OSError:
                continue
    return total


def _make_host_path_translator(cfg: JobsConfig):
    """Return a Jinja helper that maps container paths (as stored in job
    records) to the equivalent host path the user can open directly."""
    container_root = str(cfg.result_root).rstrip("/")
    host_root = (cfg.host_result_root or container_root).rstrip("/")

    def host_path(p: str | None) -> str:
        if not p:
            return ""
        if p.startswith(container_root):
            return host_root + p[len(container_root):]
        return p

    return host_path
