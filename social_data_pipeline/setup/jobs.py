"""Query scheduler (jobs) configuration for Social Data Pipeline.

Interactive setup-jobs questionnaire. Writes:
- config/jobs/config.local.yaml (user overrides; config.yaml is the default template)
- .env additions (JOBS_PORT, JOBS_RESULT_ROOT)
- docker-compose.override.yml additions (/jobs_export mount on postgres/starrocks)
- config/starrocks/fe.local.conf (enable_outfile_to_local=true, if SR target)
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

try:
    import yaml
except ImportError:
    print("Error: PyYAML is required. Install with: pip install pyyaml")
    sys.exit(1)

from social_data_pipeline.setup.utils import (
    ROOT,
    CONFIG_DIR,
    ask,
    ask_bool,
    ask_int,
    load_db_setup,
    load_env,
    section_header,
    update_env_file,
    write_files,
    written_path,
)


JOBS_EXPORT_CONTAINER_PATH = "/jobs_export"
DEFAULT_RESULT_ROOT = "./data/jobs/results"
RESULT_ROOT_REFUSED = "the results folder must not start with '-', end or start with white space, or hold ':', '$', '#', a quote or a backslash (it goes into .env and into a mount of docker-compose.override.yml)"
RESULT_ROOT_BAD = (":", "$", "#", '"', "'", "`", "\\")
RESULT_ROOT_HOLDS_JOBS = "the results folder must not be data/jobs, a folder that holds it, or inside data/jobs/control: the scheduler keeps its control socket closed then (the database servers can write into the results folder), and the Queue window does not work"


def checked_result_root(path):
    """The results folder as the files take it, a relative one written with its leading `./` (a compose mount source without it is the name of a volume, not a folder). Raises ValueError when it starts with '-', has white space at an end or holds a character that breaks .env or a compose mount, and when it is data/jobs, a folder that holds it or a folder inside data/jobs/control (the scheduler's own rule for its control socket, jobs/door.py, by resolved path)."""
    if path.startswith("-") or path != path.strip() or any(character in path for character in RESULT_ROOT_BAD):
        raise ValueError(RESULT_ROOT_REFUSED)
    root_text = written_path(path)
    results_real = os.path.realpath(root_text if root_text.startswith("/") else ROOT / root_text)
    jobs_real = os.path.realpath(ROOT / "data" / "jobs")
    if os.path.commonpath([results_real, jobs_real]) == results_real or os.path.commonpath([results_real, os.path.join(jobs_real, "control")]) == os.path.join(jobs_real, "control"):
        raise ValueError(RESULT_ROOT_HOLDS_JOBS)
    return root_text


# ============================================================================
# Load existing

def _load_existing_jobs_config() -> dict:
    """Read the user's local config (config.local.yaml) for re-run
    defaults. The committed config.yaml is the default template and is
    not re-read here — the runtime loader merges them at start time."""
    jobs_local = CONFIG_DIR / "jobs" / "config.local.yaml"
    if not jobs_local.exists():
        return {}
    try:
        return yaml.safe_load(jobs_local.read_text()) or {}
    except (OSError, yaml.YAMLError):
        return {}


def _existing_targets_for(existing: dict, backend: str) -> dict:
    targets = (existing.get("targets") or {})
    return {name: spec for name, spec in targets.items()
            if (spec or {}).get("backend") == backend}


# ============================================================================
# Questionnaire

def _ask_target_name(default_name, targets, tag):
    """Ask a target's name until it is not the name of a target already added: the targets are one map by name, so a repeated name would drop the earlier one."""
    while True:
        name = ask(
            "  Target label (agents pass this as target=<name>)",
            default_name,
            tag=tag,
        ).strip()
        if name not in targets:
            return name
        print(f"    Refused: '{name}' has the name of another target.")


def run_questionnaire(db_setup: dict) -> dict:
    existing = _load_existing_jobs_config()
    databases = set(db_setup.get("databases", []))
    eligible = databases & {"postgres", "starrocks", "mongo"}
    if not eligible:
        print("  Error: jobs scheduler requires postgres, starrocks, or mongo configured.")
        print("  Run `python sdp.py db setup` first.\n")
        sys.exit(1)

    section_header("Query Scheduler Configuration")
    print(f"  Eligible database backends: {', '.join(sorted(eligible))}")
    print()

    settings: dict = {}
    settings["port"] = ask_int(
        "Web UI / MCP port", existing.get("port", 8050), tag="jobs_port"
    )
    while True:
        try:
            settings["result_root"] = checked_result_root(
                ask(
                    "Result root path (folder where job result files land)",
                    existing.get("result_root") or DEFAULT_RESULT_ROOT,
                    tag="jobs_result_root",
                ).strip()
                or DEFAULT_RESULT_ROOT
            )
            break
        except ValueError as refused:
            print(f"    Refused: {refused}.")
    settings["max_concurrent"] = ask_int(
        "Max concurrent running jobs",
        existing.get("max_concurrent", 20),
        tag="jobs_max_concurrent",
    )
    settings["history_retention"] = ask_int(
        "History retention (keep last N jobs in UI)",
        existing.get("history_retention", 500),
        tag="jobs_history_retention",
    )

    targets: dict[str, dict] = {}

    print()
    print("  A 'target' is a named connection profile. Agents reference it")
    print("  when submitting queries, e.g. submit_postgres_query(target='reddit_pg', ...).")
    print("  One target = one database on one backend. You can configure several.")
    print()

    env = load_env()
    pg_db_default = env.get("DB_NAME") or "datasets"

    if "postgres" in eligible:
        existing_pg = _existing_targets_for(existing, "postgres")
        default_name = next(iter(existing_pg), "pg_main")
        want_pg = ask_bool(
            "Add a PostgreSQL target?",
            bool(existing_pg) or True,
            tag="jobs_pg_target_enable",
        )
        if want_pg:
            name = _ask_target_name(default_name, targets, "jobs_pg_target_name")
            db_default = (
                (existing.get("targets") or {}).get(name, {}).get("database")
                or pg_db_default
            )
            database = ask(
                "  PostgreSQL database this target connects to",
                db_default,
                tag="jobs_pg_target_db",
            ).strip()
            targets[name] = {"backend": "postgres", "database": database}

    if "starrocks" in eligible:
        existing_sr = _existing_targets_for(existing, "starrocks")
        default_name = next(iter(existing_sr), "sr_main")
        want_sr = ask_bool(
            "Add a StarRocks target?",
            bool(existing_sr) or True,
            tag="jobs_sr_target_enable",
        )
        if want_sr:
            name = _ask_target_name(default_name, targets, "jobs_sr_target_name")
            # No default database on SR targets: agents must fully-qualify
            # every table reference (e.g. `reddit.comments`). Keeps queries
            # explicit about which database they hit and avoids coupling
            # the target to a single source.
            targets[name] = {"backend": "starrocks", "database": ""}

    if "mongo" in eligible:
        existing_mg = _existing_targets_for(existing, "mongodb")
        default_name = next(iter(existing_mg), "mongo_main")
        want_mg = ask_bool(
            "Add a MongoDB target?",
            bool(existing_mg) or True,
            tag="jobs_mg_target_enable",
        )
        if want_mg:
            name = _ask_target_name(default_name, targets, "jobs_mg_target_name")
            # No default database — agents always pass `database=` to
            # submit_mongo_query, discovering candidates via
            # list_mongo_databases(target). Matches the SR pattern of
            # "target = node, scope chosen per query".
            targets[name] = {"backend": "mongodb", "database": ""}

    if not targets:
        print("\n  Error: at least one target must be configured.\n")
        sys.exit(1)

    backends_seen = sorted({t["backend"] for t in targets.values()})

    # Per-backend default timeouts. Only prompt for backends that have at
    # least one target configured. PG/Mongo allow 0 (no limit); SR rejects 0
    # and caps at 72 hours.
    print()
    print("  Default query timeout per backend (applied at execution time).")
    print()

    timeouts: dict[str, int] = {}

    if "postgres" in backends_seen:
        pg_hours = ask_int(
            "Default PostgreSQL query timeout (hours, 0 = no limit)",
            _existing_timeout_seconds(existing, "postgres", 0) // 3600,
            tag="jobs_pg_timeout_hours",
        )
        timeouts["postgres"] = max(0, int(pg_hours)) * 3600

    if "starrocks" in backends_seen:
        sr_default = (_existing_timeout_seconds(existing, "starrocks", 72 * 3600) // 3600) or 72
        sr_default = max(1, min(sr_default, 72))
        while True:
            sr_hours = ask_int(
                "Default StarRocks query timeout (hours, max 72 — StarRocks limit)",
                sr_default,
                tag="jobs_sr_timeout_hours",
            )
            if 1 <= sr_hours <= 72:
                break
            print(
                f"    Error: SR timeout must be between 1 and 72 hours "
                f"(StarRocks caps query_timeout at 72h). Got {sr_hours}."
            )
            sr_default = 72
        timeouts["starrocks"] = int(sr_hours) * 3600

    if "mongodb" in backends_seen:
        mg_hours = ask_int(
            "Default MongoDB query timeout (hours, 0 = no limit)",
            _existing_timeout_seconds(existing, "mongodb", 0) // 3600,
            tag="jobs_mg_timeout_hours",
        )
        timeouts["mongodb"] = max(0, int(mg_hours)) * 3600

    settings["default_timeouts"] = timeouts

    # Optional web UI password gate. Off by default. When on, the jobs
    # container compares login attempts against the DB admin password in
    # its process env (`sdp db start` prompts for it and passes it through).
    print()
    print("  The web UI is open by default — anyone reaching the jobs port")
    print("  can approve/reject/kill queries. Enable to require the DB admin")
    print("  password (same one used by `sdp db setup`) before the UI is")
    print("  reachable.")
    settings["auth_enabled"] = ask_bool(
        "Require admin password for web UI access?",
        bool(existing.get("auth", False)),
        tag="jobs_ui_auth_enable",
    )
    if settings["auth_enabled"]:
        db_setup_local = db_setup or {}
        any_db_auth = (
            db_setup_local.get("postgres_auth")
            or db_setup_local.get("mongo_auth")
            or db_setup_local.get("starrocks_auth")
        )
        if not any_db_auth:
            print()
            print("    Warning: no database has authentication enabled. The")
            print("    jobs container will refuse to start with UI auth on")
            print("    unless `sdp db setup` enables auth on at least one DB,")
            print("    so the admin password can flow into the container at")
            print("    `sdp db start` time.")

    settings["targets"] = targets
    settings["_backends"] = backends_seen
    return settings


def _existing_timeout_seconds(existing: dict, backend: str, fallback: int) -> int:
    """Default shown in the setup prompt.

    If the user already ran setup with per-backend values, reuse them.
    Otherwise return the per-backend fallback (0 for PG/Mongo = no limit,
    SR max for StarRocks) — we intentionally do NOT inherit from the
    legacy ``default_timeout_seconds`` single-value field here so that
    first runs default to the best value for each backend rather than
    the historical cap.
    """
    timeouts = existing.get("default_timeouts") or {}
    if isinstance(timeouts, dict) and backend in timeouts:
        try:
            return int(timeouts[backend])
        except (TypeError, ValueError):
            pass
    return fallback


# ============================================================================
# Config generators

def generate_jobs_yaml(settings: dict) -> str:
    out = {
        "port": settings["port"],
        "result_root": settings["result_root"],
        "max_concurrent": settings["max_concurrent"],
        "default_timeouts": settings["default_timeouts"],
        "history_retention": settings["history_retention"],
        "auth": bool(settings.get("auth_enabled", False)),
        "targets": settings["targets"],
    }
    return yaml.dump(out, default_flow_style=False, sort_keys=False)


def compute_override_update(settings: dict) -> tuple[str, list[str]]:
    """Produce the new docker-compose.override.yml content + list of services
    touched. Does not write anything."""
    override_path = ROOT / "docker-compose.override.yml"
    mount = f"{settings['result_root']}:{JOBS_EXPORT_CONTAINER_PATH}:rw"
    services_touched: list[str] = []

    data: dict = {}
    if override_path.exists():
        try:
            data = yaml.safe_load(override_path.read_text())
        except yaml.YAMLError:
            data = {}
    # A part that is not a mapping is read as empty, as unreadable YAML is.
    if not isinstance(data, dict):
        data = {}
    if not isinstance(data.get("services"), dict):
        data["services"] = {}
    for svc in ("postgres", "starrocks"):
        if svc in data["services"] and not isinstance(data["services"][svc], dict):
            del data["services"][svc]

    # Only postgres/starrocks need the /jobs_export mount — those backends
    # write files server-side. Mongo writes from the runner, so no mount is
    # added on the mongo service.
    svc_map = {"postgres": "postgres", "starrocks": "starrocks"}
    for backend in settings["_backends"]:
        svc = svc_map.get(backend)
        if not svc:
            continue
        services_touched.append(svc)
        svc_block = data["services"].setdefault(svc, {})
        current = svc_block.get("volumes")
        volumes = [
            v for v in (current if isinstance(current, list) else [])
            if f":{JOBS_EXPORT_CONTAINER_PATH}" not in str(v)
        ]
        volumes.append(mount)
        svc_block["volumes"] = volumes

    # A server without a target here keeps no stale results mount; a block left empty goes.
    for svc in svc_map.values():
        if svc in services_touched or svc not in data["services"]:
            continue
        svc_block = data["services"][svc]
        volumes = svc_block.get("volumes") if isinstance(svc_block.get("volumes"), list) else []
        kept = [v for v in volumes if f":{JOBS_EXPORT_CONTAINER_PATH}" not in str(v)]
        if len(kept) == len(volumes):
            continue
        if kept:
            svc_block["volumes"] = kept
        else:
            svc_block.pop("volumes", None)
        if svc_block:
            data["services"][svc] = svc_block
        else:
            del data["services"][svc]

    header = (
        "# Auto-generated by sdp — volume mounts for database servers.\n"
        "# Setup mounts (tablespaces, SR storage, jobs export) + per-source\n"
        "# data mounts from sdp db start.\n"
        "\n"
    )
    body = yaml.dump(data, default_flow_style=False, sort_keys=False)
    return header + body, services_touched


def enable_starrocks_outfile_local() -> bool:
    """Ensure config/starrocks/fe.local.conf has enable_outfile_to_local=true."""
    fe_local = CONFIG_DIR / "starrocks" / "fe.local.conf"
    if not fe_local.exists():
        return False
    text = fe_local.read_text()
    lines = text.splitlines()
    found = False
    out_lines = []
    for line in lines:
        stripped = line.lstrip().lstrip("#").lstrip()
        if stripped.startswith("enable_outfile_to_local"):
            out_lines.append("enable_outfile_to_local = true")
            found = True
        else:
            out_lines.append(line)
    if not found:
        if out_lines and out_lines[-1].strip() != "":
            out_lines.append("")
        out_lines.append("# Enabled by `sdp db setup-jobs` for local file export")
        out_lines.append("enable_outfile_to_local = true")
    new = "\n".join(out_lines).rstrip() + "\n"
    if new == text:
        return False
    fe_local.write_text(new)
    return True


# ============================================================================
# Summary + main

def print_summary(settings, files_to_write, services_with_mount, sr_fe_applicable):
    section_header("Jobs Scheduler Configuration Summary")
    print(f"  Port:             {settings['port']}")
    print(f"  Result root:      {settings['result_root']}")
    print(f"  Max concurrent:   {settings['max_concurrent']}")
    print(f"  History limit:    {settings['history_retention']}")
    print(f"  Web UI auth:      {'enabled (DB admin password)' if settings.get('auth_enabled') else 'disabled (UI is open)'}")
    print("  Timeouts:")
    for backend in ("postgres", "starrocks", "mongodb"):
        if backend in settings.get("default_timeouts", {}):
            secs = settings["default_timeouts"][backend]
            hours = secs // 3600
            label = f"{hours} hour(s)" if hours else "no limit"
            print(f"    {backend:9s}    {label}")
    print("  Targets:")
    for name, spec in settings["targets"].items():
        print(f"    - {name}: backend={spec['backend']} database={spec['database']}")
    print()
    print("  Files to write:")
    for path, _ in files_to_write:
        rel = path.relative_to(ROOT)
        print(f"    {rel}{' (exists, will backup)' if path.exists() else ''}")
    print("    .env (update)")
    print("    docker-compose.override.yml (merge /jobs_export mount, remove stale ones)")
    if sr_fe_applicable:
        print("    config/starrocks/fe.local.conf (enable_outfile_to_local=true)")
    if services_with_mount:
        print(f"\n  Services receiving /jobs_export mount: {', '.join(services_with_mount)}")
    print()


def main():
    print()
    print("  Social Data Pipeline - Query Scheduler Configuration")
    print("  ====================================================")
    print()
    print("  Configure the jobs scheduler: a queue for long-running and")
    print("  write-capable queries with a web UI for approval + history.")
    print("  Press Enter to accept defaults shown in [brackets].")
    print()

    db_setup = load_db_setup()
    if not db_setup or not db_setup.get("databases"):
        print("  Error: No databases configured. Run first: python sdp.py db setup")
        sys.exit(1)

    settings = run_questionnaire(db_setup)

    files_to_write = [(CONFIG_DIR / "jobs" / "config.local.yaml", generate_jobs_yaml(settings))]
    override_content, services_with_mount = compute_override_update(settings)
    sr_fe_applicable = (
        "starrocks" in settings["_backends"]
        and (CONFIG_DIR / "starrocks" / "fe.local.conf").exists()
    )

    print_summary(settings, files_to_write, services_with_mount, sr_fe_applicable)

    if not ask_bool("Write these files?", True, tag="jobs_write_files"):
        print("\n  Aborted. No files written.\n")
        sys.exit(0)

    print()
    write_files(files_to_write)

    update_env_file({
        "JOBS_PORT": str(settings["port"]),
        "JOBS_RESULT_ROOT": settings["result_root"],
    })
    print("  Updated:   .env")

    (ROOT / "docker-compose.override.yml").write_text(override_content)
    print("  Updated:   docker-compose.override.yml")

    if sr_fe_applicable and enable_starrocks_outfile_local():
        print("  Updated:   config/starrocks/fe.local.conf")

    result_root_path = settings["result_root"]
    result_root = (
        ROOT / result_root_path
        if not result_root_path.startswith("/")
        else Path(result_root_path)
    )
    result_root.mkdir(parents=True, exist_ok=True)
    print(f"  Ensured:   {result_root_path}/")

    (ROOT / "data" / "jobs").mkdir(parents=True, exist_ok=True)

    print()
    print("  Done! Jobs scheduler has been configured.")
    print()
    print("  Next steps:")
    print("    python sdp.py db stop    # stop DBs (if running — picks up new mounts)")
    print("    python sdp.py db start   # start DBs + MCPs + jobs (jobs image auto-built)")
    print()
    print(f"  Web UI:     http://localhost:{settings['port']}/")
    print(f"  MCP URL:    http://localhost:{settings['port']}/mcp")
    print()


if __name__ == "__main__":
    main()
