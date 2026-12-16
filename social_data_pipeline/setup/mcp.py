"""MCP server configuration for Social Data Pipeline.

Configures MCP (Model Context Protocol) servers for PostgreSQL, MongoDB, and StarRocks.
Generates config/db/mcp.yaml and updates .env with MCP port/access settings.

Requires databases to be configured first via `sdp db setup`.
"""

import sys
from pathlib import Path

try:
    import yaml
except ImportError:
    print("Error: PyYAML is required. Install with: pip install pyyaml")
    sys.exit(1)

from social_data_pipeline.setup.utils import (
    ROOT, CONFIG_DIR,
    ask_int, ask_bool,
    section_header, write_files, update_env_file, load_db_setup,
)


# (db_name, auth flag in db_setup, ro-username flag in db_setup, env var, default).
# Single source of truth for "where does each DB's .ro_credentials live."
_RO_CRED_LOOKUP = (
    ("postgres",  "postgres_auth",  "postgres_ro_username",  "PGDATA_PATH",      "./data/database/postgres"),
    ("mongo",     "mongo_auth",     "mongo_ro_username",     "MONGO_DATA_PATH",  "./data/database/mongo"),
    ("starrocks", "starrocks_auth", "starrocks_ro_username", "STARROCKS_DATA_PATH", "./data/database/starrocks"),
)


def _missing_ro_cred_files(db_setup, env_vars):
    """Return [(db_name, expected_path), ...] for every auth+RO-user DB
    whose `.ro_credentials` file is absent on disk."""
    missing = []
    for db, auth_key, user_key, env_key, default in _RO_CRED_LOOKUP:
        if not db_setup.get(auth_key) or not db_setup.get(user_key):
            continue
        data_path_str = env_vars.get(env_key, default)
        data_path = Path(data_path_str)
        if not data_path.is_absolute():
            data_path = ROOT / data_path
        cred_file = data_path / ".ro_credentials"
        if not cred_file.exists():
            missing.append((db, str(cred_file)))
    return missing


# ============================================================================
# Load existing configuration
# ============================================================================

def _load_existing_mcp_config():
    """Load existing MCP configuration for use as defaults on re-run."""
    existing = {}
    mcp_path = CONFIG_DIR / "db" / "mcp.yaml"
    if mcp_path.exists():
        try:
            mc = yaml.safe_load(mcp_path.read_text()) or {}
            pg = mc.get("postgres", {})
            if pg.get("enabled") is not None:
                existing["postgres_mcp_enabled"] = pg["enabled"]
            if pg.get("port") is not None:
                existing["postgres_mcp_port"] = pg["port"]
            if pg.get("access_mode"):
                existing["postgres_mcp_access_mode"] = pg["access_mode"]
            mg = mc.get("mongo", {})
            if mg.get("enabled") is not None:
                existing["mongo_mcp_enabled"] = mg["enabled"]
            if mg.get("port") is not None:
                existing["mongo_mcp_port"] = mg["port"]
            if mg.get("read_only") is not None:
                existing["mongo_mcp_read_only"] = mg["read_only"]
            sr = mc.get("starrocks", {})
            if sr.get("enabled") is not None:
                existing["starrocks_mcp_enabled"] = sr["enabled"]
            if sr.get("port") is not None:
                existing["starrocks_mcp_port"] = sr["port"]
        except (OSError, yaml.YAMLError):
            pass
    return existing


# ============================================================================
# Interactive questionnaire
# ============================================================================

def run_questionnaire(db_setup):
    """Run the MCP configuration questionnaire. Returns settings dict."""
    existing = _load_existing_mcp_config()
    settings = {}
    databases = db_setup["databases"]

    section_header("MCP Server Selection")

    print(f"  Configured databases: {', '.join(databases)}")
    print()

    # ---- PostgreSQL MCP ----
    if "postgres" in databases:
        if ask_bool("Enable PostgreSQL MCP server?", existing.get("postgres_mcp_enabled", True), tag="mcp_pg_enable"):
            settings["postgres_mcp_enabled"] = True
            settings["postgres_mcp_port"] = ask_int("PostgreSQL MCP SSE port", existing.get("postgres_mcp_port", 8000), tag="mcp_pg_port")
            cur_write = existing.get("postgres_mcp_access_mode") == "unrestricted"
            write_access = ask_bool("Allow write access? (default: read-only)", cur_write, tag="mcp_pg_write_access")
            settings["postgres_mcp_access_mode"] = "unrestricted" if write_access else "restricted"
        else:
            settings["postgres_mcp_enabled"] = False

    # ---- MongoDB MCP ----
    if "mongo" in databases:
        if ask_bool("Enable MongoDB MCP server?", existing.get("mongo_mcp_enabled", True), tag="mcp_mongo_enable"):
            settings["mongo_mcp_enabled"] = True
            settings["mongo_mcp_port"] = ask_int("MongoDB MCP SSE port", existing.get("mongo_mcp_port", 3000), tag="mcp_mongo_port")
            cur_write = existing.get("mongo_mcp_read_only") is False
            write_access = ask_bool("Allow write access? (default: read-only)", cur_write, tag="mcp_mongo_write_access")
            settings["mongo_mcp_read_only"] = not write_access
        else:
            settings["mongo_mcp_enabled"] = False

    # ---- StarRocks MCP ----
    # Note: StarRocks MCP has no application-level read-only flag.
    # Read-only enforcement is database-level only (RO user's sdp_readonly role).
    if "starrocks" in databases:
        if ask_bool("Enable StarRocks MCP server?", existing.get("starrocks_mcp_enabled", True), tag="mcp_sr_enable"):
            settings["starrocks_mcp_enabled"] = True
            settings["starrocks_mcp_port"] = ask_int("StarRocks MCP port", existing.get("starrocks_mcp_port", 9000), tag="mcp_sr_port")
        else:
            settings["starrocks_mcp_enabled"] = False

    # Track auth status from db_setup for credential generation
    settings["postgres_auth"] = db_setup.get("postgres_auth", False)
    settings["mongo_auth"] = db_setup.get("mongo_auth", False)
    settings["starrocks_auth"] = db_setup.get("starrocks_auth", False)

    # Carry per-DB read-only usernames from db_setup (sourced from
    # config/db/<db>.yaml). The yaml is authoritative for the username;
    # .ro_credentials is the password store only.
    settings["postgres_ro_username"] = db_setup.get("postgres_ro_username")
    settings["mongo_ro_username"] = db_setup.get("mongo_ro_username")
    settings["starrocks_ro_username"] = db_setup.get("starrocks_ro_username")

    return settings


# ============================================================================
# Config generators
# ============================================================================

def _load_env_vars():
    """Load env vars from .env file."""
    env_path = ROOT / ".env"
    env_vars = {}
    if env_path.exists():
        for line in env_path.read_text().removesuffix("\n").split("\n"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, _, value = line.partition("=")
                env_vars[key.strip()] = value.strip()
    return env_vars


def generate_mcp_yaml(settings):
    """Generate config/db/mcp.yaml content."""
    config = {}

    if settings.get("postgres_mcp_enabled"):
        config["postgres"] = {
            "enabled": True,
            "port": settings["postgres_mcp_port"],
            "access_mode": settings["postgres_mcp_access_mode"],
        }
        if settings.get("postgres_auth") and settings.get("postgres_ro_username"):
            config["postgres"]["mcp_user"] = settings["postgres_ro_username"]

    if settings.get("mongo_mcp_enabled"):
        config["mongo"] = {
            "enabled": True,
            "port": settings["mongo_mcp_port"],
            "read_only": settings["mongo_mcp_read_only"],
        }
        if settings.get("mongo_auth") and settings.get("mongo_ro_username"):
            config["mongo"]["mcp_user"] = settings["mongo_ro_username"]

    if settings.get("starrocks_mcp_enabled"):
        config["starrocks"] = {
            "enabled": True,
            "port": settings["starrocks_mcp_port"],
        }
        if settings.get("starrocks_auth") and settings.get("starrocks_ro_username"):
            config["starrocks"]["mcp_user"] = settings["starrocks_ro_username"]

    return yaml.dump(config, default_flow_style=False, sort_keys=False)


# ============================================================================
# Summary
# ============================================================================

def print_summary(settings, files_to_write):
    """Print a summary of MCP settings and files to be written."""
    section_header("MCP Configuration Summary")

    if settings.get("postgres_mcp_enabled"):
        print("  PostgreSQL MCP:")
        print(f"    Port:        {settings['postgres_mcp_port']}")
        print(f"    Access:      {settings['postgres_mcp_access_mode']}")
        print(f"    Endpoint:    http://localhost:{settings['postgres_mcp_port']}/sse")
        print()

    if settings.get("mongo_mcp_enabled"):
        print("  MongoDB MCP:")
        print(f"    Port:        {settings['mongo_mcp_port']}")
        print(f"    Read-only:   {settings['mongo_mcp_read_only']}")
        print(f"    Endpoint:    http://localhost:{settings['mongo_mcp_port']}/mcp")
        print()

    if settings.get("starrocks_mcp_enabled"):
        print("  StarRocks MCP:")
        print(f"    Port:        {settings['starrocks_mcp_port']}")
        print(f"    Endpoint:    http://localhost:{settings['starrocks_mcp_port']}/mcp")
        print()

    if (not settings.get("postgres_mcp_enabled") and not settings.get("mongo_mcp_enabled")
            and not settings.get("starrocks_mcp_enabled")):
        print("  No MCP servers enabled.")
        print()
        return

    print("  Files to write:")
    for path, _ in files_to_write:
        rel = path.relative_to(ROOT)
        exists = path.exists()
        status = " (exists, will backup)" if exists else ""
        print(f"    {rel}{status}")
    print("    .env (update)")
    print()


# ============================================================================
# Main
# ============================================================================

def main():
    print()
    print("  Social Data Pipeline - MCP Server Configuration")
    print("  ===============================================")
    print()
    print("  Configure MCP servers for AI tool access to databases.")
    print("  Press Enter to accept defaults shown in [brackets].")
    print()

    # Check that databases are configured
    db_setup = load_db_setup()
    if not db_setup or not db_setup.get("databases"):
        print("  Error: No databases configured. Run first: python sdp.py db setup")
        sys.exit(1)

    # Check that RO usernames are present when auth is enabled. The username
    # lives in config/db/<db>.yaml (host-readable); the password lives in
    # .ro_credentials inside the DB data volume (host-owned, password-only).
    has_auth = db_setup.get("postgres_auth") or db_setup.get("mongo_auth") or db_setup.get("starrocks_auth")
    if has_auth:
        missing_users = []
        if db_setup.get("postgres_auth") and not db_setup.get("postgres_ro_username"):
            missing_users.append("PostgreSQL")
        if db_setup.get("mongo_auth") and not db_setup.get("mongo_ro_username"):
            missing_users.append("MongoDB")
        if db_setup.get("starrocks_auth") and not db_setup.get("starrocks_ro_username"):
            missing_users.append("StarRocks")
        if missing_users:
            print(f"  Error: No read-only user configured for: {', '.join(missing_users)}")
            print("  MCP servers require a read-only database user.")
            print("  Re-run: python sdp.py db setup  (enable authentication with a read-only user)")
            sys.exit(1)

        # MCP servers also require the RO password file to exist on disk —
        # without it the entrypoint scripts can't authenticate. Refuse to
        # write mcp.yaml that points at a missing credential file rather
        # than letting the operator hit a 401 at MCP boot.
        env_vars = _load_env_vars()
        missing_files = _missing_ro_cred_files(db_setup, env_vars)
        if missing_files:
            print("  Error: RO credential file(s) missing for enabled databases:")
            for db, path in missing_files:
                print(f"    - {db}: {path}")
            print()
            print("  MCP servers read these files at startup. Regenerate them with:")
            print("    python sdp.py db recover-password --regenerate-ro")
            sys.exit(1)

    settings = run_questionnaire(db_setup)

    # Check if anything was enabled
    if (not settings.get("postgres_mcp_enabled") and not settings.get("mongo_mcp_enabled")
            and not settings.get("starrocks_mcp_enabled")):
        print("\n  No MCP servers enabled. Nothing to write.\n")
        sys.exit(0)

    # Build file list
    files_to_write = [(CONFIG_DIR / "db" / "mcp.yaml", generate_mcp_yaml(settings))]

    # Summary and confirm
    print_summary(settings, files_to_write)

    if not ask_bool("Write these files?", True, tag="mcp_write_files"):
        print("\n  Aborted. No files written.\n")
        sys.exit(0)

    print()
    write_files(files_to_write)

    env_updates = {}
    if settings.get("postgres_mcp_enabled"):
        env_updates["POSTGRES_MCP_PORT"] = str(settings["postgres_mcp_port"])
        env_updates["POSTGRES_MCP_ACCESS_MODE"] = settings["postgres_mcp_access_mode"]
        if settings.get("postgres_auth") and settings.get("postgres_ro_username"):
            env_updates["POSTGRES_MCP_USER"] = settings["postgres_ro_username"]
    if settings.get("mongo_mcp_enabled"):
        env_updates["MONGO_MCP_PORT"] = str(settings["mongo_mcp_port"])
        env_updates["MONGO_MCP_READ_ONLY"] = str(settings["mongo_mcp_read_only"]).lower()
        if settings.get("mongo_auth") and settings.get("mongo_ro_username"):
            env_updates["MONGO_MCP_USER"] = settings["mongo_ro_username"]
    if settings.get("starrocks_mcp_enabled"):
        env_updates["STARROCKS_MCP_PORT"] = str(settings["starrocks_mcp_port"])
        if settings.get("starrocks_auth") and settings.get("starrocks_ro_username"):
            env_updates["STARROCKS_MCP_USER"] = settings["starrocks_ro_username"]

    if env_updates:
        update_env_file(env_updates)
        print("  Updated:   .env")

    print("\n  Done! MCP servers have been configured.")
    print("\n  Start databases with MCP servers:")
    print("    python sdp.py db start")

    # Print client configuration instructions
    print()
    section_header("MCP Client Configuration")
    print("  Add the following to your MCP client config (e.g. VS Code mcp.json,")
    print("  Cursor, Claude Desktop). Replace <host> with your server address.")
    print("  Exact config format varies between clients.")
    print()

    if settings.get("postgres_mcp_enabled"):
        pg_port = settings["postgres_mcp_port"]
        print("  PostgreSQL MCP (SSE):")
        print(f"    URL: http://<host>:{pg_port}/sse")
        print()

    if settings.get("mongo_mcp_enabled"):
        mongo_port = settings["mongo_mcp_port"]
        print("  MongoDB MCP (Streamable HTTP):")
        print(f"    URL: http://<host>:{mongo_port}/mcp")
        print()

    if settings.get("starrocks_mcp_enabled"):
        sr_port = settings["starrocks_mcp_port"]
        print("  StarRocks MCP (Streamable HTTP):")
        print(f"    URL: http://<host>:{sr_port}/mcp")
        print()

    export_path = _load_env_vars().get("DB_EXPORT_PATH")
    if export_path:
        print("  Export:")
        print(f"    Database containers mount {export_path} at /export (read-write).")
        print("    Use /export in SQL COPY or mongoexport to write results to the host.")
        print("    Example: COPY (SELECT * FROM table) TO '/export/results.csv' WITH CSV HEADER;")
        print()

    print("  Example VS Code mcp.json:")
    print()
    servers = {}
    if settings.get("postgres_mcp_enabled"):
        pg_port = settings["postgres_mcp_port"]
        servers["postgres"] = {
            "url": f"http://<host>:{pg_port}/sse",
            "type": "sse",
        }
    if settings.get("mongo_mcp_enabled"):
        mongo_port = settings["mongo_mcp_port"]
        servers["mongodb"] = {
            "url": f"http://<host>:{mongo_port}/mcp",
            "type": "http",
        }
    if settings.get("starrocks_mcp_enabled"):
        sr_port = settings["starrocks_mcp_port"]
        servers["starrocks"] = {
            "url": f"http://<host>:{sr_port}/mcp",
            "type": "http",
        }

    import json
    example = json.dumps({"servers": servers}, indent=4)
    for line in example.splitlines():
        print(f"    {line}")
    print()

    return settings
