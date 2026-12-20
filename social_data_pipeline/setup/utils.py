"""Shared utilities for setup modules.

Provides hardware detection, interactive input helpers, state management,
and file I/O used across all configuration modules.
"""

import getpass
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

try:
    import yaml
except ImportError:
    print("Error: PyYAML is required. Install with: pip install pyyaml")
    sys.exit(1)

ROOT = Path(__file__).resolve().parent.parent.parent
CONFIG_DIR = ROOT / "config"


# ============================================================================
# Hardware detection
# ============================================================================

def detect_cpu_cores():
    """Return number of CPU cores, or None."""
    return os.cpu_count()


def detect_ram_gb():
    """Return total RAM in GB from /proc/meminfo, or None."""
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    kb = int(line.split()[1])
                    return round(kb / 1024 / 1024, 1)
    except (OSError, ValueError):
        pass
    return None


def detect_gpus():
    """Return list of dicts {index, name, vram_mb} via nvidia-smi, or empty list."""
    try:
        result = subprocess.run(
            ["nvidia-smi", "--query-gpu=index,name,memory.total",
             "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=10,
        )
        if result.returncode != 0:
            return []
        gpus = []
        for line in result.stdout.strip().splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) >= 3:
                gpus.append({
                    "index": int(parts[0]),
                    "name": parts[1],
                    "vram_mb": int(float(parts[2])),
                })
        return gpus
    except (FileNotFoundError, subprocess.TimeoutExpired, ValueError):
        return []


def detect_hardware():
    """Return dict with all detected hardware info."""
    hw = {
        "cpu_cores": detect_cpu_cores(),
        "ram_gb": detect_ram_gb(),
        "gpus": detect_gpus(),
    }
    return hw


# ============================================================================
# Input helpers
# ============================================================================

def _tag_prefix(tag):
    """Return '[tag] ' prefix when SDP_TAGGED_MODE is set, else ''."""
    if tag and os.environ.get('SDP_TAGGED_MODE'):
        return f"[{tag}] "
    return ""


def ask(prompt, default=None, tag=None):
    """Prompt with a default in brackets. Enter accepts default."""
    prefix = _tag_prefix(tag)
    if default is not None:
        text = f"  {prefix}{prompt} [{default}]: "
    else:
        text = f"  {prefix}{prompt}: "
    value = input(text).strip()
    if not value and default is not None:
        return str(default)
    return value


def ask_int(prompt, default=None, tag=None):
    """Prompt for an integer with default."""
    while True:
        value = ask(prompt, default, tag=tag)
        try:
            return int(value)
        except ValueError:
            print("    Please enter a valid integer.")


def ask_bool(prompt, default=True, tag=None):
    """Prompt for yes/no with default."""
    prefix = _tag_prefix(tag)
    default_str = "Y/n" if default else "y/N"
    text = f"  {prefix}{prompt} [{default_str}]: "
    value = input(text).strip().lower()
    if not value:
        return default
    return value in ("y", "yes", "true", "1")


def ask_choice(prompt, options, default=None, tag=None):
    """Numbered list selection. Returns selected value."""
    prefix = _tag_prefix(tag)
    print(f"  {prefix}{prompt}")
    for i, opt in enumerate(options, 1):
        marker = " (default)" if opt == default else ""
        print(f"    {i}) {opt}{marker}")
    while True:
        value = input(f"  Choice [{options.index(default) + 1 if default else ''}]: ").strip()
        if not value and default:
            return default
        try:
            idx = int(value)
            if 1 <= idx <= len(options):
                return options[idx - 1]
        except ValueError:
            if value in options:
                return value
        print(f"    Please enter 1-{len(options)}.")


def ask_multi_select(prompt, options, defaults=None, tag=None):
    """Numbered list with multi-select. Returns list of selected values."""
    if defaults is None:
        defaults = options[:]
    prefix = _tag_prefix(tag)
    print(f"  {prefix}{prompt}")
    for i, opt in enumerate(options, 1):
        marker = " *" if opt in defaults else ""
        print(f"    {i}) {opt}{marker}")
    default_indices = ",".join(str(options.index(d) + 1) for d in defaults)
    print("  (* = default)")
    value = input(f"  Select (comma-separated) [{default_indices}]: ").strip()
    if not value:
        return defaults[:]
    selected = []
    for part in value.split(","):
        part = part.strip()
        try:
            idx = int(part)
            if 1 <= idx <= len(options):
                selected.append(options[idx - 1])
        except ValueError:
            if part in options:
                selected.append(part)
    return selected if selected else defaults[:]


def ask_list(prompt, default=None, tag=None):
    """Prompt for a comma-separated list. Returns list of strings."""
    default_str = ", ".join(default) if default else ""
    value = ask(prompt, default_str, tag=tag)
    return [item.strip() for item in value.split(",") if item.strip()]


def ask_multi_line(prompt, tag=None):
    """Multi-line input via stdin. Uses readline to handle pasted content.

    Terminals send pasted text line-by-line to stdin, so we use a brief
    timeout to detect when pasting has stopped. User finishes by pressing
    Enter on an empty line.
    """
    import select
    prefix = _tag_prefix(tag)
    print(f"  {prefix}{prompt}")
    print("  (paste content, then press Enter on an empty line to finish)")
    lines = []
    while True:
        try:
            line = input()
        except EOFError:
            break
        if not line.strip() and lines:
            break
        if line.strip():
            lines.append(line)
        # After reading a line, drain any buffered lines from paste
        while select.select([sys.stdin], [], [], 0.05)[0]:
            try:
                line = input()
            except EOFError:
                break
            if not line.strip() and lines:
                break
            if line.strip():
                lines.append(line)
    return "\n".join(lines)


def ask_password(prompt, tag=None):
    """Prompt for a password (hidden input)."""
    prefix = _tag_prefix(tag)
    return getpass.getpass(f"  {prefix}{prompt}").strip()


def section_header(title):
    """Print a section header."""
    print(f"\n{'=' * 60}")
    print(f"  {title}")
    print(f"{'=' * 60}\n")


def require_source_state(source_name):
    """Load source state from config/sources/<name>/. Exits if not found.

    Args:
        source_name: Source name (required).

    Returns:
        Dict with platform, data_types, profiles, source keys.
    """
    source_config = load_source_config(source_name)
    if source_config is None:
        print(f"\n  Source '{source_name}' not found. Run 'python sdp.py source add {source_name}' first.\n")
        sys.exit(1)

    profiles = get_source_profiles(source_name)
    platform = source_config.get("platform")
    if not platform:
        platform = "reddit" if source_name == "reddit" else f"custom/{source_name}"

    return {
        "platform": platform,
        "data_types": source_config.get("data_types", []),
        "profiles": profiles,
        "source": source_name,
    }


# ============================================================================
# Source management
# ============================================================================

SOURCES_DIR = CONFIG_DIR / "sources"
DB_CONFIG_DIR = CONFIG_DIR / "db"


def list_sources():
    """List all configured sources (directories in config/sources/)."""
    if not SOURCES_DIR.exists():
        return []
    return sorted([
        d.name for d in SOURCES_DIR.iterdir()
        if d.is_dir() and (d / "platform.yaml").exists()
    ])


def read_source_config(source_name):
    """Load platform.yaml for a source without printing. Returns (config, warning): the dict or None, and the warning line `load_source_config` prints when the file exists but cannot be read (None otherwise). For a caller that returns data and leaves the printing to someone else."""
    source_path = SOURCES_DIR / source_name / "platform.yaml"
    if not source_path.exists():
        return None, None
    try:
        return yaml.safe_load(source_path.read_text()), None
    except (OSError, yaml.YAMLError) as e:
        return None, f"  Warning: Could not read {source_path}: {e}"


def load_source_config(source_name):
    """Load platform.yaml for a source. Returns dict or None."""
    config, warning = read_source_config(source_name)
    if warning is not None:
        print(warning)
    return config


def check_platform_yaml(content, source_name):
    """Refuse the text of a source's platform.yaml that the parse stage would refuse, before it is written: `validate_platform_types` for every data type the text names. Raises ConfigurationError with that check's message."""
    from social_data_pipeline.core.config import validate_platform_types

    config = yaml.safe_load(content) or {}
    validate_platform_types(config, config.get("data_types") or [], source_name)


# Map override filenames to profile names: a profile is set up for a source exactly when its file exists.
SOURCE_PROFILE_FILES = {
    "parse.yaml": "parse",
    "lingua.yaml": "lingua",
    "ml.yaml": "ml",
    "postgres.yaml": "postgres_ingest",
    "postgres_ml.yaml": "postgres_ml",
    "mongo.yaml": "mongo_ingest",
    "starrocks.yaml": "sr_ingest",
    "sr_ml.yaml": "sr_ml",
}


def remove_unwritten_profile_files(source_dir, written):
    """Move each profile file in `source_dir` that is not among the paths just `written` to its `.bak` (the backup name write_files uses), so its profile is no longer set up for the source; say so for each."""
    written_names = {Path(path).name for path in written}
    for filename, profile in SOURCE_PROFILE_FILES.items():
        path = source_dir / filename
        if filename not in written_names and path.exists():
            backup = path.with_suffix(path.suffix + ".bak")
            path.replace(backup)
            print(f"  Removed:   {path.relative_to(ROOT)} (kept as {backup.name}): {profile} is no longer set up for this source")


def get_source_profiles(source_name):
    """Determine which profiles a source has configured.

    Checks which profile override files exist in the source directory.
    """
    source_dir = SOURCES_DIR / source_name
    if not source_dir.exists():
        return []

    profiles = []
    for filename, profile in SOURCE_PROFILE_FILES.items():
        if (source_dir / filename).exists():
            profiles.append(profile)

    return profiles


def load_db_setup():
    """Load database setup info from config/db/.

    Returns dict with 'databases' and optional 'tablespaces', or None.
    """
    if not DB_CONFIG_DIR.exists():
        return None

    result = {"databases": []}

    postgres_path = DB_CONFIG_DIR / "postgres.yaml"
    if postgres_path.exists():
        try:
            pg_config = yaml.safe_load(postgres_path.read_text()) or {}
            result["databases"].append("postgres")
            if "tablespaces" in pg_config:
                result["tablespaces"] = pg_config["tablespaces"]
            if pg_config.get("auth"):
                result["postgres_auth"] = True
            if pg_config.get("ro_username"):
                result["postgres_ro_username"] = pg_config["ro_username"]
        except (OSError, yaml.YAMLError):
            pass

    mongo_path = DB_CONFIG_DIR / "mongo.yaml"
    if mongo_path.exists():
        try:
            mongo_config = yaml.safe_load(mongo_path.read_text()) or {}
            result["databases"].append("mongo")
            if mongo_config.get("auth"):
                result["mongo_auth"] = True
            if mongo_config.get("ro_username"):
                result["mongo_ro_username"] = mongo_config["ro_username"]
        except (OSError, yaml.YAMLError):
            pass

    starrocks_path = DB_CONFIG_DIR / "starrocks.yaml"
    if starrocks_path.exists():
        try:
            sr_config = yaml.safe_load(starrocks_path.read_text()) or {}
            result["databases"].append("starrocks")
            if sr_config.get("auth"):
                result["starrocks_auth"] = True
            if sr_config.get("ro_username"):
                result["starrocks_ro_username"] = sr_config["ro_username"]
        except (OSError, yaml.YAMLError):
            pass

    if not result["databases"]:
        return None

    return result


def is_source_folder_name(name):
    """Return True when name is one path component, so that a folder joined from it stays inside config/sources/."""
    return bool(name) and "/" not in name and "\\" not in name and name not in (".", "..")


def resolve_source_name(source_name=None):
    """Resolve a source name, auto-selecting if only one exists, without printing or exiting.

    Returns the source name. Raises ValueError when the named source is not configured (a name that is not one path component never is), when no source is configured, or when several are and none was named; the message is the text the terminal shows for that case, ready for one print().
    """
    if source_name:
        source_dir = SOURCES_DIR / source_name
        if not is_source_folder_name(source_name) or not source_dir.exists() or not (source_dir / "platform.yaml").exists():
            raise ValueError(f"\n  Error: Source '{source_name}' not found in config/sources/\n")
        return source_name

    sources = list_sources()
    if not sources:
        raise ValueError("\n  No sources configured. Run 'python sdp.py source add <name>' first.\n")
    if len(sources) == 1:
        return sources[0]

    raise ValueError(
        f"\n  Multiple sources configured: {', '.join(sources)}"
        "\n"
        "  Please specify --source <name>\n"
    )


def resolve_source(source_name=None):
    """Resolve a source name, auto-selecting if only one exists.

    Args:
        source_name: Explicit source name, or None to auto-select.

    Returns:
        Source name string.

    Raises:
        SystemExit if no sources or ambiguous.
    """
    try:
        return resolve_source_name(source_name)
    except ValueError as e:
        print(e)
        sys.exit(1)


def written_path(path):
    """A host path as an action writes it into a source's config, .env or the compose override: a relative path gets a leading `./` unless it is `.` or `..` or starts with `./` or `../`, as the terminal's defaults are written (`./data/...`). Compose reads a mount source that does not start with `.`, `/` or `~` as the name of a volume, and the registry's `Path` turns a typed `./data` into `data`; with the `./` the path names the same folder. Anything else (an absolute path, an empty or non-string value) is returned as it is."""
    if not isinstance(path, str) or not path or path.startswith("/") or path in (".", "..") or path.startswith(("./", "../")):
        return path
    return "./" + path


# ============================================================================
# .env file helpers
# ============================================================================

def load_env():
    """Load .env file into a dict."""
    env_path = ROOT / ".env"
    if not env_path.exists():
        return {}
    env = {}
    for line in env_path.read_text().removesuffix("\n").split("\n"):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" in line:
            key, _, value = line.partition("=")
            env[key.strip()] = value.strip()
    return env


def _env_line(key, value):
    """One `.env` line of the updater: `KEY=value`, or the placeholder `# KEY=` for an empty value."""
    return f"{key}={value}" if value else f"# {key}="


def update_env_file(updates):
    """Read existing .env, merge key=value updates, write back.

    For each key in updates:
    - If a line reads `KEY=...` or `# KEY=...` (the placeholder this writes for an empty value), replace the first such line and drop the others
    - If the key doesn't exist, append it

    Lines are split on line feeds only, so a value holding another line separator stays one line.
    """
    env_path = ROOT / ".env"
    if not env_path.exists():
        # Create a minimal .env with just these values
        lines = [_env_line(k, v) for k, v in updates.items()]
        env_path.write_text("\n".join(lines) + "\n")
        return

    text = env_path.read_text()
    existing_lines = text.removesuffix("\n").split("\n") if text else []
    patterns = {key: re.compile(rf"(# )?{re.escape(key)}=") for key in updates}
    new_lines = []
    keys_found = set()

    for line in existing_lines:
        matched = False
        for key, value in updates.items():
            if patterns[key].match(line):
                if key not in keys_found:
                    new_lines.append(_env_line(key, value))
                    keys_found.add(key)
                matched = True
                break
        if not matched:
            new_lines.append(line)

    # Append any keys not found in existing file
    for key, value in updates.items():
        if key not in keys_found:
            new_lines.append(_env_line(key, value))

    env_path.write_text("\n".join(new_lines) + "\n")


# ============================================================================
# File I/O
# ============================================================================

def write_files(files_to_write):
    """Write all config files, backing up existing ones."""
    for path, content in files_to_write:
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            backup = path.with_suffix(path.suffix + ".bak")
            shutil.copy2(path, backup)
            print(f"  Backed up: {path.relative_to(ROOT)} -> {backup.name}")
        path.write_text(content)
        print(f"  Wrote:     {path.relative_to(ROOT)}")


# ============================================================================
# Pipeline commands
# ============================================================================

def print_pipeline_commands(profiles, source_name=None):
    """Print sdp.py commands to run the selected profiles in order."""
    profile_order = ["parse", "lingua", "ml", "postgres_ingest", "postgres_ml", "mongo_ingest", "sr_ingest", "sr_ml"]
    selected = [p for p in profile_order if p in profiles]

    # Database servers must run before their ingestion profiles
    db_profiles = {"postgres_ingest", "postgres_ml", "mongo_ingest", "sr_ingest", "sr_ml"}
    needs_start = any(p in profiles for p in db_profiles)
    if needs_start:
        # Insert 'sdp start' before the first db ingestion profile
        for i, p in enumerate(selected):
            if p in db_profiles:
                selected.insert(i, "_start")
                break

    source_flag = f" --source {source_name}" if source_name else ""

    print("\n  To run your pipeline, execute these commands in order:\n")
    for p in selected:
        if p == "_start":
            print("    python sdp.py db start")
        else:
            print(f"    python sdp.py run {p}{source_flag}")
    print()


# ============================================================================
# File pattern helpers
# ============================================================================

def glob_to_regex(glob_pattern):
    """Convert a glob pattern to a regex pattern.

    Uses fnmatch.translate() and wraps the result in ^...$.
    Adds a capture group around the wildcard portion for file ID extraction.
    """
    import fnmatch
    regex = fnmatch.translate(glob_pattern)
    # fnmatch.translate wraps in (?s:...) with \\Z — normalize to ^...$
    # Replace .* (from *) with a capture group (.*)
    regex = regex.replace(r'(?s:', '').rstrip(r')\Z')
    regex = '^' + regex + '$'
    return regex


def detect_compression_from_glob(glob_pattern):
    """Auto-detect compression format from a glob pattern's extension.

    Returns:
        Compression type string ('zst', 'gz', 'xz', 'tar.gz') or None.
    """
    pattern = glob_pattern.lower()
    if pattern.endswith('.tar.gz') or pattern.endswith('.tgz'):
        return 'tar.gz'
    if pattern.endswith('.zst'):
        return 'zst'
    if pattern.endswith('.json.gz') or pattern.endswith('.gz'):
        return 'gz'
    if pattern.endswith('.xz'):
        return 'xz'
    return None


def derive_file_patterns(dump_glob, compression, input_format='ndjson'):
    """Derive dump regex, json regex, csv regex, and prefix from a dump glob.

    Args:
        dump_glob: Shell glob pattern for dump files (e.g., 'tweets_*.json.gz')
        compression: Detected compression format string
        input_format: Input file format ('ndjson' or 'csv')

    Returns:
        Dict with keys: dump, json, csv, prefix, compression, dump_glob
    """
    import fnmatch

    def _glob_to_regex(glob_pattern):
        """Convert a glob pattern to a clean anchored regex."""
        regex = fnmatch.translate(glob_pattern)
        if regex.startswith('(?s:') and regex.endswith(')\\Z'):
            regex = regex[4:-3]
        return '^' + regex + '$'

    # Convert glob to regex for dump matching
    dump_regex = _glob_to_regex(dump_glob)

    # Derive the stem pattern by stripping compression extension from the glob
    stem_glob = dump_glob
    lower = dump_glob.lower()
    if lower.endswith('.tar.gz'):
        stem_glob = dump_glob[:-7]
    elif lower.endswith('.tgz'):
        stem_glob = dump_glob[:-4]
    elif lower.endswith('.json.gz'):
        stem_glob = dump_glob[:-8]  # Remove .json.gz entirely
    elif lower.endswith('.zst'):
        stem_glob = dump_glob[:-4]
    elif lower.endswith('.gz'):
        stem_glob = dump_glob[:-3]
    elif lower.endswith('.xz'):
        stem_glob = dump_glob[:-3]

    if input_format == 'csv':
        # CSV input: decompressed files keep .csv extension (e.g., data_2024.csv)
        # Build json regex BEFORE stripping .csv so it matches the decompressed file
        json_regex = _glob_to_regex(stem_glob)
        # Strip .csv for output patterns only
        if stem_glob.lower().endswith('.csv'):
            stem_glob = stem_glob[:-4]
    else:
        # NDJSON: existing behavior — strip .json THEN build json_regex
        # (extracted NDJSON files have no extension)
        if stem_glob.lower().endswith('.json'):
            stem_glob = stem_glob[:-5]
        json_regex = _glob_to_regex(stem_glob)

    # Build csv regex (stem + .csv)
    csv_regex = _glob_to_regex(stem_glob + '.csv')

    # Build parquet regex (stem + .parquet)
    parquet_regex = _glob_to_regex(stem_glob + '.parquet')

    # Derive prefix (everything before the first wildcard)
    prefix = dump_glob.split('*')[0] if '*' in dump_glob else dump_glob

    return {
        'dump': dump_regex,
        'dump_glob': dump_glob,
        'json': json_regex,
        'csv': csv_regex,
        'parquet': parquet_regex,
        'prefix': prefix,
        'compression': compression,
    }
