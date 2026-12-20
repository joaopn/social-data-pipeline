"""
PostgreSQL database profile orchestrator for social_data_pipeline.
Handles CSV ingestion into PostgreSQL with indexing and view management.
Expects CSV files to already exist (run parse profile first).

Platform selection via PLATFORM env var (default: reddit).
"""

import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from fnmatch import fnmatch
from pathlib import Path
from typing import List, Dict, Tuple

from ..core.state import PipelineState
from ..core.decompress import decompress_file, is_compressed, strip_compression_extension
from ..core.config import (
    load_profile_config,
    load_platform_config as _load_platform_config,
    get_required,
    get_optional,
    validate_processing_config,
    validate_database_config,
    apply_env_overrides,
    ConfigurationError,
)
from ..db.postgres.ingest import (
    ingest_csv, create_index, table_exists, table_has_pk, analyze_table,
    ensure_database_exists, ensure_schema_exists, ensure_tablespaces, resolve_tablespace,
    ensure_pg_parquet,
    # Fast initial load functions
    create_fast_load_table, fast_ingest_csv, delete_duplicates, finalize_fast_load_table,
)
from .ml import detect_parsed_files, get_lingua_config, detect_lingua_files


# Platform and source selection via environment variables
PLATFORM = os.environ.get('PLATFORM', 'reddit')
SOURCE = os.environ.get('SOURCE') or PLATFORM


def get_platform_parser():
    """
    Get the appropriate parser module for the current platform.

    Built-in platforms have dedicated parsers. Custom platforms (custom/*)
    use the shared custom parser.

    Returns:
        Parser module with parse_to_csv and parse_files_parallel functions
    """
    if PLATFORM == 'reddit':
        from ..platforms.reddit import parser
        return parser
    elif PLATFORM.startswith('custom/'):
        from ..platforms.custom import parser
        return parser
    else:
        raise ConfigurationError(f"Unknown platform: {PLATFORM}. Supported: reddit, custom/<name>")


def load_platform_config(config_dir: str) -> Dict:
    """Load platform configuration using centralized loader."""
    return _load_platform_config(config_dir, PLATFORM, source=SOURCE)


def load_config(config_dir: str = "/app/config", quiet: bool = False) -> Dict:
    """
    Load postgres_ingest profile configuration.
    
    Loads base config files and merges user.yaml overrides if present.
    Environment variables can override database settings.
    
    Args:
        config_dir: Base configuration directory
        quiet: If True, suppress informational output
        
    Returns:
        Merged configuration dictionary
        
    Raises:
        ConfigurationError: If required config is missing
    """
    config = load_profile_config('postgres_ingest', config_dir, source=SOURCE, quiet=quiet)
    
    # Apply environment variable overrides for database settings
    config = apply_env_overrides(config, 'postgres_ingest')
    
    # Validate required config
    validate_processing_config(config, 'postgres_ingest')
    validate_database_config(config)
    
    return config


def detect_dump_files(dumps_dir: str, data_types: List[str], file_patterns: Dict) -> List[Tuple[str, str]]:
    """Detect compressed dump files in the dumps directory and subfolders."""
    dumps_path = Path(dumps_dir)
    files = []

    patterns = {}
    for data_type in data_types:
        if data_type not in file_patterns:
            continue
        dt_patterns = file_patterns[data_type]
        if 'dump' in dt_patterns:
            patterns[data_type] = re.compile(dt_patterns['dump'])
        elif 'zst' in dt_patterns:
            patterns[data_type] = re.compile(dt_patterns['zst'])

    for data_type in data_types:
        type_dir = dumps_path / data_type
        if not type_dir.is_dir() or data_type not in patterns:
            continue
        for filepath in type_dir.iterdir():
            if not filepath.is_file() or not is_compressed(filepath.name):
                continue
            match = patterns[data_type].match(filepath.name)
            if match:
                date_str = match.group(1) if match.groups() else filepath.name
                files.append((str(filepath), data_type, date_str))

    files.sort(key=lambda x: (x[2], x[1]))

    return [(f[0], f[1]) for f in files]


def get_file_identifier(filepath: str) -> str:
    """Extract identifier from filepath, stripping compression extensions.

    Matches the naming used by decompress_file: compression extension removed,
    then .json suffix removed (extracted files have no extension).
    """
    name = Path(filepath).name
    if is_compressed(name):
        stem = strip_compression_extension(name)
        if stem.endswith('.json'):
            stem = stem[:-5]
        return stem
    return Path(filepath).stem


def detect_json_files(extracted_dir: str, data_types: List[str], file_patterns: Dict) -> List[Tuple[str, str, str]]:
    """Detect decompressed JSON files in the extracted directory."""
    extracted_path = Path(extracted_dir)
    files = []
    
    # Build patterns from platform config
    patterns = {}
    for data_type in data_types:
        if data_type in file_patterns and 'json' in file_patterns[data_type]:
            patterns[data_type] = re.compile(file_patterns[data_type]['json'])
    
    for data_type in data_types:
        if data_type not in patterns:
            continue
            
        type_dir = extracted_path / data_type
        if not type_dir.is_dir():
            continue
            
        for filepath in type_dir.iterdir():
            if filepath.is_file():
                filename = filepath.name
                match = patterns[data_type].match(filename)
                if match:
                    date_str = match.group(1) if match.groups() else filename
                    # Same id as the parser's output name: CSV/JSON input (data_2024.csv) is written as data_2024.<ext>.
                    file_id = filename
                    if file_id.endswith(('.csv', '.json')):
                        file_id = Path(file_id).stem
                    files.append((str(filepath), file_id, data_type, date_str))
    
    files.sort(key=lambda x: (x[3], x[2]))
    
    return [(f[0], f[1], f[2]) for f in files]


def run_pipeline(config_dir: str = "/app/config"):
    """
    Run the database ingestion pipeline.
    
    Handles full pipeline: extraction -> parsing -> ingestion -> indexing -> views
    
    Args:
        config_dir: Base configuration directory
    """
    # Load configuration
    config = load_config(config_dir)
    platform_config = load_platform_config(config_dir)
    
    db_config = config['database']
    password = db_config.get('password')

    # Get db_schema from profile config, fall back to platform config
    db_schema = db_config.get('schema')
    if not db_schema:
        db_schema = platform_config.get('db_schema')
    if not db_schema:
        raise ConfigurationError("No db_schema configured. Set in platform config or user.yaml.")
    db_config['schema'] = db_schema
    
    # Get data types from profile config, fall back to platform config
    data_types = get_optional(config, 'processing', 'data_types', default=[])
    if not data_types:
        data_types = platform_config.get('data_types', [])
    if not data_types:
        raise ConfigurationError("No data_types configured. Set in user.yaml or platform config.")
    
    # Get file patterns and format from platform config
    file_patterns = platform_config.get('file_patterns', {})
    file_format = platform_config.get('file_format', 'csv')
    ext = 'parquet' if file_format == 'parquet' else 'csv'

    # Primary key and upsert ordering from platform config
    pk_column = platform_config.get('primary_key')
    order_field = platform_config.get('upsert_order_field')

    # Tablespace configuration
    tablespaces = config.get('tablespaces', {})
    table_tablespaces = config.get('table_tablespaces', {})

    def get_tablespace(data_type):
        return resolve_tablespace(table_tablespaces.get(data_type))

    print("[sdp] Profile: postgres_ingest")
    print(f"[sdp] Platform: {PLATFORM}")
    print(f"[sdp] Database: {db_config['name']}")
    print(f"[sdp] Schema: {db_schema}")
    print(f"[sdp] Data types: {data_types}")
    if table_tablespaces:
        print(f"[sdp] Tablespace assignments: {table_tablespaces}")
    
    # Build file prefixes from platform config for state recovery
    file_prefixes = {}
    for dt in data_types:
        if dt in file_patterns and 'prefix' in file_patterns[dt]:
            file_prefixes[dt] = file_patterns[dt]['prefix']

    # Initialize state managers - one per data_type for isolation
    pgdata_path = os.environ.get('PGDATA_PATH', '/data/database')
    state_dir = f"{pgdata_path}/state_tracking"
    os.makedirs(state_dir, exist_ok=True)

    states = {}
    total_processed = 0
    total_failed = 0

    for dt in data_types:
        state_file = f"{state_dir}/{SOURCE}_postgres_ingest_{dt}.json"
        states[dt] = PipelineState(
            state_file=state_file,
            db_config={
                'name': db_config['name'],
                'user': db_config['user'],
                'host': db_config['host'],
                'port': db_config['port'],
                'schema': db_config['schema'],
                'password': db_config.get('password')
            },
            data_types=[dt],
            file_prefixes={dt: file_prefixes.get(dt)},
            state_field=platform_config.get('state_field')
        )

        # If state is empty, try to recover from database
        if states[dt].get_stats()['processed_count'] == 0:
            print(f"[sdp] No state for {dt}, attempting to recover from database...")
            states[dt].recover_from_database()

        stats = states[dt].get_stats()
        total_processed += stats['processed_count']
        total_failed += stats['failed_count']

        # Handle interrupted processing
        interrupted_file = states[dt].get_in_progress()
        if interrupted_file:
            print(f"[sdp] Found interrupted file: {interrupted_file} (will be retried)")
            states[dt].clear_in_progress()

    print(f"[sdp] Previously processed: {total_processed} files")
    print(f"[sdp] Previously failed: {total_failed} files")
    
    # Paths
    dumps_dir = "/data/dumps"
    extracted_dir = "/data/extracted"
    parsed_dir = "/data/parsed"
    
    # Detect files
    files = detect_dump_files(dumps_dir, data_types, file_patterns)
    print(f"\n[sdp] Found {len(files)} .zst files in {dumps_dir}")
    
    # Filter out already processed .zst files
    pending_zst_files = []
    skipped_count = 0
    for filepath, data_type in files:
        file_id = get_file_identifier(filepath)
        if states[data_type].is_processed(file_id):
            skipped_count += 1
        else:
            pending_zst_files.append((filepath, data_type))
    
    if skipped_count > 0:
        print(f"[sdp] Skipping {skipped_count} already processed .zst files")
    
    # Check for existing JSON/CSV files
    json_files = detect_json_files(extracted_dir, data_types, file_patterns)

    # Check if we should prefer lingua files
    prefer_lingua = get_optional(config, 'processing', 'prefer_lingua', default=False)
    lingua_config = None
    parsed_source_map = {}

    if prefer_lingua:
        lingua_config = get_lingua_config(config_dir)
        if lingua_config:
            print(f"[sdp] Prefer lingua: enabled (suffix: {lingua_config['suffix']})")
            parsed_files, parsed_source_map = detect_lingua_files(data_types, lingua_config, file_format=file_format)
            # Count sources
            lingua_count = sum(1 for src in parsed_source_map.values() if src == 'lingua')
            original_count = sum(1 for src in parsed_source_map.values() if src == 'original')
            print(f"[sdp] Found {lingua_count} lingua files, {original_count} original files")
        else:
            print("[sdp] Prefer lingua: enabled but lingua config not found, using original parsed files")
            parsed_files = detect_parsed_files(parsed_dir, data_types, file_patterns, file_format=file_format)
    else:
        parsed_files = detect_parsed_files(parsed_dir, data_types, file_patterns, file_format=file_format)

    pending_parsed_files = [f for f in parsed_files if not states[f[2]].is_processed(f[1])]

    # Apply file filter if FILE_FILTER env var is set (fnmatch on file ID)
    file_filter = os.environ.get('FILE_FILTER', '')
    if file_filter:
        print(f"[sdp] Applying filter: {file_filter}")
        pending_zst_files = [(p, dt) for p, dt in pending_zst_files if fnmatch(get_file_identifier(p), file_filter)]
        json_files = [(p, fid, dt) for p, fid, dt in json_files if fnmatch(fid, file_filter)]
        pending_parsed_files = [(p, fid, dt) for p, fid, dt in pending_parsed_files if fnmatch(fid, file_filter)]

    print(f"[sdp] Found {len(json_files)} JSON files in extracted directory")
    print(f"[sdp] Found {len(pending_parsed_files)} unprocessed parsed files to ingest")

    if prefer_lingua and lingua_config:
        has_work = bool(pending_parsed_files)
    else:
        has_work = pending_zst_files or json_files or pending_parsed_files

    # Repair pre-pass: re-finalize tables left without PK by an interrupted
    # fast-load. State recovery from DISTINCT dataset re-marks the in-flight
    # file as processed, so an orphan with no new data would otherwise sit
    # un-repaired (has_work=False, early-exit). dedup + ADD PRIMARY KEY are
    # idempotent on existing rows; healthy tables short-circuit at the
    # table_has_pk check.
    if pk_column:
        for data_type in data_types:
            if not table_exists(data_type, db_config['schema'], db_config['name'],
                                db_config['host'], db_config['port'],
                                db_config['user'], password):
                continue
            if table_has_pk(data_type, db_config['schema'], db_config['name'],
                            db_config['host'], db_config['port'],
                            db_config['user'], password):
                continue
            full_table = f"{db_config['schema']}.{data_type}"
            print(f"[sdp] Detected orphan no-PK table {full_table} — repairing")
            secondary_cols = [
                c for c in platform_config.get('mandatory_fields', [])
                if c != pk_column and c != order_field
            ]
            delete_duplicates(
                table=data_type,
                schema=db_config['schema'],
                dbname=db_config['name'],
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=password,
                pk_column=pk_column,
                order_column=order_field,
                secondary_order_columns=secondary_cols,
            )
            finalize_fast_load_table(
                table=data_type,
                schema=db_config['schema'],
                dbname=db_config['name'],
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                pk_column=pk_column,
                tablespace=get_tablespace(data_type),
                password=password,
            )

    if not has_work:
        print("\n[sdp] No files to process. Exiting.")
        return 0
    
    # Decide load strategy per data type.
    #
    # Standard ON CONFLICT requires the table to exist AND carry the PK that
    # ON CONFLICT references. A table without PK is a recovery case: a prior
    # fast-load was interrupted between blind COPY and ADD PRIMARY KEY, leaving
    # the table half-built. The fast-load path is idempotent for this case
    # (CREATE TABLE IF NOT EXISTS, append, dedup, ADD PRIMARY KEY), so we route
    # there. Probing PK existence (not just table existence) is what catches
    # this — `table_exists` alone would route to ON CONFLICT and crash with
    # "no unique or exclusion constraint matching the ON CONFLICT specification".
    tables_ready_for_upsert = {}
    for data_type in data_types:
        if not pk_column:
            tables_ready_for_upsert[data_type] = False
            continue
        tables_ready_for_upsert[data_type] = table_has_pk(
            table=data_type,
            schema=db_config['schema'],
            dbname=db_config['name'],
            host=db_config['host'],
            port=db_config['port'],
            user=db_config['user'],
            password=password
        )

    parallel_mode = get_required(config, 'processing', 'parallel_mode')
    workers = get_required(config, 'processing', 'parse_workers')
    
    print(f"\n[sdp] Mode: {'parallel' if parallel_mode else 'sequential'}")
    
    total_timings = {'extraction': 0.0, 'parsing': 0.0, 'ingestion': 0.0, 'indexing': 0.0, 'analyze': 0.0}
    success_count = 0
    fail_count = 0
    
    # Phase 1: Extract .zst files (skipped when prefer_lingua is enabled)
    if pending_zst_files and not (prefer_lingua and lingua_config):
        print("\n" + "="*60)
        print("PHASE 1: EXTRACTION")
        print("="*60)
        
        t_start = time.time()
        
        for filepath, data_type in pending_zst_files:
            file_id = get_file_identifier(filepath)
            extract_type_dir = f"{extracted_dir}/{data_type}"
            expected_json = Path(extract_type_dir) / file_id
            if not expected_json.exists():
                try:
                    decompress_file(filepath, extract_type_dir)
                except Exception as e:
                    print(f"[sdp] Error extracting {file_id}: {e}")
                    states[data_type].mark_failed(file_id, f"Extraction failed: {e}")
                    fail_count += 1
        
        total_timings['extraction'] = time.time() - t_start
    
    # Phase 2: Parse JSON files to CSV (skipped when prefer_lingua is enabled)
    json_files = detect_json_files(extracted_dir, data_types, file_patterns)
    files_to_parse = []
    if not (prefer_lingua and lingua_config):
        for json_path, file_id, data_type in json_files:
            expected_output = Path(f"{parsed_dir}/{data_type}") / f"{file_id}.{ext}"
            if not expected_output.exists():
                files_to_parse.append((json_path, file_id, data_type))

    if files_to_parse:
        print("\n" + "="*60)
        print("PHASE 2: PARSING")
        print("="*60)
        
        t_start = time.time()
        
        # Get platform-specific parser
        parser = get_platform_parser()
        
        if parallel_mode and len(files_to_parse) > 1:
            print(f"[sdp] Parallel mode: {len(files_to_parse)} files with {workers} workers")
            
            try:
                parse_input = [(json_path, data_type) for json_path, _, data_type in files_to_parse]
                parser.parse_files_parallel(
                    files=parse_input,
                    output_dir=parsed_dir,
                    platform_config=platform_config,
                    workers=workers
                )
                
                # Cleanup JSON files
                cleanup_temp = get_required(config, 'processing', 'cleanup_temp')
                if cleanup_temp:
                    for json_path, file_id, _ in files_to_parse:
                        if os.path.exists(json_path):
                            os.remove(json_path)
                            print(f"[sdp] Removed: {Path(json_path).name}")
            except Exception as e:
                print(f"[sdp] Error in parallel parsing: {e}")
                for _, file_id, data_type in files_to_parse:
                    states[data_type].mark_failed(file_id, f"Parsing failed: {e}")
                    fail_count += 1
        else:
            cleanup_temp = get_required(config, 'processing', 'cleanup_temp')
            for json_path, file_id, data_type in files_to_parse:
                try:
                    parser.parse_to_csv(
                        input_file=json_path,
                        output_dir=parsed_dir,
                        data_type=data_type,
                        platform_config=platform_config
                    )
                    
                    if cleanup_temp and os.path.exists(json_path):
                        os.remove(json_path)
                        print(f"[sdp] Removed: {Path(json_path).name}")
                except Exception as e:
                    print(f"[sdp] Error parsing {file_id}: {e}")
                    states[data_type].mark_failed(file_id, f"Parsing failed: {e}")
                    fail_count += 1
        
        total_timings['parsing'] = time.time() - t_start
    
    # Phase 3: Ingest parsed files to PostgreSQL
    # Re-detect parsed files (may have been created during parsing phase)
    if prefer_lingua and lingua_config:
        parsed_files, parsed_source_map = detect_lingua_files(data_types, lingua_config, file_format=file_format)
    else:
        parsed_files = detect_parsed_files(parsed_dir, data_types, file_patterns, file_format=file_format)
    files_to_ingest = [(p, fid, dt) for p, fid, dt in parsed_files if not states[dt].is_processed(fid)]
    
    if files_to_ingest:
        print("\n" + "="*60)
        print("PHASE 3: INGESTION")
        print("="*60)
        
        # Log source breakdown if prefer_lingua is enabled
        if prefer_lingua and parsed_source_map:
            ingest_from_lingua = sum(1 for p, fid, dt in files_to_ingest if parsed_source_map.get(fid) == 'lingua')
            ingest_from_original = sum(1 for p, fid, dt in files_to_ingest if parsed_source_map.get(fid) == 'original')
            print(f"[sdp] Sources: {ingest_from_lingua} lingua, {ingest_from_original} original")
        
        t_start = time.time()
        
        parallel_ingestion = get_required(config, 'processing', 'parallel_ingestion')
        check_duplicates = get_required(config, 'processing', 'check_duplicates')
        cleanup_temp = get_required(config, 'processing', 'cleanup_temp')

        if check_duplicates and not pk_column:
            raise ConfigurationError(
                "check_duplicates is enabled but no primary_key is defined in platform config. "
                "Either set primary_key in platform.yaml or set check_duplicates: false in the postgres profile."
            )
        # Ensure database and schema exist
        ensure_database_exists(
            dbname=db_config['name'],
            host=db_config['host'],
            port=db_config['port'],
            user=db_config['user'],
            password=password
        )
        ensure_schema_exists(
            schema=db_config['schema'],
            dbname=db_config['name'],
            host=db_config['host'],
            port=db_config['port'],
            user=db_config['user'],
            password=password
        )

        # Ensure pg_parquet extension for parquet format
        if file_format == 'parquet':
            ensure_pg_parquet(
                dbname=db_config['name'],
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=password
            )

        # Create tablespaces if configured
        if tablespaces:
            ensure_tablespaces(
                tablespaces=tablespaces,
                dbname=db_config['name'],
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=password
            )

        data_types_with_files = set(dt for _, _, dt in files_to_ingest)

        # Tables that are "ready" (exist with PK) take the standard ON CONFLICT
        # path. Everything else — missing tables and orphaned no-PK tables from
        # an interrupted prior run — goes through fast-load, which finalizes
        # the PK at the end.
        fast_load_types = set()
        standard_load_types = set()

        for dt in data_types_with_files:
            if tables_ready_for_upsert.get(dt, False):
                standard_load_types.add(dt)
            else:
                fast_load_types.add(dt)

        if fast_load_types:
            print(f"[sdp] Fast initial load for: {', '.join(sorted(fast_load_types))}")
        if standard_load_types:
            print(f"[sdp] Standard ON CONFLICT load for: {', '.join(sorted(standard_load_types))}")
        
        # =====================================================================
        # FAST INITIAL LOAD PATH
        # =====================================================================
        if fast_load_types:
            use_parallel_fast_load = (
                parallel_ingestion
                and 'submissions' in fast_load_types
                and 'comments' in fast_load_types
            )
            
            def fast_load_data_type(data_type):
                """Fast load a single data type. Returns (success_count, fail_count)."""
                type_files = [(p, fid, dt) for p, fid, dt in files_to_ingest if dt == data_type]
                if not type_files:
                    return 0, 0
                
                local_success = 0
                local_fail = 0
                
                print(f"\n[sdp] Processing {data_type}: {len(type_files)} files")
                
                # Get first CSV to determine lingua columns
                first_file = type_files[0][0]
                
                # Step 1: Create table (no PK)
                create_fast_load_table(
                    data_type=data_type,
                    dbname=db_config['name'],
                    schema=db_config['schema'],
                    table=data_type,
                    host=db_config['host'],
                    port=db_config['port'],
                    user=db_config['user'],
                    platform_config=platform_config,
                    csv_file=first_file,
                    tablespace=get_tablespace(data_type),
                    password=password
                )
                
                # Step 2: Blind COPY all files
                for parsed_path, file_id, dt in type_files:
                    try:
                        states[data_type].mark_in_progress(file_id)
                        fast_ingest_csv(
                            csv_file=parsed_path,
                            data_type=data_type,
                            dbname=db_config['name'],
                            schema=db_config['schema'],
                            table=data_type,
                            host=db_config['host'],
                            port=db_config['port'],
                            user=db_config['user'],
                            platform_config=platform_config,
                            password=password
                        )
                        states[data_type].mark_completed(file_id)
                        local_success += 1

                        if cleanup_temp and os.path.exists(parsed_path):
                            os.remove(parsed_path)
                            print(f"[sdp] Removed: {Path(parsed_path).name}")
                    except Exception as e:
                        print(f"[sdp] Error during COPY {file_id}: {e}")
                        states[data_type].mark_failed(file_id, f"Fast ingestion failed: {e}")
                        local_fail += 1
                        raise  # Abort fast load on any failure
                
                # Step 3-4: Dedup and add PK (only if platform defines a primary key)
                if pk_column:
                    # Pass platform mandatory_fields (minus pk + order_field) as
                    # secondary tiebreakers so cross-dataset ties on the order
                    # column resolve deterministically (e.g. dataset DESC).
                    secondary_cols = [
                        c for c in platform_config.get('mandatory_fields', [])
                        if c != pk_column and c != order_field
                    ]
                    delete_duplicates(
                        table=data_type,
                        schema=db_config['schema'],
                        dbname=db_config['name'],
                        host=db_config['host'],
                        port=db_config['port'],
                        user=db_config['user'],
                        password=password,
                        pk_column=pk_column,
                        order_column=order_field,
                        secondary_order_columns=secondary_cols,
                    )
                    finalize_fast_load_table(
                        table=data_type,
                        schema=db_config['schema'],
                        dbname=db_config['name'],
                        host=db_config['host'],
                        port=db_config['port'],
                        user=db_config['user'],
                        pk_column=pk_column,
                        tablespace=get_tablespace(data_type),
                        password=password
                    )
                
                print(f"[sdp] Completed {data_type}")
                return local_success, local_fail
            
            if use_parallel_fast_load:
                print("[sdp] Parallel ingestion enabled (submissions + comments concurrently)")
                
                with ThreadPoolExecutor(max_workers=2) as executor:
                    future_submissions = executor.submit(fast_load_data_type, 'submissions')
                    future_comments = executor.submit(fast_load_data_type, 'comments')
                    
                    try:
                        sub_success, sub_fail = future_submissions.result()
                        com_success, com_fail = future_comments.result()
                        success_count += sub_success + com_success
                        fail_count += sub_fail + com_fail
                    except Exception as e:
                        print(f"[sdp] CRITICAL ERROR: {e}")
                        print("[sdp] Database may be in inconsistent state. Manual recovery required.")
                        raise
            else:
                for data_type in sorted(fast_load_types):
                    try:
                        local_success, local_fail = fast_load_data_type(data_type)
                        success_count += local_success
                        fail_count += local_fail
                    except Exception as e:
                        print(f"[sdp] CRITICAL ERROR for {data_type}: {e}")
                        print("[sdp] Database may be in inconsistent state. Manual recovery required.")
                        raise

        # =====================================================================
        # STANDARD ON CONFLICT PATH
        # =====================================================================
        if standard_load_types:
            standard_files = [(p, fid, dt) for p, fid, dt in files_to_ingest if dt in standard_load_types]
            
            use_parallel_ingestion = (
                parallel_ingestion
                and 'submissions' in standard_load_types
                and 'comments' in standard_load_types
            )
            
            if use_parallel_ingestion:
                print("[sdp] Parallel ingestion enabled")
                
                submissions_files = [(p, fid, dt) for p, fid, dt in standard_files if dt == 'submissions']
                comments_files = [(p, fid, dt) for p, fid, dt in standard_files if dt == 'comments']
                
                def ingest_data_type_files(files_list):
                    local_success = 0
                    local_fail = 0
                    for parsed_path, file_id, data_type in files_list:
                        try:
                            states[data_type].mark_in_progress(file_id)
                            ingest_csv(
                                csv_file=parsed_path,
                                data_type=data_type,
                                dbname=db_config['name'],
                                schema=db_config['schema'],
                                table=data_type,
                                host=db_config['host'],
                                port=db_config['port'],
                                user=db_config['user'],
                                check_duplicates=check_duplicates,
                                create_indexes=False,
                                platform_config=platform_config,
                                tablespace=get_tablespace(data_type),
                                password=password
                            )

                            states[data_type].mark_completed(file_id)
                            local_success += 1

                            if cleanup_temp and os.path.exists(parsed_path):
                                os.remove(parsed_path)
                                print(f"[sdp] Removed: {Path(parsed_path).name}")

                        except Exception as e:
                            print(f"[sdp] Error ingesting {file_id}: {e}")
                            states[data_type].mark_failed(file_id, f"Ingestion failed: {e}")
                            local_fail += 1
                            if cleanup_temp and os.path.exists(parsed_path):
                                os.remove(parsed_path)

                    return local_success, local_fail

                with ThreadPoolExecutor(max_workers=2) as executor:
                    future_submissions = executor.submit(ingest_data_type_files, submissions_files)
                    future_comments = executor.submit(ingest_data_type_files, comments_files)
                    
                    sub_success, sub_fail = future_submissions.result()
                    com_success, com_fail = future_comments.result()
                    
                    success_count += sub_success + com_success
                    fail_count += sub_fail + com_fail
            else:
                for parsed_path, file_id, data_type in standard_files:
                    try:
                        states[data_type].mark_in_progress(file_id)
                        ingest_csv(
                            csv_file=parsed_path,
                            data_type=data_type,
                            dbname=db_config['name'],
                            schema=db_config['schema'],
                            table=data_type,
                            host=db_config['host'],
                            port=db_config['port'],
                            user=db_config['user'],
                            check_duplicates=check_duplicates,
                            create_indexes=False,
                            platform_config=platform_config,
                            tablespace=get_tablespace(data_type),
                            password=password
                        )

                        states[data_type].mark_completed(file_id)
                        success_count += 1

                        if cleanup_temp and os.path.exists(parsed_path):
                            os.remove(parsed_path)
                            print(f"[sdp] Removed: {Path(parsed_path).name}")
                    except Exception as e:
                        print(f"[sdp] Error ingesting {file_id}: {e}")
                        states[data_type].mark_failed(file_id, f"Ingestion failed: {e}")
                        fail_count += 1
                        if cleanup_temp and os.path.exists(parsed_path):
                            os.remove(parsed_path)
        
        total_timings['ingestion'] = time.time() - t_start
    
    # Create indexes
    create_indexes = get_required(config, 'processing', 'create_indexes')
    if create_indexes and success_count > 0:
        print("\n" + "="*60)
        print("CREATING INDEXES")
        print("="*60)

        # Get indexes from profile config, fall back to platform config
        index_config = config.get('indexes', {})
        if not index_config:
            index_config = platform_config.get('indexes', {})

        # Get parallelism settings from config
        parallel_index_workers = get_optional(config, 'processing', 'parallel_index_workers', default=8)

        t_start = time.time()
        for data_type in data_types:
            if data_type not in data_types_with_files:
                continue
            index_fields = index_config.get(data_type, [])
            if not index_fields:
                print(f"[sdp] No indexes configured for {data_type}, skipping")
                continue

            print(f"[sdp] Creating {len(index_fields)} indexes on {db_config['schema']}.{data_type} (workers_per_build={parallel_index_workers})")
            for i, field in enumerate(index_fields):
                try:
                    create_index(
                        field=field,
                        table=data_type,
                        schema=db_config['schema'],
                        dbname=db_config['name'],
                        host=db_config['host'],
                        port=db_config['port'],
                        user=db_config['user'],
                        quiet=(i > 0),  # Only log session config for first index
                        parallel_workers=parallel_index_workers,
                        tablespace=get_tablespace(data_type),
                        password=password
                    )
                except Exception as e:
                    print(f"[sdp] Warning: Failed to create index on {field}: {e}")
        total_timings['indexing'] = time.time() - t_start
    
    # Run analyze
    if success_count > 0:
        print("\n" + "="*60)
        print("ANALYZE")
        print("="*60)
        
        t_start = time.time()
        
        print("[sdp] Running ANALYZE")

        for data_type in data_types:
            if data_type not in data_types_with_files:
                continue
            try:
                analyze_table(
                    table=data_type,
                    schema=db_config['schema'],
                    dbname=db_config['name'],
                    host=db_config['host'],
                    port=db_config['port'],
                    user=db_config['user'],
                    password=password
                )
            except Exception as e:
                print(f"[sdp] Warning: Failed to analyze {data_type}: {e}")
        
        total_timings['analyze'] = time.time() - t_start
    
    # Final summary
    print("\n" + "="*60)
    print("PIPELINE COMPLETE")
    print("="*60)
    print(f"Successful: {success_count}")
    print(f"Failed: {fail_count}")

    # Aggregate stats from all state managers
    total_processed = sum(states[dt].get_stats()['processed_count'] for dt in data_types)
    total_failed = sum(states[dt].get_stats()['failed_count'] for dt in data_types)
    print(f"Total processed: {total_processed}")
    print(f"Total failed: {total_failed}")
    
    print("\nTiming (minutes):")
    print(f"  Extraction: {total_timings['extraction'] / 60:.2f}")
    print(f"  Parsing:    {total_timings['parsing'] / 60:.2f}")
    print(f"  Ingestion:  {total_timings['ingestion'] / 60:.2f}")
    print(f"  Indexing:   {total_timings['indexing'] / 60:.2f}")
    print(f"  Analyze:    {total_timings.get('analyze', 0.0) / 60:.2f}")
    total_time = sum(total_timings.values())
    print(f"  Total:      {total_time / 60:.2f}")

    return fail_count


def main():
    """Main entry point with optional watch mode."""
    config_dir = "/app/config"
    config = load_config(config_dir)
    watch_interval = get_required(config, 'processing', 'watch_interval')
    
    if watch_interval > 0:
        print(f"[sdp] Watch mode enabled: checking every {watch_interval} minutes")
        interval_seconds = watch_interval * 60
        while True:
            try:
                run_pipeline(config_dir)
            except Exception as e:
                print(f"[sdp] Pipeline error: {e}")
                print("[sdp] Will retry next interval...")
            
            print(f"\n[sdp] Next check in {watch_interval} minutes...")
            time.sleep(interval_seconds)
    else:
        if run_pipeline(config_dir):
            sys.exit(1)


if __name__ == "__main__":
    main()
