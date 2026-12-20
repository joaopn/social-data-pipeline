"""
PostgreSQL ML profile orchestrator for social_data_pipeline.
Handles ingestion of ML classifier outputs into PostgreSQL tables.
Expects classifier output files to already exist (run ml/lingua profiles first).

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
from ..core.config import (
    load_profile_config,
    load_platform_config as _load_platform_config,
    resolve_classifier_runs,
    build_ml_index_plan,
    apply_env_overrides,
    validate_database_config,
    ConfigurationError,
)
from ..db.postgres.ingest import (
    ensure_database_exists, ensure_schema_exists, ensure_tablespaces, resolve_tablespace,
    ensure_pg_parquet, create_index,
    ingest_classifier_csv, table_has_pk, infer_classifier_schema,
    # Fast initial load functions
    create_fast_load_classifier_table, fast_ingest_classifier_csv,
    delete_duplicates, finalize_fast_load_table,
)


# Platform and source selection via environment variables
PLATFORM = os.environ.get('PLATFORM', 'reddit')
SOURCE = os.environ.get('SOURCE') or PLATFORM


def load_platform_config(config_dir: str) -> Dict:
    """Load platform configuration using centralized loader."""
    return _load_platform_config(config_dir, PLATFORM, source=SOURCE)


def load_config(config_dir: str = "/app/config", quiet: bool = False) -> Dict:
    """
    Load postgres_ml profile configuration.
    
    Args:
        config_dir: Base configuration directory
        quiet: If True, suppress informational output
        
    Returns:
        Merged configuration dictionary
        
    Raises:
        ConfigurationError: If required config is missing
    """
    config = load_profile_config('postgres_ml', config_dir, source=SOURCE, quiet=quiet)
    
    # Apply environment variable overrides for database settings
    config = apply_env_overrides(config, 'postgres_ml')
    
    # Validate required config
    validate_database_config(config)
    
    return config


def detect_classifier_csvs(
    output_dir: str,
    classifier_name: str,
    source_dir: str,
    suffix: str,
    data_types: List[str],
    file_patterns: Dict = None,
    file_format: str = 'csv'
) -> List[Tuple[str, str, str]]:
    """
    Detect classifier CSV/Parquet files for a given classifier.

    Args:
        output_dir: Base output directory (/data/output)
        classifier_name: Name of the classifier (e.g., 'lingua')
        source_dir: Subdirectory under output_dir
        suffix: File suffix pattern (e.g., '_lingua')
        data_types: List of data types to look for
        file_patterns: Optional dict of file patterns per data type from platform config
        file_format: File format ('csv' or 'parquet')

    Returns:
        List of (filepath, data_type, file_id) tuples
    """
    base_path = Path(output_dir) / source_dir
    files = []

    ext = 'parquet' if file_format == 'parquet' else 'csv'

    # Build patterns - use platform config if available, otherwise match any file with suffix
    patterns = {}
    for data_type in data_types:
        if file_patterns and data_type in file_patterns and file_format in file_patterns[data_type]:
            # Modify the platform pattern to include the classifier suffix
            base_pattern = file_patterns[data_type][file_format]
            # Replace .ext$ with {suffix}.ext$
            suffix_pattern = base_pattern.replace(rf'\.{ext}$', rf'{re.escape(suffix)}\.{ext}$')
            patterns[data_type] = re.compile(suffix_pattern)
        else:
            # Fallback: match any file ending with suffix.ext
            patterns[data_type] = re.compile(rf'^.+{re.escape(suffix)}\.{re.escape(ext)}$')

    for data_type in data_types:
        type_dir = base_path / data_type
        if not type_dir.is_dir():
            continue

        pattern = patterns.get(data_type)
        if not pattern:
            continue

        for filepath in type_dir.glob(f"*.{ext}"):
            match = pattern.match(filepath.name)
            if match:
                file_id = f"{classifier_name}/{filepath.stem}"
                files.append((str(filepath), data_type, file_id))
    
    return sorted(files, key=lambda x: x[0])


def run_pipeline(config_dir: str = "/app/config"):
    """
    Run the postgres_ml ingestion pipeline.
    
    Args:
        config_dir: Base configuration directory
    """
    # Load configuration
    config = load_config(config_dir)
    platform_config = load_platform_config(config_dir)
    
    # Print config summary
    print("="*60)
    print("POSTGRES ML INGESTION")
    print("="*60)
    print("[sdp] Profile: postgres_ml")
    print(f"[sdp] Platform: {PLATFORM}")
    
    # Extract configuration
    db_config = config.get('database', {})
    password = db_config.get('password')
    proc_config = config.get('processing', {})
    # Optional ingestion-only overrides keyed by classifier name.
    # Supported: enabled (bool), source_dir (str), source_dir_ingest (lingua),
    # column_overrides (dict).
    ingestion_overrides = config.get('classifiers', {}) or {}
    
    # Get db_schema from profile config, fall back to platform config
    db_schema = db_config.get('schema')
    if not db_schema:
        db_schema = platform_config.get('db_schema')
    if not db_schema:
        raise ConfigurationError("No db_schema configured. Set in platform config or user.yaml.")
    db_config['schema'] = db_schema
    
    output_dir = proc_config.get('output_dir', '/data/output')
    
    # Get data types from profile config, fall back to platform config
    data_types = proc_config.get('data_types', [])
    if not data_types:
        data_types = platform_config.get('data_types', [])
    check_duplicates = proc_config.get('check_duplicates', True)
    parallel_ingestion = proc_config.get('parallel_ingestion', True)
    type_inference_rows = proc_config.get('type_inference_rows', 1000)
    use_foreign_key = proc_config.get('use_foreign_key', True)
    # Read settings from postgres profile (tablespaces, prefer_lingua)
    try:
        postgres_config = load_profile_config('postgres_ingest', config_dir, source=SOURCE, quiet=True)
        prefer_lingua = postgres_config.get('processing', {}).get('prefer_lingua', True)
        tablespaces = postgres_config.get('tablespaces', {})
        table_tablespaces = postgres_config.get('table_tablespaces', {})
    except Exception:
        prefer_lingua = True  # Default to true if postgres config not found
        tablespaces = {}
        table_tablespaces = {}

    def get_tablespace(data_type):
        return resolve_tablespace(table_tablespaces.get(data_type))

    file_format = platform_config.get('file_format', 'csv')

    # Primary key and upsert ordering from platform config
    pk_column = platform_config.get('primary_key')
    order_field = platform_config.get('upsert_order_field')

    # Resolve the classifier runs from the source's ml/lingua profiles.
    # The source's pipeline.gpu_classifiers (and lingua's cpu_classifiers) is
    # authoritative for what runs; per-classifier suffixes come from the same
    # merged profile config. ingestion_overrides (services.yaml + source override)
    # only adds ingestion-specific tweaks (enabled, source_dir, column_overrides).
    classifier_runs = resolve_classifier_runs(
        config_dir=config_dir,
        source=SOURCE,
        ingestion_overrides=ingestion_overrides,
        prefer_lingua=prefer_lingua,
    )

    print(f"[sdp] Database: {db_config.get('name')}@{db_config.get('host')}:{db_config.get('port')}")
    print(f"[sdp] Schema: {db_config.get('schema')}")
    print(f"[sdp] Output dir: {output_dir}")
    print(f"[sdp] Data types: {data_types}")
    print("[sdp] Classifiers:")
    for run in classifier_runs:
        scope = "all" if run['data_types'] is None else ",".join(run['data_types'])
        print(f"[sdp]   - {run['name']} (suffix: {run['suffix']}, data_types: {scope})")
    print(f"[sdp] Use foreign key: {use_foreign_key}")
    print(f"[sdp] Prefer lingua: {prefer_lingua} (from postgres profile)")
    if table_tablespaces:
        print(f"[sdp] Tablespace assignments: {table_tablespaces}")

    file_filter = os.environ.get('FILE_FILTER', '')
    if file_filter:
        print(f"[sdp] File filter: {file_filter}")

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

    # Initialize state files per data_type
    pgdata_path = os.environ.get('PGDATA_PATH', '/data/database')
    state_dir = f"{pgdata_path}/state_tracking"
    os.makedirs(state_dir, exist_ok=True)

    states = {}
    for dt in data_types:
        state_file = f"{state_dir}/{SOURCE}_postgres_ml_{dt}.json"
        states[dt] = PipelineState(state_file)

        # Handle interrupted processing
        interrupted_file = states[dt].get_in_progress()
        if interrupted_file:
            print(f"[sdp] Found interrupted file: {interrupted_file} (will be retried)")
            states[dt].clear_in_progress()
    
    total_success = 0
    total_fail = 0
    total_skipped = 0
    # Classifier table -> data type, for tables that ingested at least one file
    # this run. Indexes are created once, after every classifier is processed.
    indexed_tables = {}

    start_time = time.time()
    
    # Process each classifier
    for run in classifier_runs:
        classifier_name = run['name']
        source_dir = run['source_dir']
        suffix = run['suffix']
        column_overrides = run['column_overrides']
        scope = run['data_types']
        # Restrict file detection to the classifier's data_types scope.
        run_data_types = data_types if scope is None else [dt for dt in data_types if dt in set(scope)]

        scope_label = "all" if scope is None else ",".join(scope)
        print(f"\n{'='*60}")
        print(f"PROCESSING: {classifier_name} [data_types={scope_label}]")
        print(f"{'='*60}")
        print(f"[sdp] Source: {output_dir}/{source_dir}")
        print(f"[sdp] Suffix: {suffix}")

        # Detect classifier files
        files = detect_classifier_csvs(output_dir, classifier_name, source_dir, suffix, run_data_types, file_format=file_format)
        
        if not files:
            print(f"[sdp] {classifier_name}: No classified files found")
            continue
        
        print(f"[sdp] {classifier_name}: Found {len(files)} files")
        
        # Apply file filter (fnmatch on the full ID when the pattern has a '/', else on the file stem, as in the other profiles)
        if file_filter:
            files = [(fp, dt, fid) for fp, dt, fid in files if fnmatch(fid if "/" in file_filter else fid.split("/", 1)[-1], file_filter)]

        # Filter out already processed files
        pending_files = [(fp, dt, fid) for fp, dt, fid in files if not states[dt].is_processed(fid)]
        skip_count = len(files) - len(pending_files)
        
        if not pending_files:
            print(f"[sdp] {classifier_name}: All files already processed, skipping")
            total_skipped += skip_count
            continue
        
        # Group files by data_type
        files_by_type = {}
        for filepath, data_type, file_id in pending_files:
            if data_type not in files_by_type:
                files_by_type[data_type] = []
            files_by_type[data_type].append((filepath, file_id))
        
        # Probe each classifier table for PK presence. A table that exists
        # without PK is a recovery case (prior fast-load interrupted between
        # blind COPY and ADD PRIMARY KEY) — route to fast-load so the PK gets
        # finalized. Without PK we'd hit "no unique or exclusion constraint
        # matching the ON CONFLICT specification" on the standard path.
        tables_ready_for_upsert = {}
        for dt in files_by_type.keys():
            table_name = f"{dt}{suffix}"
            if not pk_column:
                tables_ready_for_upsert[dt] = False
                continue
            tables_ready_for_upsert[dt] = table_has_pk(
                table=table_name,
                schema=db_config['schema'],
                dbname=db_config['name'],
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=password
            )

        fast_load_types = set()
        standard_load_types = set()

        for dt in files_by_type.keys():
            if tables_ready_for_upsert[dt]:
                standard_load_types.add(dt)
            else:
                fast_load_types.add(dt)

        if fast_load_types:
            print(f"[sdp] Fast initial load for: {', '.join(sorted(fast_load_types))}")
        if standard_load_types:
            print(f"[sdp] Standard ON CONFLICT for: {', '.join(sorted(standard_load_types))}")
        
        success_count = 0
        fail_count = 0
        
        # =====================================================================
        # FAST INITIAL LOAD PATH (for classifier tables)
        # =====================================================================
        if fast_load_types:
            use_parallel_fast_load = (
                parallel_ingestion
                and 'submissions' in fast_load_types
                and 'comments' in fast_load_types
            )
            
            def fast_load_classifier_type(dt):
                """Fast load a single classifier data type. Returns (success_count, fail_count)."""
                type_files = files_by_type[dt]
                table_name = f"{dt}{suffix}"
                local_success = 0
                local_fail = 0
                
                print(f"\n[sdp] Fast loading {table_name}: {len(type_files)} files")
                
                # Get first CSV to infer schema
                first_csv = type_files[0][0]
                
                # Step 1: Infer schema from CSV
                print(f"[sdp] Inferring schema from {type_inference_rows} rows...")
                column_list, column_types, nullable_cols = infer_classifier_schema(
                    first_csv, type_inference_rows, column_overrides
                )
                print(f"[sdp] Inferred columns: {column_list}")
                
                # Step 2: Create table (no PK, no FK)
                create_fast_load_classifier_table(
                    table_name=table_name,
                    data_type=dt,
                    schema=db_config['schema'],
                    dbname=db_config['name'],
                    host=db_config['host'],
                    port=db_config['port'],
                    user=db_config['user'],
                    column_list=column_list,
                    column_types=column_types,
                    pk_column=pk_column,
                    tablespace=get_tablespace(dt),
                    password=password
                )
                
                # Step 3: Blind COPY all files
                for filepath, file_id in type_files:
                    try:
                        states[dt].mark_in_progress(file_id)
                        fast_ingest_classifier_csv(
                            csv_file=filepath,
                            table_name=table_name,
                            schema=db_config['schema'],
                            dbname=db_config['name'],
                            host=db_config['host'],
                            port=db_config['port'],
                            user=db_config['user'],
                            column_list=column_list,
                            nullable_cols=nullable_cols,
                            password=password
                        )
                        states[dt].mark_completed(file_id)
                        local_success += 1
                    except Exception as e:
                        print(f"[sdp] ERROR during COPY {file_id}: {e}")
                        states[dt].mark_failed(file_id, str(e))
                        local_fail += 1
                        raise  # Abort fast load on any failure
                
                # Step 4-5: Dedup and finalize (only if platform defines a primary key).
                # Secondary tiebreakers come from platform mandatory_fields and
                # are filtered down to columns the classifier table actually has.
                if pk_column:
                    secondary_cols = [
                        c for c in platform_config.get('mandatory_fields', [])
                        if c != pk_column and c != order_field and c in column_list
                    ]
                    delete_duplicates(
                        table=table_name,
                        schema=db_config['schema'],
                        dbname=db_config['name'],
                        host=db_config['host'],
                        port=db_config['port'],
                        user=db_config['user'],
                        pk_column=pk_column,
                        order_column=order_field if order_field and order_field in column_list else None,
                        secondary_order_columns=secondary_cols,
                        password=password,
                    )
                    finalize_fast_load_table(
                        table=table_name,
                        schema=db_config['schema'],
                        dbname=db_config['name'],
                        host=db_config['host'],
                        port=db_config['port'],
                        user=db_config['user'],
                        pk_column=pk_column,
                        fk_reference_table=dt if use_foreign_key else None,
                        tablespace=get_tablespace(dt),
                        password=password
                    )
                
                print(f"[sdp] Fast load completed for {table_name}")
                return local_success, local_fail
            
            if use_parallel_fast_load:
                print("[sdp] Parallel ingestion enabled (submissions + comments concurrently)")
                
                with ThreadPoolExecutor(max_workers=2) as executor:
                    future_submissions = executor.submit(fast_load_classifier_type, 'submissions')
                    future_comments = executor.submit(fast_load_classifier_type, 'comments')
                    
                    try:
                        sub_success, sub_fail = future_submissions.result()
                        com_success, com_fail = future_comments.result()
                        success_count += sub_success + com_success
                        fail_count += sub_fail + com_fail
                        # Record only the branches that actually ran: this path
                        # is hardcoded to submissions + comments.
                        if sub_success > 0:
                            indexed_tables[f"submissions{suffix}"] = 'submissions'
                        if com_success > 0:
                            indexed_tables[f"comments{suffix}"] = 'comments'
                    except Exception as e:
                        print(f"[sdp] CRITICAL ERROR: {e}")
                        print("[sdp] Tables may be in inconsistent state. Manual recovery required.")
                        raise
            else:
                for dt in sorted(fast_load_types):
                    try:
                        local_success, local_fail = fast_load_classifier_type(dt)
                        success_count += local_success
                        fail_count += local_fail
                        if local_success > 0:
                            indexed_tables[f"{dt}{suffix}"] = dt
                    except Exception as e:
                        print(f"[sdp] CRITICAL ERROR for {dt}{suffix}: {e}")
                        print("[sdp] Table may be in inconsistent state. Manual recovery required.")
                        raise
        
        # =====================================================================
        # STANDARD ON CONFLICT PATH
        # =====================================================================
        if standard_load_types:
            use_parallel_standard = (
                parallel_ingestion
                and 'submissions' in standard_load_types
                and 'comments' in standard_load_types
            )
            
            def ingest_classifier_type_files(dt):
                """Ingest files for a single data type. Returns (success_count, fail_count)."""
                type_files = files_by_type[dt]
                local_success = 0
                local_fail = 0

                for filepath, file_id in type_files:
                    try:
                        states[dt].mark_in_progress(file_id)

                        ingest_classifier_csv(
                            csv_file=filepath,
                            data_type=dt,
                            classifier_name=classifier_name,
                            dbname=db_config['name'],
                            schema=db_config['schema'],
                            host=db_config['host'],
                            port=db_config['port'],
                            user=db_config['user'],
                            check_duplicates=check_duplicates,
                            type_inference_rows=type_inference_rows,
                            column_overrides=column_overrides,
                            use_foreign_key=use_foreign_key,
                            suffix=suffix,
                            password=password,
                            pk_column=pk_column,
                            order_field=order_field
                        )

                        states[dt].mark_completed(file_id)
                        local_success += 1

                    except Exception as e:
                        states[dt].mark_failed(file_id, str(e))
                        print(f"[sdp] ERROR {file_id}: {e}")
                        local_fail += 1

                return local_success, local_fail
            
            if use_parallel_standard:
                print("[sdp] Parallel ingestion enabled (submissions + comments concurrently)")
                
                with ThreadPoolExecutor(max_workers=2) as executor:
                    future_submissions = executor.submit(ingest_classifier_type_files, 'submissions')
                    future_comments = executor.submit(ingest_classifier_type_files, 'comments')
                    
                    sub_success, sub_fail = future_submissions.result()
                    com_success, com_fail = future_comments.result()
                    success_count += sub_success + com_success
                    fail_count += sub_fail + com_fail
                    # Hardcoded to submissions + comments, same as fast load.
                    if sub_success > 0:
                        indexed_tables[f"submissions{suffix}"] = 'submissions'
                    if com_success > 0:
                        indexed_tables[f"comments{suffix}"] = 'comments'
            else:
                for dt in sorted(standard_load_types):
                    local_success, local_fail = ingest_classifier_type_files(dt)
                    success_count += local_success
                    fail_count += local_fail
                    if local_success > 0:
                        indexed_tables[f"{dt}{suffix}"] = dt
        
        print(f"[sdp] {classifier_name}: {success_count} success, {skip_count} skipped, {fail_count} failed")
        
        total_success += success_count
        total_fail += fail_count
        total_skipped += skip_count
    
    # Create indexes on the classifier tables written this run. Index fields come
    # from ml_indexes (profile config, then platform config), keyed by classifier
    # table name. No fallback to `indexes`: that names base-table columns the
    # classifier tables do not have.
    indexing_time = 0.0
    if proc_config.get('create_indexes', True) and indexed_tables:
        print("\n" + "="*60)
        print("CREATING INDEXES")
        print("="*60)

        plan = build_ml_index_plan(indexed_tables, config, platform_config, 'ml_indexes')
        parallel_index_workers = proc_config.get('parallel_index_workers', 8)

        t_start = time.time()
        for table in sorted(indexed_tables):
            index_fields = plan.get(table, [])
            if not index_fields:
                print(f"[sdp] No indexes configured for {table}, skipping")
                continue

            data_type = indexed_tables[table]
            print(f"[sdp] Creating {len(index_fields)} indexes on {db_config['schema']}.{table} "
                  f"(workers_per_build={parallel_index_workers})")
            for i, field in enumerate(index_fields):
                try:
                    create_index(
                        field=field,
                        table=table,
                        schema=db_config['schema'],
                        dbname=db_config['name'],
                        host=db_config['host'],
                        port=db_config['port'],
                        user=db_config['user'],
                        quiet=(i > 0),  # Only log session config for first index
                        parallel_workers=parallel_index_workers,
                        # Same tablespace as the classifier table itself.
                        tablespace=get_tablespace(data_type),
                        password=password
                    )
                except Exception as e:
                    print(f"[sdp] Warning: Failed to create index on {field}: {e}")
        indexing_time = (time.time() - t_start) / 60

    # Final summary
    elapsed = (time.time() - start_time) / 60
    print("\n" + "="*60)
    print("PIPELINE COMPLETE")
    print("="*60)
    print(f"Successful: {total_success}")
    print(f"Skipped:    {total_skipped}")
    print(f"Failed:     {total_fail}")
    print(f"Indexing:   {indexing_time:.2f} minutes")
    print(f"Time:       {elapsed:.2f} minutes")

    return total_fail


def main():
    """Main entry point with optional watch mode."""
    config_dir = os.environ.get('CONFIG_DIR', '/app/config')
    config = load_config(config_dir)
    watch_interval = config.get('processing', {}).get('watch_interval', 0)
    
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
