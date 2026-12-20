"""
StarRocks ML profile orchestrator for social_data_pipeline.
Handles ingestion of ML classifier outputs into StarRocks tables.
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
from typing import Dict, List, Tuple

from ..core.state import PipelineState
from ..core.config import (
    load_profile_config,
    load_platform_config as _load_platform_config,
    load_db_config,
    resolve_classifier_runs,
    build_sr_index_plan,
    apply_env_overrides,
    validate_processing_config,
    validate_starrocks_config,
    get_required,
    ConfigurationError,
)
from ..db.starrocks.ingest import (
    compute_bucket_count,
    apply_sr_index_plan,
    ensure_database_exists,
    table_exists,
    ingest_file,
    analyze_table,
    execute_query,
    infer_classifier_schema,
    get_classifier_create_table_query,
    get_classifier_table_columns,
    check_table_columns,
    check_loaded_tables,
    yaml_type_to_sr_sql,
)


def detect_classifier_csvs(
    output_dir: str,
    classifier_name: str,
    source_dir: str,
    suffix: str,
    data_types: List[str],
    file_patterns: Dict = None,
    file_format: str = 'csv'
) -> List[Tuple[str, str, str]]:
    """Detect classifier CSV/Parquet files for a given classifier.

    Returns list of (filepath, data_type, file_id) tuples, sorted by path.
    """
    base_path = Path(output_dir) / source_dir
    files = []

    ext = 'parquet' if file_format == 'parquet' else 'csv'

    patterns = {}
    for data_type in data_types:
        if file_patterns and data_type in file_patterns and file_format in file_patterns[data_type]:
            base_pattern = file_patterns[data_type][file_format]
            suffix_pattern = base_pattern.replace(rf'\.{ext}$', rf'{re.escape(suffix)}\.{ext}$')
            patterns[data_type] = re.compile(suffix_pattern)
        else:
            patterns[data_type] = re.compile(rf'^.+{re.escape(suffix)}\.{re.escape(ext)}$')

    for data_type in data_types:
        type_dir = base_path / data_type
        if not type_dir.is_dir():
            continue

        pattern = patterns.get(data_type)
        if not pattern:
            continue

        for filepath in type_dir.glob(f"*.{ext}"):
            if pattern.match(filepath.name):
                file_id = f"{classifier_name}/{filepath.stem}"
                files.append((str(filepath), data_type, file_id))

    return sorted(files, key=lambda x: x[0])


def loaded_classifier_tables(classifier_runs, data_types, states):
    """Map each classifier table that a state lists loaded files for to (state file path, number of those files).

    A file id in a data type's state is `<classifier>/<stem>` (detect_classifier_csvs); the ids of one classifier in the state of data type dt count for the table `<dt><suffix>`, for the data types in the classifier's scope.
    """
    loaded = {}
    for run in classifier_runs:
        scope = run['data_types']
        prefix = f"{run['name']}/"
        for dt in data_types:
            if scope is not None and dt not in scope:
                continue
            count = sum(1 for fid in states[dt].state['processed'] if fid.startswith(prefix))
            if count:
                loaded[f"{dt}{run['suffix']}"] = (str(states[dt].state_file), count)
    return loaded


# Platform and source selection via environment variables
PLATFORM = os.environ.get('PLATFORM', 'reddit')
SOURCE = os.environ.get('SOURCE') or PLATFORM


def load_platform_config(config_dir: str) -> Dict:
    """Load platform configuration using centralized loader."""
    return _load_platform_config(config_dir, PLATFORM, source=SOURCE)


def load_config(config_dir: str = "/app/config", quiet: bool = False) -> Dict:
    """Load sr_ml profile configuration with env overrides and validation."""
    config = load_profile_config('sr_ml', config_dir, source=SOURCE, quiet=quiet)
    config = apply_env_overrides(config, 'sr_ml')
    validate_processing_config(config, 'sr_ml')
    # Global table compression codec (config/db/starrocks.yaml). A per-source
    # profile override (already deep-merged into config['database']) wins; the
    # global value is only the fallback.
    config.setdefault('database', {})
    compression = (load_db_config('starrocks', config_dir) or {}).get('compression')
    if compression is not None:
        config['database'].setdefault('compression', compression)
    validate_starrocks_config(config)
    return config


def run_pipeline(config_dir: str = "/app/config"):
    """Run the StarRocks ML classifier ingestion pipeline."""
    # Load configuration
    config = load_config(config_dir)
    platform_config = load_platform_config(config_dir)

    # Print config summary
    print("=" * 60)
    print("STARROCKS ML INGESTION")
    print("=" * 60)
    print("[sdp] Profile: sr_ml")
    print(f"[sdp] Platform: {PLATFORM}")

    db_config = config['database']
    password = db_config.get('password')
    compression = db_config.get('compression')
    proc_config = config.get('processing', {})
    # Optional ingestion-only overrides keyed by classifier name.
    # Supported: enabled (bool), source_dir (str), source_dir_ingest (lingua),
    # column_overrides (dict).
    ingestion_overrides = config.get('classifiers', {}) or {}

    output_dir = proc_config.get('output_dir', '/data/output')

    # Get data types from profile config, fall back to platform config
    data_types = proc_config.get('data_types', [])
    if not data_types:
        data_types = platform_config.get('data_types', [])
    check_duplicates = proc_config.get('check_duplicates', True)
    parallel_ingestion = proc_config.get('parallel_ingestion', True)
    type_inference_rows = proc_config.get('type_inference_rows', 1000)

    # Read prefer_lingua from sr_ingest profile (mirrors PG pattern); a config that cannot be read, or has no prefer_lingua, stops the run
    fix = f"Run 'python sdp.py source configure {SOURCE}'."
    try:
        sr_config = load_profile_config('sr_ingest', config_dir, source=SOURCE, quiet=True)
    except ConfigurationError as e:
        raise ConfigurationError(
            f"[sr_ml] prefer_lingua is read from the sr_ingest config of source '{SOURCE}', which could not be read: {e}. {fix}"
        ) from e
    prefer_lingua = get_required(
        sr_config, 'processing', 'prefer_lingua',
        error_msg=f"[sr_ml] processing.prefer_lingua is not set in the sr_ingest config of source '{SOURCE}'. {fix}",
    )

    file_format = platform_config.get('file_format', 'csv')

    # Primary key and upsert ordering from platform config
    pk_column = platform_config.get('primary_key')
    order_field = platform_config.get('upsert_order_field')

    # Enforce the platform's declared field_types on passthrough columns so
    # classifier tables match the main tables (e.g. retrieved_utc INT, not the
    # BIGINT that raw parquet inference produces; id varchar(7) not
    # varchar(65533)). Score columns are absent from field_types, so they stay
    # inferred from the file (FLOAT). Per-classifier column_overrides still win.
    field_type_overrides = {
        col: yaml_type_to_sr_sql(t, column=col)
        for col, t in platform_config.get('field_types', {}).items()
    }

    # Database name = source name (database-per-source, like sr_ingest)
    database = SOURCE

    # Resolve classifier runs from source's ml/lingua profiles + ingestion overrides.
    classifier_runs = resolve_classifier_runs(
        config_dir=config_dir,
        source=SOURCE,
        ingestion_overrides=ingestion_overrides,
        prefer_lingua=prefer_lingua,
    )

    single_classifier = os.environ.get('CLASSIFIER', '')
    if single_classifier:
        names = [run['name'] for run in classifier_runs]
        if single_classifier not in names:
            print(f"[sdp] CLASSIFIER='{single_classifier}' not in classifiers list: {names}")
            sys.exit(1)
        classifier_runs = [run for run in classifier_runs if run['name'] == single_classifier]
        print(f"[sdp] Running single classifier: {single_classifier}")

    print(f"[sdp] Database: {database}")
    print(f"[sdp] Output dir: {output_dir}")
    print(f"[sdp] Data types: {data_types}")
    print("[sdp] Classifiers:")
    for run in classifier_runs:
        scope = "all" if run['data_types'] is None else ",".join(run['data_types'])
        print(f"[sdp]   - {run['name']} (suffix: {run['suffix']}, data_types: {scope})")
    print(f"[sdp] Prefer lingua: {prefer_lingua} (from sr_ingest profile)")

    # Ensure database exists
    ensure_database_exists(
        database=database,
        host=db_config['host'],
        port=db_config['port'],
        user=db_config['user'],
        password=password,
    )

    # Initialize state files per data_type
    state_base = os.environ.get('STARROCKS_DATA_PATH', '/data/database')
    state_dir = f"{state_base}/state_tracking"
    os.makedirs(state_dir, exist_ok=True)

    states = {}
    for dt in data_types:
        state_file = f"{state_dir}/{SOURCE}_sr_ml_{dt}.json"
        states[dt] = PipelineState(state_file)

        # Handle interrupted processing
        interrupted_file = states[dt].get_in_progress()
        if interrupted_file:
            print(f"[sdp] Found interrupted file: {interrupted_file} (will be retried)")
            states[dt].clear_in_progress()

    # A state that lists loaded files for a classifier table that is missing or empty (database dropped, tables made again) stops the run before anything is loaded
    loaded = loaded_classifier_tables(classifier_runs, data_types, states)
    if loaded:
        check_loaded_tables(
            loaded,
            database=database,
            host=db_config['host'],
            port=db_config['port'],
            user=db_config['user'],
            password=password,
        )

    # Apply file filter if FILE_FILTER env var is set (fnmatch on the full ID or its file stem)
    file_filter = os.environ.get('FILE_FILTER', '')
    if file_filter:
        print(f"[sdp] Applying filter: {file_filter}")

    total_success = 0
    total_fail = 0
    total_skipped = 0
    # Classifier tables that ingested at least one file this run. Indexes are
    # created once, after every classifier has been processed.
    indexed_tables = set()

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
        print(f"\n{'=' * 60}")
        print(f"PROCESSING: {classifier_name} [data_types={scope_label}]")
        print(f"{'=' * 60}")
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

        success_count = 0
        fail_count = 0

        def ingest_classifier_type(dt):
            """Ingest classifier files for a single data type. Returns (success, fail)."""
            type_files = files_by_type[dt]
            table_name = f"{dt}{suffix}"
            local_success = 0
            local_fail = 0

            print(f"\n[sdp] Processing {table_name}: {len(type_files)} files")

            # Infer schema from first file
            first_file = type_files[0][0]
            print(f"[sdp] Inferring schema from {Path(first_file).name}...")
            column_list, column_types, _ = infer_classifier_schema(
                first_file, type_inference_rows,
                {**field_type_overrides, **column_overrides},
            )
            print(f"[sdp] Inferred {len(column_list)} columns")
            table_columns = get_classifier_table_columns(column_list, column_types, pk_column)

            # Create table if not exists; an existing table must have the columns and types this run would create, or the run stops
            if table_exists(
                table=table_name,
                database=database,
                host=db_config['host'],
                port=db_config['port'],
                user=db_config['user'],
                password=password,
            ):
                check_table_columns(
                    table=table_name,
                    database=database,
                    expected_columns=table_columns,
                    host=db_config['host'],
                    port=db_config['port'],
                    user=db_config['user'],
                    password=password,
                )
            else:
                buckets = compute_bucket_count(platform_config, dt)
                buckets_label = buckets if buckets is not None else "auto"
                print(f"[sdp] Creating table {database}.{table_name} (BUCKETS {buckets_label})")
                create_query = get_classifier_create_table_query(
                    table=table_name,
                    database=database,
                    column_list=column_list,
                    column_types=column_types,
                    pk_column=pk_column,
                    buckets=buckets,
                    compression=compression,
                )
                execute_query(
                    create_query,
                    host=db_config['host'],
                    port=db_config['port'],
                    user=db_config['user'],
                    password=password,
                )

            # The newest-wins condition needs the order column in this table; a classifier table without it (the lingua table carries only the mandatory fields) keeps the row loaded last, and says so
            table_order_field = order_field if order_field in column_list else None
            if check_duplicates and order_field and table_order_field is None:
                print(f"[sdp] {table_name} has no '{order_field}' column: on a repeated key the row loaded last wins")

            # Ingest each file
            for filepath, file_id in type_files:
                try:
                    states[dt].mark_in_progress(file_id)

                    row_count = ingest_file(
                        table=table_name,
                        database=database,
                        columns_list=column_list,
                        table_columns=table_columns,
                        file_path=filepath,
                        file_format=file_format,
                        check_duplicates=check_duplicates,
                        order_field=table_order_field,
                        host=db_config['host'],
                        port=db_config['port'],
                        user=db_config['user'],
                        password=password,
                    )
                    print(f"[sdp] Loaded {row_count} rows from {Path(filepath).name}")

                    states[dt].mark_completed(file_id)
                    local_success += 1

                except Exception as e:
                    states[dt].mark_failed(file_id, str(e))
                    print(f"[sdp] ERROR {file_id}: {e}")
                    local_fail += 1

            # Analyze table after loading
            if local_success > 0:
                try:
                    analyze_table(
                        table=table_name,
                        database=database,
                        host=db_config['host'],
                        port=db_config['port'],
                        user=db_config['user'],
                        password=password,
                    )
                    print(f"[sdp] Analyzed {table_name}")
                except Exception as e:
                    print(f"[sdp] Warning: Failed to analyze {table_name}: {e}")

            return local_success, local_fail

        # Parallel ingestion for submissions + comments
        use_parallel = (
            parallel_ingestion
            and 'submissions' in files_by_type
            and 'comments' in files_by_type
        )

        if use_parallel:
            print("[sdp] Parallel ingestion enabled (submissions + comments concurrently)")

            with ThreadPoolExecutor(max_workers=2) as executor:
                future_submissions = executor.submit(ingest_classifier_type, 'submissions')
                future_comments = executor.submit(ingest_classifier_type, 'comments')

                sub_success, sub_fail = future_submissions.result()
                com_success, com_fail = future_comments.result()
                success_count += sub_success + com_success
                fail_count += sub_fail + com_fail
                # Record only the branches that actually ran: this path is
                # hardcoded to submissions + comments.
                if sub_success > 0:
                    indexed_tables.add(f"submissions{suffix}")
                if com_success > 0:
                    indexed_tables.add(f"comments{suffix}")
        else:
            for dt in sorted(files_by_type.keys()):
                local_success, local_fail = ingest_classifier_type(dt)
                success_count += local_success
                fail_count += local_fail
                if local_success > 0:
                    indexed_tables.add(f"{dt}{suffix}")

        print(f"[sdp] {classifier_name}: {success_count} success, {skip_count} skipped, {fail_count} failed")

        total_success += success_count
        total_fail += fail_count
        total_skipped += skip_count

    # Create indexes on the classifier tables written this run. Fields come from
    # sr_ml_indexes (profile config, then platform config), keyed by classifier
    # table name. No fallback to sr_indexes/indexes: those name base-table
    # columns the classifier tables do not have.
    indexing_time = 0.0
    should_create_indexes = proc_config.get('create_indexes', True)

    if should_create_indexes and indexed_tables:
        print("\n" + "=" * 60)
        print("CREATING INDEXES")
        print("=" * 60)

        plan = build_sr_index_plan(indexed_tables, config, platform_config, ('sr_ml_indexes',))
        for table in sorted(indexed_tables):
            if table not in plan:
                print(f"[sdp] No indexes configured for {table}, skipping")
            else:
                spec = plan[table]
                parts = [f"{len(spec[t])} {t}" for t in ('bitmap', 'bloomfilter') if spec[t]]
                print(f"[sdp] Queued {' + '.join(parts)} indexes on {database}.{table}")

        t_idx = time.time()
        if plan:
            import threading
            from concurrent.futures import as_completed

            print_lock = threading.Lock()

            def emit(msg):
                with print_lock:
                    print(msg, flush=True)

            poll_interval = proc_config.get('index_poll_interval', 10)

            def _run(table, spec):
                return apply_sr_index_plan(
                    table=table,
                    database=database,
                    spec=spec,
                    host=db_config['host'],
                    port=db_config['port'],
                    user=db_config['user'],
                    password=password,
                    poll_interval=poll_interval,
                    line_prefix=f"[{table}] ",
                    print_fn=emit,
                )

            # Fields within a table build serially (StarRocks allows one schema
            # change per table); tables build in parallel. Capped because the
            # fan-out here is data_types x classifiers, not just data_types.
            with ThreadPoolExecutor(max_workers=min(len(plan), 8)) as pool:
                futures = {pool.submit(_run, t, f): t for t, f in plan.items()}
                for fut in as_completed(futures):
                    table = futures[fut]
                    try:
                        created = fut.result()
                    except Exception as e:
                        print(f"[sdp] Warning: Failed to create indexes on {table}: {e}")
                        continue
                    for index_type in ('bitmap', 'bloomfilter'):
                        if created.get(index_type):
                            print(f"[sdp] Created {index_type} indexes on {table}: "
                                  f"{', '.join(created[index_type])}")
        indexing_time = (time.time() - t_idx) / 60

    # Final summary
    elapsed = (time.time() - start_time) / 60
    print("\n" + "=" * 60)
    print("PIPELINE COMPLETE")
    print("=" * 60)
    print(f"Successful: {total_success}")
    print(f"Skipped:    {total_skipped}")
    print(f"Failed:     {total_fail}")
    print(f"Indexing:   {indexing_time:.2f} minutes")
    print(f"Time:       {elapsed:.2f} minutes")

    return total_fail


def main():
    """Main entry point with optional watch mode."""
    config_dir = "/app/config"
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
