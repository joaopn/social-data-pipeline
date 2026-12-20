"""
Custom platform JSON/CSV to CSV/Parquet parsing.

This module provides a simple parser for arbitrary JSON/NDJSON and CSV data
without any platform-specific transformation logic.
Used by all custom/* platforms.
"""

import json
import os
import logging
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor
from typing import Dict, List, Tuple

from ...core.config import ConfigurationError
from ...core.parser import (
    quote_field,
    flatten_record,
    flatten_record_parquet,
    BatchedParquetWriter,
    RowTypeCheck,
    build_parquet_schema,
    PARQUET_ROW_GROUP_SIZE,
)


# Parse errors go to a FileHandler that parse_to_csv adds for one file and removes afterwards, so each data type's errors land in its own log even when one process parses several files (logging.basicConfig only works once).
logger = logging.getLogger(__name__)
logger.setLevel(logging.ERROR)
logger.propagate = False


def transform_json(data: Dict, dataset: str, fields_to_extract: List[str], file_format: str = 'csv') -> List:
    """
    Transform JSON data into a list of extracted values.

    Generic transformation - no platform-specific logic. Values are not cast: RowTypeCheck decides whether they fit their columns.
    """
    _flatten = flatten_record_parquet if file_format == 'parquet' else flatten_record
    return [dataset] + _flatten(data, fields_to_extract)


def _process_csv_input(
    input_file: str,
    output_file: str,
    data_type_config: Dict,
    fields_to_extract: List[str],
    file_format: str = 'csv',
    parquet_row_group_size: int = 0,
    input_csv_delimiter: str = ',',
) -> tuple:
    """Process a CSV input file and write to CSV or Parquet using Polars.

    Uses a lazy Polars scan streamed in batches for robust, memory-bounded CSV
    reading that handles messy CSVs (ragged rows, encoding issues, bad quoting).
    """
    import polars as pl
    import pyarrow.parquet as pq

    dataset = Path(input_file).stem
    output_path = Path(output_file)
    temp_path = output_path.with_suffix(output_path.suffix + '.temp')

    if temp_path.exists():
        print(f"[sdp] Removing incomplete temp file: {temp_path.name}")
        temp_path.unlink()

    columns = ['dataset'] + fields_to_extract
    batch_size = parquet_row_group_size or PARQUET_ROW_GROUP_SIZE
    line_count = 0

    try:
        # Column selection is a projection on the lazy frame (scan_csv has no
        # `columns=`); projection pushdown keeps the unread columns unparsed.
        lazy_frame = pl.scan_csv(
            input_file,
            separator=input_csv_delimiter,
            truncate_ragged_lines=True,
            ignore_errors=True,
            null_values=['', 'NA', 'NULL', 'null', 'None'],
            encoding='utf8-lossy',
        ).select(fields_to_extract)

        # Build Polars schema for type casting
        schema = build_parquet_schema(columns, data_type_config)

        if file_format == 'parquet':
            pq_writer = None
            try:
                for batch in lazy_frame.collect_batches(chunk_size=batch_size):
                    line_count += len(batch)

                    # Add dataset column and reorder
                    batch = batch.with_columns(pl.lit(dataset).alias('dataset'))
                    batch = batch.select(columns)

                    # Cast types per field_types config
                    for col, dtype in schema.items():
                        if col in batch.columns:
                            batch = batch.with_columns(pl.col(col).cast(dtype, strict=False))

                    table = batch.to_arrow()
                    if pq_writer is None:
                        pq_writer = pq.ParquetWriter(str(temp_path), table.schema)
                    pq_writer.write_table(table)

                if pq_writer is not None:
                    pq_writer.close()
                if temp_path.exists():
                    temp_path.rename(output_path)
            except Exception:
                if pq_writer is not None:
                    pq_writer.close()
                if temp_path.exists():
                    temp_path.unlink()
                raise
        else:
            # CSV output: write batches sequentially
            first_batch = True
            try:
                with open(temp_path, 'wb') as outfile:
                    for batch in lazy_frame.collect_batches(chunk_size=batch_size):
                        line_count += len(batch)

                        batch = batch.with_columns(pl.lit(dataset).alias('dataset'))
                        batch = batch.select(columns)

                        for col, dtype in schema.items():
                            if col in batch.columns:
                                batch = batch.with_columns(pl.col(col).cast(dtype, strict=False))

                        batch.write_csv(outfile, include_header=first_batch)
                        first_batch = False

                temp_path.rename(output_path)
            except Exception:
                if temp_path.exists():
                    temp_path.unlink()
                raise

    except Exception:
        if temp_path.exists():
            temp_path.unlink()
        raise

    input_size = os.path.getsize(input_file)
    output_size = os.path.getsize(output_file)

    print(f"[sdp] {Path(input_file).name} -> {Path(output_file).name}")
    print(f"[sdp] Rows: {line_count:,}, Output: {output_size / (1024**3):.2f} GB")

    return input_size, output_file


def _process_parquet_input(
    input_file: str,
    output_file: str,
    data_type_config: Dict,
    fields_to_extract: List[str],
    file_format: str = 'parquet',
    parquet_row_group_size: int = 0,
) -> tuple:
    """Process a Parquet input file: select/rename columns, strip null bytes, write output.

    Reads raw parquet from data/extracted/ (e.g., from HF download), selects columns
    matching fields_to_extract, enforces types, and writes clean output to data/parsed/.
    Analogous to _process_csv_input() for the parquet input format.
    """
    import polars as pl
    import pyarrow.parquet as pq

    dataset = Path(input_file).stem
    output_path = Path(output_file)
    temp_path = output_path.with_suffix(output_path.suffix + '.temp')

    if temp_path.exists():
        print(f"[sdp] Removing incomplete temp file: {temp_path.name}")
        temp_path.unlink()

    columns = ['dataset'] + fields_to_extract
    batch_size = parquet_row_group_size or PARQUET_ROW_GROUP_SIZE
    line_count = 0

    try:
        # Read input parquet lazily for memory-bounded processing
        lf = pl.scan_parquet(input_file)
        available_cols = lf.collect_schema().names()

        # Select only fields that exist in the input file
        select_cols = [f for f in fields_to_extract if f in available_cols]
        missing = set(fields_to_extract) - set(available_cols)
        if missing:
            print(f"[sdp] Warning: fields not in input: {', '.join(sorted(missing))}")

        # Build Polars schema for type casting
        schema = build_parquet_schema(columns, data_type_config)

        # Collect and process
        df = lf.select(select_cols).collect()
        line_count = len(df)

        # Add dataset column
        df = df.with_columns(pl.lit(dataset).alias('dataset'))

        # Add missing fields as null columns
        for f in fields_to_extract:
            if f not in df.columns:
                df = df.with_columns(pl.lit(None).alias(f))

        # Reorder to match expected column order
        df = df.select(columns)

        # Strip null bytes from string columns
        for col in df.columns:
            if df[col].dtype == pl.Utf8 or df[col].dtype == pl.String:
                df = df.with_columns(
                    pl.col(col).str.replace_all('\x00', '').alias(col)
                )

        # Cast types per field_types config
        for col, dtype in schema.items():
            if col in df.columns:
                df = df.with_columns(pl.col(col).cast(dtype, strict=False))

        if file_format == 'parquet':
            # Write as parquet with row groups
            table = df.to_arrow()
            with pq.ParquetWriter(str(temp_path), table.schema) as writer:
                writer.write_table(table, row_group_size=batch_size)
            temp_path.rename(output_path)
        else:
            # Write as CSV
            df.write_csv(temp_path, include_header=True)
            temp_path.rename(output_path)

    except Exception:
        if temp_path.exists():
            temp_path.unlink()
        raise

    input_size = os.path.getsize(input_file)
    output_size = os.path.getsize(output_file)

    print(f"[sdp] {Path(input_file).name} -> {Path(output_file).name}")
    print(f"[sdp] Rows: {line_count:,}, Output: {output_size / (1024**3):.2f} GB")

    return input_size, output_file


def process_single_file(
    input_file: str,
    output_file: str,
    data_type: str,
    data_type_config: Dict,
    fields_to_extract: List[str],
    file_format: str = 'csv',
    parquet_row_group_size: int = 0,
    input_format: str = 'ndjson',
    input_csv_delimiter: str = ',',
) -> tuple:
    """
    Process a single input file and write to CSV or Parquet.

    Supports NDJSON (default), CSV, and Parquet input formats.
    Uses a .temp file during writing and renames to final name on success.

    NDJSON input: every row passes RowTypeCheck; a row with a value that does not match its column is counted and not written, and reading goes on to the end of the file. When anything was counted, the counts are printed, the temp file is removed and RowTypeError is raised.
    """
    if input_format == 'parquet':
        return _process_parquet_input(
            input_file, output_file, data_type_config, fields_to_extract,
            file_format, parquet_row_group_size,
        )
    if input_format == 'csv':
        return _process_csv_input(
            input_file, output_file, data_type_config, fields_to_extract,
            file_format, parquet_row_group_size, input_csv_delimiter,
        )

    # NDJSON input path (unchanged)
    dataset = Path(input_file).stem

    output_path = Path(output_file)
    temp_path = output_path.with_suffix(output_path.suffix + '.temp')

    # Clean up any leftover temp file from interrupted run
    if temp_path.exists():
        print(f"[sdp] Removing incomplete temp file: {temp_path.name}")
        temp_path.unlink()

    line_count = 0
    error_count = 0

    # Get column names for header
    columns = ['dataset'] + fields_to_extract

    try:
        if file_format == 'parquet':
            # Parquet: stream rows via BatchedParquetWriter (bounded memory)
            writer_kwargs = {}
            if parquet_row_group_size:
                writer_kwargs['batch_size'] = parquet_row_group_size
            writer = BatchedParquetWriter(columns, data_type_config, str(output_path), **writer_kwargs)
            try:
                with open(input_file, 'r', encoding='utf-8', errors='replace') as infile:
                    for line in infile:
                        cleaned_line = line.replace('\x00', '')
                        if not cleaned_line.strip():
                            continue
                        try:
                            data = json.loads(cleaned_line)
                            values = transform_json(data, dataset, fields_to_extract, file_format='parquet')
                            if writer.append(values):
                                line_count += 1
                        except json.JSONDecodeError as e:
                            error_count += 1
                            logger.error(f"Failed to decode line in {input_file}: {cleaned_line[:100]}... Error: {e}")
                            continue
                writer.close()
            except Exception:
                writer.cleanup()
                raise

        else:
            # CSV: original row-by-row write
            check = RowTypeCheck(columns, data_type_config)
            header_row = ','.join(columns)
            with open(input_file, 'r', encoding='utf-8', errors='replace') as infile, \
                 open(temp_path, 'w', newline='', encoding='utf-8') as outfile:

                outfile.write(header_row + '\n')

                for line in infile:
                    cleaned_line = line.replace('\x00', '')
                    if not cleaned_line.strip():
                        continue
                    try:
                        data = json.loads(cleaned_line)
                        csv_data = transform_json(data, dataset, fields_to_extract)
                        if check.check(csv_data):
                            csv_row = ','.join(map(quote_field, csv_data))
                            outfile.write(csv_row + '\n')
                            line_count += 1
                    except json.JSONDecodeError as e:
                        error_count += 1
                        logger.error(f"Failed to decode line in {input_file}: {cleaned_line[:100]}... Error: {e}")
                        continue

            check.raise_if_any(output_path.name)
            temp_path.rename(output_path)

    except Exception:
        if temp_path.exists():
            temp_path.unlink()
        raise

    input_size = os.path.getsize(input_file)
    output_size = os.path.getsize(output_file)

    print(f"[sdp] {Path(input_file).name} -> {Path(output_file).name}")
    print(f"[sdp] Rows: {line_count:,}, Errors: {error_count}, Output: {output_size / (1024**3):.2f} GB")

    return input_size, output_file


def parse_to_csv(
    input_file: str,
    output_dir: str,
    data_type: str,
    platform_config: Dict,
    use_type_subdir: bool = True
) -> str:
    """
    Parse a JSON/NDJSON or CSV file to CSV or Parquet.

    Output format is determined by platform_config['file_format'] (default: 'csv').
    Input format is determined by platform_config['input_format'] (default: 'ndjson').
    """
    output_dir = Path(output_dir)
    if use_type_subdir:
        output_dir = output_dir / data_type
    output_dir.mkdir(parents=True, exist_ok=True)

    # Extract fields and types from platform config
    field_types = platform_config.get('field_types', {})
    if not field_types:
        raise ConfigurationError("No field_types configured in platform config")

    fields_to_extract = platform_config.get('fields', {}).get(data_type, [])
    if not fields_to_extract:
        raise ConfigurationError(f"No fields configured for data type: {data_type}")

    file_format = platform_config.get('file_format', 'csv')
    input_format = platform_config.get('input_format', 'ndjson')
    input_csv_delimiter = platform_config.get('input_csv_delimiter', ',')

    # Configure logging
    log_filename = output_dir / f"parsing_errors_{data_type}.log"

    # Determine output filename — strip known extensions from input name to avoid
    # double extensions (e.g., data_2024.csv.parquet, data_2024.parquet.parquet)
    input_path = Path(input_file)
    stem = input_path.name
    if stem.endswith(('.csv', '.json', '.parquet')):
        stem = Path(stem).stem
    ext = '.parquet' if file_format == 'parquet' else '.csv'
    output_file = output_dir / f"{stem}{ext}"

    parquet_row_group_size = platform_config.get('parquet_row_group_size', 0)

    log_handler = logging.FileHandler(str(log_filename))
    log_handler.setFormatter(logging.Formatter('%(asctime)s:%(levelname)s:%(message)s'))
    logger.addHandler(log_handler)
    try:
        # Process the file
        _, output_path = process_single_file(
            input_file=str(input_path),
            output_file=str(output_file),
            data_type=data_type,
            data_type_config=field_types,
            fields_to_extract=fields_to_extract,
            file_format=file_format,
            parquet_row_group_size=parquet_row_group_size,
            input_format=input_format,
            input_csv_delimiter=input_csv_delimiter,
        )
    finally:
        logger.removeHandler(log_handler)
        log_handler.close()

    # Clean up empty log file
    try:
        if log_filename.exists() and log_filename.stat().st_size == 0:
            log_filename.unlink()
    except Exception:
        pass

    return output_path


def _parse_file_worker(args: Tuple[str, str, str, Dict]) -> Tuple[str, str, str]:
    """Worker function for parallel parsing."""
    input_file, output_dir, data_type, platform_config = args
    output_path = parse_to_csv(input_file, output_dir, data_type, platform_config)
    return input_file, output_path, data_type


def parse_files_parallel(
    files: List[Tuple[str, str]],
    output_dir: str,
    platform_config: Dict,
    workers: int
) -> List[Tuple[str, str]]:
    """Parse multiple JSON files to CSV/Parquet in parallel."""
    if not files:
        return []

    print(f"[sdp] Starting parallel parsing with up to {workers} workers for {len(files)} files")

    worker_args = [
        (input_file, output_dir, data_type, platform_config)
        for input_file, data_type in files
    ]

    results = []
    with ProcessPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(_parse_file_worker, args) for args in worker_args]

        for (input_path, _), future in zip(files, futures):
            try:
                input_file, output_path, data_type = future.result()
                results.append((output_path, data_type))
            except Exception as e:
                print(f"[sdp] Error parsing {Path(input_path).name}: {e}")
                raise

    print(f"[sdp] Parallel parsing complete: {len(results)} files processed")
    return results
