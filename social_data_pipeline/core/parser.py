"""
Generic JSON to CSV/Parquet parsing utilities.

This module contains shared utilities used by all platform-specific parsers.
Platform-specific logic (like Reddit's waterfall algorithm) lives in platforms/*.
"""

import math
from pathlib import Path
from typing import Dict, List, Any

from .config import ConfigurationError, FIELD_TYPE_FORMS, parse_field_type


def escape_string(value: str) -> str:
    """Escape special characters in a string value for CSV output."""
    if isinstance(value, str):
        return value.replace('\\', '\\\\').replace('\n', '\\n').replace('\r', '\\r').replace('\u0000', '')
    return value


def quote_field(field: Any) -> str:
    """Quote a field value for CSV formatting."""
    if field is None:
        return ''
    elif isinstance(field, str) and field:
        escaped_field = field.replace('"', '""')
        return f'"{escaped_field}"'
    return str(field)


def get_nested_data(data: Dict, field: str) -> Any:
    """
    Retrieve nested data from a dictionary using dot notation.
    
    Supports:
    - Simple nested access: 'user.name' -> data['user']['name']
    - Array index access: 'items.0.id' -> data['items'][0]['id']
    - Arrays are converted to pipe-separated strings
    
    Args:
        data: Source dictionary
        field: Dot-separated field path (e.g., 'user.profile.name')
        
    Returns:
        The nested value, or None if not found.
        Arrays are returned as pipe-separated strings.
    """
    keys = field.split('.')
    current = data
    
    for key in keys:
        if current is None:
            return None
        if isinstance(current, dict) and key in current:
            current = current[key]
        elif isinstance(current, list) and key.isdigit():
            # Array index access
            idx = int(key)
            current = current[idx] if 0 <= idx < len(current) else None
        else:
            return None
    
    # Convert arrays to pipe-separated string
    if isinstance(current, list):
        return '|'.join(str(item) for item in current if item is not None)
    
    return current


def flatten_record(record: Dict, fields: List[str]) -> List[Any]:
    """
    Generic JSON to CSV row conversion.

    Extracts the given fields from a JSON record with CSV escaping of text, and returns the values as the JSON reader produced them; RowTypeCheck decides whether they fit their columns.

    Args:
        record: Source JSON object as dict
        fields: List of field names to extract (supports dot notation)

    Returns:
        List of extracted values
    """
    row = []
    for field in fields:
        value = get_nested_data(record, field)
        if isinstance(value, str):
            value = escape_string(value)
        row.append(value)
    return row


def write_csv_row(values: List[Any]) -> str:
    """Convert a list of values to a CSV row string."""
    return ','.join(map(quote_field, values))


# ---------------------------------------------------------------------------
# Parquet support
# ---------------------------------------------------------------------------

def escape_string_parquet(value: str) -> str:
    """Escape string for parquet output — only strips null bytes."""
    if isinstance(value, str):
        return value.replace('\u0000', '')
    return value


def _column_type(column: str, field_types: Dict) -> tuple:
    """The (name, N) type of a written column, looked up by the last segment of a dotted name. Raises ConfigurationError when the column has no type or its type is not one of the seven forms."""
    type_key = column.split('.')[-1]
    if type_key not in field_types:
        raise ConfigurationError(f"column '{column}' has no entry '{type_key}' in field_types (one of {FIELD_TYPE_FORMS})")
    try:
        return parse_field_type(field_types[type_key])
    except ValueError as e:
        raise ConfigurationError(f"field_types.{type_key} for column '{column}': {e}") from e


def yaml_type_to_polars(type_def):
    """Map a YAML type definition to a Polars dtype.

    Args:
        type_def: 'integer' (Int32), 'bigint' (Int64), 'float' (Float32), 'boolean', 'text', or ['char', N] / ['varchar', N] (text)

    Returns:
        Polars DataType

    Raises:
        ValueError: If type_def is not one of the seven field type forms
    """
    import polars as pl
    name, _ = parse_field_type(type_def)
    return {
        'integer': pl.Int32,
        'bigint': pl.Int64,
        'float': pl.Float32,
        'boolean': pl.Boolean,
        'text': pl.Utf8,
        'char': pl.Utf8,
        'varchar': pl.Utf8,
    }[name]


def build_parquet_schema(columns: List[str], field_types: Dict) -> dict:
    """Build a column→dtype mapping for a Polars DataFrame from YAML field_types, each column typed by the last segment of its name. Raises ConfigurationError for a column without a valid type."""
    schema = {}
    for col in columns:
        _column_type(col, field_types)
        schema[col] = yaml_type_to_polars(field_types[col.split('.')[-1]])
    return schema


# ---------------------------------------------------------------------------
# Row type check
# ---------------------------------------------------------------------------

_INT32_MIN, _INT32_MAX = -2**31, 2**31 - 1
_INT64_MIN, _INT64_MAX = -2**63, 2**63 - 1
_FLOAT32_MAX = 3.4028234663852886e+38

_KIND_NAMES = {bool: 'boolean', int: 'integer', float: 'float', str: 'text', dict: 'object', list: 'array'}


def _kind_of(value) -> str:
    return _KIND_NAMES.get(type(value), type(value).__name__)


class WrongKind(ValueError):
    """A source value that a named rule of a platform parser does not accept: carries the field, the value and what the rule expected."""

    def __init__(self, field: str, value: Any, expected: str):
        self.field = field
        self.value = value
        self.expected = expected
        super().__init__(f"{field}: {value!r} is not {expected}")


class RowTypeError(Exception):
    """Raised at the end of a file when any value did not match its column's declared type; the file's output is not written."""


class RowTypeCheck:
    """
    The check every written row passes: each value is None or exactly the Python type of its column's declared type.

    integer and bigint take an int (not a bool) within the signed 32-bit or 64-bit range, float a finite float within the 32-bit float range, boolean a bool, text a str, char and varchar a str of at most N characters. Nothing is converted.

    check(values) returns False for a row with a mismatch and counts each mismatch per field, kind of value found and expected type, with one example; record_wrong_kind counts a WrongKind from a platform parser's named rule in the same tally. raise_if_any, called when the file ends, prints the counts as a table and raises RowTypeError.
    """

    def __init__(self, columns: List[str], field_types: Dict):
        self._columns = list(columns)
        # Per column: (exact type, low bound, high bound, bound the length instead of the value, declared type, label of a value of the right type out of bounds)
        specs = []
        for column in self._columns:
            name, length = _column_type(column, field_types)
            if name == 'integer':
                spec = (int, _INT32_MIN, _INT32_MAX, False, name, 'integer out of 32-bit range')
            elif name == 'bigint':
                spec = (int, _INT64_MIN, _INT64_MAX, False, name, 'integer out of 64-bit range')
            elif name == 'float':
                spec = (float, -_FLOAT32_MAX, _FLOAT32_MAX, False, name, 'float out of 32-bit range')
            elif name == 'boolean':
                spec = (bool, None, None, False, name, None)
            elif name == 'text':
                spec = (str, None, None, False, name, None)
            else:
                spec = (str, 0, length, True, f"{name}({length})", f"text longer than {length}")
            specs.append(spec)
        self._specs = specs
        self._id_index = self._columns.index('id') if 'id' in self._columns else None
        # (field, found, expected) -> [count, example]
        self.mismatches: Dict[tuple, list] = {}

    def check(self, values) -> bool:
        """True when every value of the row (in column order) fits its column; otherwise count each mismatch and return False."""
        for value, spec in zip(values, self._specs):
            if value is None:
                continue
            if type(value) is spec[0]:
                low = spec[1]
                if low is None:
                    continue
                if low <= (len(value) if spec[3] else value) <= spec[2]:
                    continue
            return self._record_row(values)
        return True

    def _record_row(self, values) -> bool:
        record_id = values[self._id_index] if self._id_index is not None else None
        for column, value, spec in zip(self._columns, values, self._specs):
            if value is None:
                continue
            if type(value) is not spec[0]:
                found = _kind_of(value)
            elif spec[1] is not None and not spec[1] <= (len(value) if spec[3] else value) <= spec[2]:
                found = 'non-finite float' if spec[0] is float and not math.isfinite(value) else spec[5]
            else:
                continue
            self._add(column, found, spec[4], value, record_id)
        return False

    def record_wrong_kind(self, error: WrongKind, record_id: Any = None) -> None:
        """Count a value refused by a platform parser's named rule, under its field."""
        self._add(error.field, _kind_of(error.value), error.expected, error.value, record_id)

    def _add(self, field: str, found: str, expected: str, value: Any, record_id: Any) -> None:
        key = (field, found, expected)
        entry = self.mismatches.get(key)
        if entry is not None:
            entry[0] += 1
            return
        example = repr(value)[:100]
        if record_id is not None:
            example += f" (id {str(record_id)[:100]})"
        self.mismatches[key] = [1, example]

    def raise_if_any(self, label: str) -> None:
        """At the end of a file: when any mismatch was counted, print the counts as a table and raise RowTypeError."""
        if not self.mismatches:
            return
        rows = [(field, found, expected, f"{count:,}", example) for (field, found, expected), (count, example) in self.mismatches.items()]
        header = ('field', 'found', 'expected', 'count', 'example')
        widths = [max(len(row[i]) for row in rows + [header]) for i in range(4)]
        total = sum(count for count, _ in self.mismatches.values())
        print(f"[sdp] {label}: {total:,} values do not match their column types; the file is not written")
        for row in [header] + rows:
            print("[sdp]   " + "  ".join(row[i].ljust(widths[i]) if i != 3 else row[i].rjust(widths[i]) for i in range(4)) + "  " + row[4])
        raise RowTypeError(f"{label}: {total:,} values do not match their column types ({len(rows)} kinds, table above); no output written")


PARQUET_ROW_GROUP_SIZE = 1_000_000
"""Default number of rows per Parquet row-group.

Matches the conventional 1M-row size used by Spark/Hive/DuckDB.
Configurable per-source via ``parquet_row_group_size`` in platform.yaml."""


class BatchedParquetWriter:
    """Incrementally writes rows to a Parquet file via PyArrow row-groups.

    Every row passes the writer's RowTypeCheck (``writer.check``); a row with a mismatch is counted there and not written, and ``close`` raises RowTypeError, leaving no file, when any was counted.

    Accumulates rows up to *batch_size*, converts to a Polars DataFrame,
    writes as a row-group through PyArrow's ParquetWriter, then discards the
    batch.  This keeps memory bounded regardless of total file size.

    Usage::

        writer = BatchedParquetWriter(columns, field_types, output_path)
        for values in stream:
            writer.append(values)   # values in column order
        writer.close()          # checks the counts, flushes remaining rows + atomic rename
    """

    def __init__(
        self,
        columns: List[str],
        field_types: Dict,
        output_path: str,
        batch_size: int = PARQUET_ROW_GROUP_SIZE,
    ):
        self._columns = columns
        self.check = RowTypeCheck(columns, field_types)
        self._schema = build_parquet_schema(columns, field_types)
        self._output_path = Path(output_path)
        self._temp_path = self._output_path.with_suffix(
            self._output_path.suffix + '.temp'
        )
        self._batch_size = batch_size
        self._buffer: List[List[Any]] = []
        self._pq_writer = None
        self._total_rows = 0

        if self._temp_path.exists():
            self._temp_path.unlink()

    # ------------------------------------------------------------------

    def append(self, values: List[Any]) -> bool:
        """Add one row, its values in column order, when it passes the row check; returns whether it was added.  Flushes automatically when batch is full."""
        if not self.check.check(values):
            return False
        self._buffer.append(values)
        if len(self._buffer) >= self._batch_size:
            self._flush()
        return True

    def _flush(self) -> None:
        if not self._buffer:
            return

        import polars as pl
        import pyarrow.parquet as pq

        df = pl.DataFrame(self._buffer, schema=self._schema, orient='row')
        table = df.to_arrow()

        if self._pq_writer is None:
            self._pq_writer = pq.ParquetWriter(str(self._temp_path), table.schema,
                                               compression='zstd')
        self._pq_writer.write_table(table)

        self._total_rows += len(self._buffer)
        self._buffer.clear()

    def close(self) -> int:
        """Flush remaining rows, close writer, atomic-rename to final path.

        Raises RowTypeError, removing the temp file, when the row check counted any mismatch.
        Returns the total number of rows written.
        """
        try:
            self.check.raise_if_any(self._output_path.name)
            self._flush()
            if self._pq_writer is not None:
                self._pq_writer.close()
                self._pq_writer = None
            if self._temp_path.exists():
                self._temp_path.rename(self._output_path)
        except Exception:
            self.cleanup()
            raise
        return self._total_rows

    def cleanup(self) -> None:
        """Close writer and remove temp file (for error paths)."""
        if self._pq_writer is not None:
            self._pq_writer.close()
            self._pq_writer = None
        if self._temp_path.exists():
            self._temp_path.unlink()


def write_parquet_file(
    rows: List[Dict[str, Any]],
    columns: List[str],
    field_types: Dict,
    output_path: str,
) -> int:
    """Write a list of row dicts as a Parquet file with proper dtypes.

    Uses a temp file + atomic rename.  Returns the number of rows written.

    NOTE: For large files, prefer ``BatchedParquetWriter`` which streams
    rows to disk incrementally without holding everything in memory.
    """
    import polars as pl
    output_path = Path(output_path)
    temp_path = output_path.with_suffix(output_path.suffix + '.temp')

    if temp_path.exists():
        temp_path.unlink()

    schema = build_parquet_schema(columns, field_types)

    try:
        df = pl.DataFrame(rows, schema=schema, orient='row')
        df.write_parquet(temp_path, compression='zstd')
        temp_path.rename(output_path)
    except Exception:
        if temp_path.exists():
            temp_path.unlink()
        raise

    return len(rows)


def flatten_record_parquet(record: Dict, fields: List[str]) -> List[Any]:
    """Like flatten_record but uses parquet escaping (null-byte strip only)."""
    row = []
    for field in fields:
        value = get_nested_data(record, field)
        if isinstance(value, str):
            value = escape_string_parquet(value)
        row.append(value)
    return row
