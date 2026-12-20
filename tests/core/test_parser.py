"""Tests for social_data_pipeline.core.parser."""

import pytest
import polars as pl

from social_data_pipeline.core.parser import (
    escape_string,
    escape_string_parquet,
    quote_field,
    get_nested_data,
    flatten_record,
    yaml_type_to_polars,
    build_parquet_schema,
    write_parquet_file,
    BatchedParquetWriter,
    RowTypeCheck,
    RowTypeError,
    WrongKind,
)
from social_data_pipeline.core.config import ConfigurationError


# ── escape_string ───────────────────────────────────────────────────────────

class TestEscapeString:
    def test_backslash(self):
        assert escape_string("a\\b") == "a\\\\b"

    def test_newline(self):
        assert escape_string("a\nb") == "a\\nb"

    def test_carriage_return(self):
        assert escape_string("a\rb") == "a\\rb"

    def test_null_byte_removed(self):
        assert escape_string("a\x00b") == "ab"

    def test_combined(self):
        assert escape_string("a\\\n\r\x00b") == "a\\\\\\n\\rb"

    def test_non_string_passthrough(self):
        assert escape_string(42) == 42
        assert escape_string(None) is None

    def test_empty_string(self):
        assert escape_string("") == ""


# ── escape_string_parquet ───────────────────────────────────────────────────

class TestEscapeStringParquet:
    def test_only_strips_null(self):
        assert escape_string_parquet("a\x00b") == "ab"

    def test_preserves_newlines(self):
        assert escape_string_parquet("a\nb") == "a\nb"

    def test_preserves_backslash(self):
        assert escape_string_parquet("a\\b") == "a\\b"

    def test_non_string_passthrough(self):
        assert escape_string_parquet(3.14) == 3.14


# ── quote_field ─────────────────────────────────────────────────────────────

class TestQuoteField:
    def test_none(self):
        assert quote_field(None) == ""

    def test_empty_string(self):
        assert quote_field("") == ""

    def test_simple_string(self):
        assert quote_field("hello") == '"hello"'

    def test_string_with_quotes(self):
        assert quote_field('say "hi"') == '"say ""hi"""'

    def test_integer(self):
        assert quote_field(42) == "42"

    def test_boolean(self):
        assert quote_field(True) == "True"


# ── get_nested_data ─────────────────────────────────────────────────────────

class TestGetNestedData:
    def test_simple_key(self):
        assert get_nested_data({"a": 1}, "a") == 1

    def test_dot_notation(self):
        assert get_nested_data({"user": {"name": "alice"}}, "user.name") == "alice"

    def test_array_index(self):
        assert get_nested_data({"items": [10, 20, 30]}, "items.1") == 20

    def test_array_to_pipe_string(self):
        assert get_nested_data({"tags": ["a", "b", "c"]}, "tags") == "a|b|c"

    def test_array_skips_none(self):
        assert get_nested_data({"tags": ["a", None, "c"]}, "tags") == "a|c"

    def test_missing_key_returns_none(self):
        assert get_nested_data({"a": 1}, "b") is None

    def test_deep_missing_returns_none(self):
        assert get_nested_data({"a": {"b": 1}}, "a.c.d") is None

    def test_none_intermediate(self):
        assert get_nested_data({"a": None}, "a.b") is None

    def test_array_index_out_of_range(self):
        assert get_nested_data({"items": [1]}, "items.5") is None

    def test_nested_array_access(self):
        data = {"items": [{"id": "x"}, {"id": "y"}]}
        assert get_nested_data(data, "items.0.id") == "x"


# ── RowTypeCheck ────────────────────────────────────────────────────────────

_TYPES = {"integer": "integer", "bigint": "bigint", "float": "float", "boolean": "boolean", "text": "text", "char": ["char", 3], "varchar": ["varchar", 3]}
_VALUES = {"boolean": True, "integer": 1, "float": 1.5, "text": "x", "object": {"a": 1}, "array": [1]}
_ACCEPTS = {"integer": "integer", "bigint": "integer", "float": "float", "boolean": "boolean", "text": "text", "char": "text", "varchar": "text"}


def _mismatch(type_name, value):
    """The (found, expected) of one value checked against one declared type, or None when it fits."""
    check = RowTypeCheck(["v"], {"v": _TYPES[type_name]})
    if check.check([value]):
        assert check.mismatches == {}
        return None
    ((field, found, expected), (count, _example)), = check.mismatches.items()
    assert field == "v" and count == 1
    return found, expected


class TestRowTypeCheck:
    @pytest.mark.parametrize("type_name", list(_TYPES))
    @pytest.mark.parametrize("kind", list(_VALUES))
    def test_only_the_exact_kind_fits(self, type_name, kind):
        # Every kind of value against every type: a bool is not an integer, an int is not a float, a float is not an integer, a number is not a text.
        result = _mismatch(type_name, _VALUES[kind])
        if kind == _ACCEPTS[type_name]:
            assert result is None
        else:
            assert result is not None and result[0] == kind

    @pytest.mark.parametrize("type_name", list(_TYPES))
    def test_none_fits_every_type(self, type_name):
        assert _mismatch(type_name, None) is None

    @pytest.mark.parametrize("type_name, value, found", [
        ("integer", 2**31 - 1, None),
        ("integer", -2**31, None),
        ("integer", 2**31, "integer out of 32-bit range"),
        ("integer", -2**31 - 1, "integer out of 32-bit range"),
        ("bigint", 2**31, None),
        ("bigint", 2**63, "integer out of 64-bit range"),
        ("float", 3.4e38, None),
        ("float", 1e39, "float out of 32-bit range"),
        ("float", float("nan"), "non-finite float"),
        ("float", float("inf"), "non-finite float"),
        ("float", float("-inf"), "non-finite float"),
        ("char", "abc", None),
        ("varchar", "abcd", "text longer than 3"),
        ("char", "abcd", "text longer than 3"),
    ])
    def test_bounds(self, type_name, value, found):
        result = _mismatch(type_name, value)
        assert (result[0] if result else None) == found

    def test_counts_per_field_and_kind_with_one_example(self):
        check = RowTypeCheck(["id", "score", "flag"], {"id": ["varchar", 3], "score": "integer", "flag": "boolean"})
        assert check.check(["a", 1, True])
        assert not check.check(["b", "abc", 1])
        assert not check.check(["c", "def", None])
        assert not check.check(["toolong", 3.9, None])
        check.record_wrong_kind(WrongKind("score", 2, "0 or 1"), "d")
        assert check.mismatches == {
            ("score", "text", "integer"): [2, "'abc' (id b)"],
            ("flag", "integer", "boolean"): [1, "1 (id b)"],
            ("id", "text longer than 3", "varchar(3)"): [1, "'toolong' (id toolong)"],
            ("score", "float", "integer"): [1, "3.9 (id toolong)"],
            ("score", "integer", "0 or 1"): [1, "2 (id d)"],
        }

    def test_example_is_cut_to_100_characters(self):
        check = RowTypeCheck(["body"], {"body": "integer"})
        check.check(["x" * 500])
        ((_, (_, example)),) = check.mismatches.items()
        assert len(example) == 100

    def test_raise_if_any(self, capsys):
        check = RowTypeCheck(["score"], {"score": "integer"})
        check.raise_if_any("f.parquet")
        check.check(["abc"])
        with pytest.raises(RowTypeError, match="f.parquet"):
            check.raise_if_any("f.parquet")
        assert "score" in capsys.readouterr().out

    @pytest.mark.parametrize("field_types", [{}, {"v": "smallint"}, {"v": "varchar"}, {"v": ["varchar", "7"]}, {"v": "char(7)"}])
    def test_a_column_without_a_valid_type_is_refused(self, field_types):
        with pytest.raises(ConfigurationError, match="v"):
            RowTypeCheck(["v"], field_types)

    def test_dotted_column_uses_last_segment(self):
        check = RowTypeCheck(["user.age"], {"age": "integer"})
        assert check.check([3]) and not check.check(["3"])


# ── flatten_record ──────────────────────────────────────────────────────────

class TestFlattenRecord:
    def test_values_are_not_cast(self):
        record = {"id": "abc", "score": "10", "n": 3.9}
        result = flatten_record(record, ["id", "score", "n"])
        assert result == ["abc", "10", 3.9]

    def test_nested_field(self):
        record = {"user": {"name": "alice"}}
        result = flatten_record(record, ["user.name"])
        assert result == ["alice"]

    def test_escaping_applied(self):
        record = {"body": "line1\nline2"}
        result = flatten_record(record, ["body"])
        assert result == ["line1\\nline2"]

    def test_missing_field_returns_none(self):
        record = {"a": 1}
        result = flatten_record(record, ["b"])
        assert result == [None]


# ── yaml_type_to_polars ────────────────────────────────────────────────────

class TestYamlTypeToPolars:
    def test_integer(self):
        assert yaml_type_to_polars("integer") == pl.Int32

    def test_bigint(self):
        assert yaml_type_to_polars("bigint") == pl.Int64

    def test_float(self):
        assert yaml_type_to_polars("float") == pl.Float32

    def test_boolean(self):
        assert yaml_type_to_polars("boolean") == pl.Boolean

    def test_text(self):
        assert yaml_type_to_polars("text") == pl.Utf8

    def test_list_type(self):
        assert yaml_type_to_polars(["char", 7]) == pl.Utf8

    def test_unknown_is_refused(self):
        with pytest.raises(ValueError, match="somethingelse"):
            yaml_type_to_polars("somethingelse")


# ── build_parquet_schema ────────────────────────────────────────────────────

class TestBuildParquetSchema:
    def test_basic(self):
        cols = ["id", "score", "body"]
        types = {"id": ["char", 7], "score": "integer", "body": "text"}
        schema = build_parquet_schema(cols, types)
        assert schema == {"id": pl.Utf8, "score": pl.Int32, "body": pl.Utf8}

    def test_missing_type_is_refused(self):
        with pytest.raises(ConfigurationError, match="unknown"):
            build_parquet_schema(["unknown"], {})


# ── write_parquet_file ──────────────────────────────────────────────────────

class TestWriteParquetFile:
    def test_write_and_read(self, tmp_path):
        out = tmp_path / "test.parquet"
        rows = [{"id": "a", "val": 1}, {"id": "b", "val": 2}]
        cols = ["id", "val"]
        types = {"id": "text", "val": "integer"}
        count = write_parquet_file(rows, cols, types, str(out))
        assert count == 2
        assert out.exists()
        df = pl.read_parquet(out)
        assert df.shape == (2, 2)
        assert df["id"].to_list() == ["a", "b"]
        assert df["val"].to_list() == [1, 2]

    def test_temp_file_cleaned_on_success(self, tmp_path):
        out = tmp_path / "clean.parquet"
        write_parquet_file([{"x": "1"}], ["x"], {"x": "text"}, str(out))
        assert not (tmp_path / "clean.parquet.temp").exists()

    def test_atomic_rename(self, tmp_path):
        """Output should not exist until write completes (atomic)."""
        out = tmp_path / "atomic.parquet"
        write_parquet_file([{"a": "v"}], ["a"], {"a": "text"}, str(out))
        assert out.exists()

    def test_empty_rows(self, tmp_path):
        out = tmp_path / "empty.parquet"
        count = write_parquet_file([], ["x"], {"x": "text"}, str(out))
        assert count == 0
        df = pl.read_parquet(out)
        assert df.shape[0] == 0


# ── BatchedParquetWriter ───────────────────────────────────────────────────

class TestBatchedParquetWriter:
    def test_basic_write(self, tmp_path):
        out = tmp_path / "batched.parquet"
        writer = BatchedParquetWriter(["id", "val"], {"id": "text", "val": "integer"}, str(out), batch_size=2)
        writer.append(["a", 1])
        writer.append(["b", 2])
        writer.append(["c", 3])
        total = writer.close()
        assert total == 3
        df = pl.read_parquet(out)
        assert df.shape == (3, 2)

    def test_auto_flush(self, tmp_path):
        out = tmp_path / "flush.parquet"
        writer = BatchedParquetWriter(["x"], {"x": "text"}, str(out), batch_size=2)
        writer.append(["a"])
        writer.append(["b"])  # triggers flush
        writer.append(["c"])
        total = writer.close()
        assert total == 3

    def test_cleanup_removes_temp(self, tmp_path):
        out = tmp_path / "fail.parquet"
        writer = BatchedParquetWriter(["x"], {"x": "text"}, str(out), batch_size=100)
        writer.append(["a"])
        writer._flush()  # write to temp
        temp = out.with_suffix(out.suffix + ".temp")
        assert temp.exists()
        writer.cleanup()
        assert not temp.exists()
        assert not out.exists()

    def test_close_returns_zero_for_empty(self, tmp_path):
        out = tmp_path / "noop.parquet"
        writer = BatchedParquetWriter(["x"], {"x": "text"}, str(out))
        total = writer.close()
        assert total == 0

    def test_file_carries_declared_widths(self, tmp_path):
        import pyarrow as pa
        import pyarrow.parquet as pq

        out = tmp_path / "widths.parquet"
        columns = ["i", "b", "f", "t", "c", "flag"]
        types = {"i": "integer", "b": "bigint", "f": "float", "t": "text", "c": ["varchar", 2], "flag": "boolean"}
        writer = BatchedParquetWriter(columns, types, str(out))
        assert writer.append([1, 2**40, 0.5, "x", "ab", True])
        writer.close()
        schema = pq.read_schema(out)
        assert [schema.field(c).type for c in columns] == [pa.int32(), pa.int64(), pa.float32(), pa.large_string(), pa.large_string(), pa.bool_()]

    def test_a_mismatch_is_not_written_and_close_leaves_no_file(self, tmp_path):
        out = tmp_path / "bad.parquet"
        writer = BatchedParquetWriter(["x"], {"x": "integer"}, str(out), batch_size=1)
        assert writer.append([1])
        assert not writer.append(["2"])
        assert writer.append([3])
        with pytest.raises(RowTypeError):
            writer.close()
        assert not out.exists()
        assert not out.with_suffix(out.suffix + ".temp").exists()
