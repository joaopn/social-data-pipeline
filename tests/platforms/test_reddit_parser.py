"""Tests for Reddit platform parser."""

import csv
import json
import os
import shutil
from collections import Counter

import pytest
import yaml

from social_data_pipeline.core.config import ConfigurationError
from social_data_pipeline.core.parser import RowTypeError, WrongKind
from social_data_pipeline.platforms.reddit.parser import (
    base36_to_int,
    determine_removal_status,
    get_all_columns,
    transform_json,
    parse_files_parallel,
    parse_to_csv,
    process_single_file,
)


def _dump(reddit_fixtures_dir, tmp_path, name):
    """Copy a fixture to a file named like a real dump (RC_2024-01, no extension), so that dataset is the 7-character month."""
    (tmp_path / "in").mkdir(exist_ok=True)
    return shutil.copy(reddit_fixtures_dir / f"{name}.ndjson", tmp_path / "in" / name)


# ============================================================================
# base36_to_int
# ============================================================================


class TestBase36ToInt:
    @pytest.mark.parametrize("value, expected", [("1a", 46), ("abc", 13368), ("0", 0), ("zzzzzz", 2176782335), ("z", 35), (None, None)])
    def test_reads_lowercase_base36(self, value, expected):
        assert base36_to_int(value) == expected

    @pytest.mark.parametrize("value", ["", "!!!", "ABC", "-1a", " 1a", "1_a", 46])
    def test_refuses_anything_else(self, value):
        with pytest.raises(ValueError, match="id"):
            base36_to_int(value)


# ============================================================================
# determine_removal_status
# ============================================================================


class TestDetermineRemovalStatus:
    """Test the waterfall algorithm priority levels."""

    def test_priority1_meta_removal_type(self):
        data = {"_meta": {"removal_type": "moderator"}}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "moderator"

    def test_priority1_meta_removal_type_passthrough(self):
        data = {"_meta": {"removal_type": "content_takedown"}}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "content_takedown"

    def test_priority2_was_deleted_later_with_no_type(self):
        """was_deleted_later alone defaults to 'deleted'."""
        data = {"_meta": {"was_deleted_later": True}}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "deleted"

    def test_priority2_was_deleted_later_with_later_priority(self):
        """was_deleted_later marks deleted, but type comes from later priority."""
        data = {"_meta": {"was_deleted_later": True}, "spam": True}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "reddit"

    def test_priority3_removed_by_category_deleted(self):
        data = {"removed_by_category": "deleted"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "deleted"

    def test_priority3_removed_by_category_author(self):
        data = {"removed_by_category": "author"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "author"

    def test_priority3_removed_by_category_moderator(self):
        data = {"removed_by_category": "moderator"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "moderator"

    def test_priority3_removed_by_category_anti_evil_ops(self):
        data = {"removed_by_category": "anti_evil_ops"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "anti_evil_ops"

    def test_priority3_removed_by_category_admin(self):
        data = {"removed_by_category": "admin"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "admin"

    def test_priority3_removed_by_category_automod_filtered(self):
        data = {"removed_by_category": "automod_filtered"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "automod_filtered"

    def test_priority3_removed_by_category_unknown(self):
        data = {"removed_by_category": "Some_New_Category"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "some_new_category"

    def test_priority4_spam_true(self):
        data = {"spam": True}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "reddit"

    def test_priority4_spam_false_skipped(self):
        """spam=False should not trigger."""
        data = {"spam": False}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is False
        assert removal_type is None

    def test_priority5_removed_true(self):
        data = {"removed": True}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "removed"

    def test_priority6_banned_by_true(self):
        data = {"banned_by": True}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "reddit"

    def test_priority6_banned_by_string_true(self):
        data = {"banned_by": "true"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "reddit"

    def test_priority6_banned_by_automoderator(self):
        data = {"banned_by": "AutoModerator"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "automod_filtered"

    def test_priority6_banned_by_other_string(self):
        data = {"banned_by": "some_mod_user"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "moderator"

    def test_priority6_banned_by_skipped_values(self):
        """None, empty string, and False should be skipped."""
        for value in [None, "", False]:
            data = {"banned_by": value}
            is_deleted, removal_type = determine_removal_status(data)
            assert is_deleted is False, f"banned_by={value!r} should not trigger"

    def test_priority7_body_removed(self):
        data = {"body": "[removed]"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "removed"

    def test_priority7_selftext_deleted(self):
        data = {"selftext": "[deleted]"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "deleted"

    def test_priority8_author_deleted(self):
        data = {"author": "[deleted]"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is True
        assert removal_type == "deleted"

    def test_not_removed(self):
        data = {"author": "normal_user", "body": "a normal comment"}
        is_deleted, removal_type = determine_removal_status(data)
        assert is_deleted is False
        assert removal_type is None

    def test_priority_ordering_p1_wins_over_p3(self):
        """Priority 1 (_meta.removal_type) wins over priority 3 (removed_by_category)."""
        data = {
            "_meta": {"removal_type": "content_takedown"},
            "removed_by_category": "moderator",
        }
        is_deleted, removal_type = determine_removal_status(data)
        assert removal_type == "content_takedown"

    def test_priority_ordering_p3_wins_over_p7(self):
        """Priority 3 (removed_by_category) wins over text markers."""
        data = {
            "removed_by_category": "reddit",
            "body": "[deleted]",
        }
        is_deleted, removal_type = determine_removal_status(data)
        assert removal_type == "reddit"

    @pytest.mark.parametrize("data, expected", [
        ({"_meta": {"removal_type": "deleted"}}, "deleted"),
        ({"_meta": {"removal_type": "author"}}, "author"),
        ({"_meta": {"removal_type": "removed"}}, "removed"),
        ({"_meta": {"removal_type": "removed by reddit"}}, "reddit"),
        ({"_meta": {"removal_type": "anti_evil_ops"}}, "anti_evil_ops"),
        ({"_meta": {"removal_type": "Trademark_Takedown"}}, "trademark_takedown"),
        ({"_meta": {"removal_type": "", "was_deleted_later": True}}, "deleted"),
        ({"_meta": None, "removed_by_category": "moderator"}, "moderator"),
        ({"removed_by_category": "", "body": "[removed]"}, "removed"),
        ({"removed_by_category": "removed by reddit"}, "removed by reddit"),
        ({"spam": True}, "reddit"),
        ({"removed": True}, "removed"),
        ({"banned_by": True}, "reddit"),
        ({"banned_by": "TRUE"}, "reddit"),
        ({"banned_by": "automoderator"}, "automod_filtered"),
        ({"banned_by": "some_mod"}, "moderator"),
        ({"selftext": "[removed]"}, "removed"),
        ({"body": "[deleted]"}, "deleted"),
        ({"author": "[deleted]"}, "deleted"),
        ({"body": None, "author": None, "spam": None, "removed": False, "banned_by": None}, None),
    ])
    def test_removal_names(self, data, expected):
        assert determine_removal_status(data) == (expected is not None, expected)

    @pytest.mark.parametrize("data, field", [
        ({"_meta": ["removed"]}, "_meta"),
        ({"_meta": {"removal_type": 1}}, "_meta.removal_type"),
        ({"_meta": {"was_deleted_later": "false"}}, "_meta.was_deleted_later"),
        ({"removed_by_category": 3}, "removed_by_category"),
        ({"spam": 1}, "spam"),
        ({"removed": "true"}, "removed"),
        ({"banned_by": 0}, "banned_by"),
        ({"body": 5}, "body"),
        ({"author": ["x"]}, "author"),
    ])
    def test_wrong_kind_raises(self, data, field):
        with pytest.raises(ValueError, match=field):
            determine_removal_status(data)


# ============================================================================
# get_all_columns
# ============================================================================


class TestGetAllColumns:
    def test_basic(self):
        # retrieved_utc lives in YAML fields:, not parser MANDATORY_FIELDS
        # (so the DB column stays nullable for old Arctic Shift dumps).
        result = get_all_columns("comments", ["retrieved_utc", "author", "body", "score"])
        assert result == ["dataset", "id", "retrieved_utc", "author", "body", "score"]

    def test_empty_fields(self):
        result = get_all_columns("submissions", [])
        assert result == ["dataset", "id"]


# ============================================================================
# transform_json
# ============================================================================


class TestTransformJson:
    def test_basic_comment(self):
        data = {
            "id": "abc123",
            "author": "TestUser",
            "body": "Hello world",
            "subreddit": "Python",
            "score": 42,
            "created_utc": 1704067200,
            "retrieved_utc": 1704153600,
        }
        # retrieved_utc is now a regular YAML field (not parser-mandatory)
        # so callers must list it explicitly to keep it in the column list.
        fields = ["retrieved_utc", "created_utc", "author", "body", "subreddit", "score"]
        result = transform_json(data, "2024-01", fields)
        # [dataset, id, retrieved_utc, created_utc, author, body, subreddit, score]
        assert result[0] == "2024-01"
        assert result[1] == "abc123"  # id
        assert result[2] == 1704153600  # retrieved_utc
        assert result[3] == 1704067200  # created_utc
        assert result[4] == "testuser"  # author lowercased
        assert result[6] == "python"  # subreddit lowercased

    def test_retrieved_utc_fallback_from_retrieved_on(self):
        data = {
            "id": "abc",
            "author": "user",
            "subreddit": "test",
            "retrieved_on": 12345,
        }
        result = transform_json(data, "2024-01", ["retrieved_utc", "author"])
        # retrieved_utc should come from retrieved_on
        assert result[2] == 12345

    def test_meta_retrieved_2nd_on(self):
        data = {
            "id": "abc",
            "author": "user",
            "subreddit": "test",
            "retrieved_utc": 11111,
            "_meta": {"retrieved_2nd_on": 22222},
        }
        result = transform_json(data, "2024-01", ["retrieved_utc", "author"])
        # retrieved_utc overridden by _meta.retrieved_2nd_on
        assert result[2] == 22222

    def test_id10_computation(self):
        data = {
            "id": "1a",
            "author": "user",
            "subreddit": "test",
            "retrieved_utc": 1000,
        }
        result = transform_json(data, "2024-01", ["id10"])
        # [dataset, id, id10] — retrieved_utc not requested, so not emitted.
        # id10 = base36_to_int("1a") = 46
        assert result[2] == 46

    def test_is_available_and_removal_type(self):
        data = {
            "id": "abc",
            "author": "user",
            "subreddit": "test",
            "retrieved_utc": 1000,
            "spam": True,
        }
        result = transform_json(data, "2024-01", ["is_available", "removal_type"])
        # [dataset, id, is_available, removal_type] — spam=True -> (False, 'reddit').
        assert result[2] is False
        assert result[3] == "reddit"


class TestRedditValues:
    @pytest.mark.parametrize("field, record, expected", [
        ("created_utc", {"created_utc": "1199145600"}, 1199145600),
        ("created_utc", {"created_utc": 1199145600}, 1199145600),
        ("created_utc", {"created_utc": "1500000000.0"}, "1500000000.0"),
        ("created_utc", {"created_utc": 1682899200.0}, 1682899200),
        ("created_utc", {"created_utc": 1682899200.5}, 1682899200.5),
        ("upvote_ratio", {"upvote_ratio": 1}, 1.0),
        ("upvote_ratio", {"upvote_ratio": 0.93}, 0.93),
        ("upvote_ratio", {"upvote_ratio": True}, True),
        ("parent_id", {"parent_id": 32053427645, "link_id": "t3_abc"}, "t1_eq3s725"),
        ("parent_id", {"parent_id": 32053427645, "link_id": "t3_eq3s725"}, "t3_eq3s725"),
        ("parent_id", {"parent_id": "t1_eq3s725"}, "t1_eq3s725"),
        ("controversiality", {"controversiality": 0}, False),
        ("controversiality", {"controversiality": 1}, True),
        ("controversiality", {"controversiality": None}, None),
    ])
    def test_named_conversions(self, field, record, expected):
        # Nothing is cast after the named rules: the value reaches the row exactly as the rule hands it on.
        result = transform_json({"id": "abc", **record}, "2024-01", [field])
        assert result[2] == expected and type(result[2]) is type(expected)

    def test_controversiality_other_than_0_or_1_is_refused(self):
        with pytest.raises(ValueError, match="controversiality.*2"):
            transform_json({"id": "abc", "controversiality": 2}, "2024-01", ["controversiality"])

    def test_missing_subreddit_and_author_stay_missing(self):
        result = transform_json({"id": "abc", "author": None}, "2024-01", ["subreddit", "author", "removal_type"])
        assert result[2:] == [None, None, None]

    @pytest.mark.parametrize("record, expected, zeros", [
        ({"retrieved_utc": None, "retrieved_on": 12345}, 12345, 0),
        ({"_meta": {"retrieved_2nd_on": 0}, "retrieved_utc": 11111}, 11111, 1),
        ({"_meta": {"retrieved_2nd_on": None}, "retrieved_on": 12345}, 12345, 0),
        ({}, None, 0),
    ])
    def test_retrieved_utc_levels(self, record, expected, zeros):
        counter = Counter()
        result = transform_json({"id": "abc", **record}, "2024-01", ["retrieved_utc"], counter=counter)
        assert result[2] == expected
        assert counter["retrieved_2nd_on_zero"] == zeros


class TestEditedAdAndCrosspost:
    """Bug classes: a category stored as a number code (edited as 0/1), a missing edited given a value, a time with a fraction cut to whole seconds, an ad mark lost because its value is false."""

    @pytest.mark.parametrize("meta", [{}, {"_meta": {"is_edited": True}}], ids=["no_meta", "meta_is_edited"])
    @pytest.mark.parametrize("edited, plain, with_meta", [
        ({"edited": False}, (False, None), (True, None)),
        ({"edited": True}, (True, None), (True, None)),
        ({"edited": 1600000000}, (True, 1600000000), (True, 1600000000)),
        ({"edited": 1600000000.0}, (True, 1600000000), (True, 1600000000)),
        ({}, (None, None), (True, None)),
        ({"edited": None}, (None, None), (True, None)),
    ], ids=["false", "true", "int", "float_whole", "missing", "null"])
    def test_is_edited_and_edited_on(self, edited, plain, with_meta, meta):
        result = transform_json({"id": "abc", **edited, **meta}, "2024-01", ["is_edited", "edited_on"])
        expected = with_meta if meta else plain
        assert result[2:] == list(expected)
        assert [type(value) for value in result[2:]] == [type(value) for value in expected]

    @pytest.mark.parametrize("meta", [{}, {"_meta": {"is_edited": True}}], ids=["no_meta", "meta_is_edited"])
    @pytest.mark.parametrize("edited", [1600000000.5, "1600000000"], ids=["float_fraction", "text"])
    def test_edited_of_another_kind_is_refused(self, edited, meta):
        with pytest.raises(WrongKind, match="edited"):
            transform_json({"id": "abc", "edited": edited, **meta}, "2024-01", ["is_edited", "edited_on"])

    @pytest.mark.parametrize("record, expected", [
        ({"promoted": True, "is_created_from_ads_ui": False}, True),
        ({"is_created_from_ads_ui": True}, True),
        ({"promoted": False}, True),
        ({}, False),
    ], ids=["promoted_true", "from_ads_ui", "promoted_key_only", "none"])
    def test_is_ad_levels(self, record, expected):
        assert transform_json({"id": "abc", **record}, "2024-01", ["is_ad"])[2] is expected

    @pytest.mark.parametrize("record, expected", [
        ({"parent_whitelist_status": "all_ads", "pwls": 6}, "all_ads"),
        ({"pwls": 6}, "6"),
        ({"parent_whitelist_status": None, "pwls": 0}, "0"),
        ({"parent_whitelist_status": "", "pwls": 1}, "1"),
        ({"parent_whitelist_status": "", "pwls": None}, None),
        ({}, None),
    ], ids=["word_and_number", "number_only", "null_word_and_zero", "empty_word", "empty_word_and_null", "missing"])
    def test_subreddit_ad_status_levels(self, record, expected):
        # Bug classes: a number translated to a word nobody knows it means, 0 read as absent, a missing rating given a value.
        assert transform_json({"id": "abc", **record}, "2024-01", ["subreddit_ad_status"])[2] == expected

    @pytest.mark.parametrize("record, field", [
        ({"parent_whitelist_status": 6, "pwls": 6}, "parent_whitelist_status"),
        ({"parent_whitelist_status": False}, "parent_whitelist_status"),
        ({"parent_whitelist_status": "all_ads", "pwls": "6"}, "pwls"),
        ({"pwls": "6"}, "pwls"),
        ({"pwls": True}, "pwls"),
        ({"pwls": 6.0}, "pwls"),
        ({"pwls": 6.5}, "pwls"),
    ], ids=["word_int", "word_bool", "number_text_under_a_word", "number_text", "number_bool", "number_float_whole", "number_float_fraction"])
    def test_subreddit_ad_status_of_another_kind_is_refused(self, record, field):
        with pytest.raises(WrongKind, match=field):
            transform_json({"id": "abc", **record}, "2024-01", ["subreddit_ad_status"])

    def test_subreddit_ad_status_only_when_asked(self):
        record = {"id": "abc", "parent_whitelist_status": "all_ads"}
        not_asked, asked = dict(record), dict(record)
        transform_json(not_asked, "2024-01", ["score"])
        transform_json(asked, "2024-01", ["subreddit_ad_status"])
        assert "subreddit_ad_status" not in not_asked
        assert asked["subreddit_ad_status"] == "all_ads"

    @pytest.mark.parametrize("record, expected", [({"crosspost_parent": "t3_abc"}, "t3_abc"), ({}, None)])
    def test_crosspost_parent_passes_through(self, record, expected):
        assert transform_json({"id": "abc", **record}, "2024-01", ["crosspost_parent"])[2] == expected


class TestAvailability:
    """Bug classes: a restored record stored as not available because a field of the first fetch still names its removal, a record deleted again, or marked as restored with its text still a marker, stored as available, "nobody looked again" stored as false, a replaced column written empty in every row."""

    @pytest.mark.parametrize("record, expected", [
        ({"_meta": {"was_initially_deleted": True, "removal_type": "moderator"}, "removed_by_category": "reddit"}, [True, "moderator"]),
        ({"_meta": {"was_initially_deleted": True}, "removed_by_category": "reddit"}, [True, "reddit"]),
        ({"_meta": {"was_initially_deleted": True, "was_deleted_later": True, "removal_type": "deleted"}}, [False, "deleted"]),
        ({"_meta": {"was_initially_deleted": True, "removal_type": "removed by reddit"}, "body": "[removed]"}, [False, "reddit"]),
        ({"_meta": {"was_initially_deleted": True}, "selftext": "[deleted]"}, [False, "deleted"]),
        ({"_meta": {"was_deleted_later": True}}, [False, "deleted"]),
        ({"_meta": {"was_initially_deleted": False}, "removed_by_category": "moderator"}, [False, "moderator"]),
        ({"_meta": {"retrieved_2nd_on": 22222}}, [True, None]),
        ({}, [True, None]),
    ], ids=["restored", "restored_named_by_a_later_level", "restored_and_deleted_again", "restored_but_body_removed", "restored_but_selftext_deleted", "deleted_later", "removed", "fetched_twice", "no_mark"])
    def test_is_available_levels(self, record, expected):
        assert transform_json({"id": "abc", **record}, "2024-01", ["is_available", "removal_type"])[2:] == expected

    @pytest.mark.parametrize("record, expected", [
        ({"_meta": {"was_initially_deleted": True, "retrieved_2nd_on": 22222}}, True),
        ({"_meta": {"was_initially_deleted": False}}, False),
        ({"_meta": {"was_initially_deleted": None, "retrieved_2nd_on": 22222}}, False),
        ({"_meta": {"retrieved_2nd_on": 22222}}, False),
        ({"_meta": {"retrieved_2nd_on": 0}}, None),
        ({"_meta": {"retrieved_2nd_on": None}}, None),
        ({"retrieved_utc": 11111}, None),
    ], ids=["true", "false", "null_fetched_twice", "missing_fetched_twice", "second_retrieval_0", "second_retrieval_null", "no_meta"])
    def test_was_initially_deleted_levels(self, record, expected):
        asked, not_asked = {"id": "abc", **record}, {"id": "abc", **record}
        assert transform_json(asked, "2024-01", ["was_initially_deleted"])[2] is expected
        transform_json(not_asked, "2024-01", ["is_available"])
        assert "was_initially_deleted" not in not_asked

    @pytest.mark.parametrize("value", [1, "true"])
    def test_was_initially_deleted_of_another_kind_is_refused(self, value):
        with pytest.raises(WrongKind, match="_meta.was_initially_deleted"):
            transform_json({"id": "abc", "_meta": {"was_initially_deleted": value}}, "2024-01", ["was_initially_deleted"])

    @pytest.mark.parametrize("named_in", [
        {"fields": {"comments": ["is_deleted"], "submissions": ["score"]}},
        {"fields": {"comments": ["score"], "submissions": ["is_deleted"]}},
        {"field_types": {"score": "integer", "is_deleted": "boolean"}},
    ], ids=["fields", "fields_of_the_other_type", "field_types"])
    def test_config_that_names_is_deleted_is_refused(self, named_in, tmp_path):
        config = {"file_format": "csv", "field_types": {"score": "integer"}, "fields": {"comments": ["score"]}, **named_in}
        with pytest.raises(ConfigurationError, match="is_available"):
            parse_to_csv(str(tmp_path / "RC_2024-01"), str(tmp_path / "out"), "comments", config)
        with pytest.raises(ConfigurationError, match="is_available"):
            parse_files_parallel([(str(tmp_path / "RC_2024-01"), "comments")], str(tmp_path / "out"), config, workers=1)


# ============================================================================
# parse_to_csv end-to-end: comments to CSV
# ============================================================================


class TestParseToCSV:
    def test_parse_comments_csv(self, config_fixtures_dir, reddit_fixtures_dir, tmp_path):
        platform_config = yaml.safe_load(
            (config_fixtures_dir / "valid_platform_reddit.yaml").read_text()
        )
        platform_config["file_format"] = "csv"
        input_file = _dump(reddit_fixtures_dir, tmp_path, "RC_2024-01")

        # Count input lines
        with open(input_file) as f:
            expected_rows = sum(1 for line in f if line.strip())

        output_path = parse_to_csv(
            input_file=input_file,
            output_dir=str(tmp_path),
            data_type="comments",
            platform_config=platform_config,
        )

        assert os.path.exists(output_path)
        with open(output_path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            header = next(reader)
            rows = list(reader)

        assert "dataset" in header
        assert "id" in header
        assert "retrieved_utc" in header
        assert len(rows) == expected_rows
        # Check no empty ids
        id_idx = header.index("id")
        for row in rows:
            assert row[id_idx] != ""

    def test_parse_submissions_parquet(self, config_fixtures_dir, reddit_fixtures_dir, tmp_path):
        import polars as pl

        platform_config = yaml.safe_load(
            (config_fixtures_dir / "valid_platform_reddit.yaml").read_text()
        )
        platform_config["file_format"] = "parquet"
        input_file = _dump(reddit_fixtures_dir, tmp_path, "RS_2024-01")

        with open(input_file) as f:
            expected_rows = sum(1 for line in f if line.strip())

        output_path = parse_to_csv(
            input_file=input_file,
            output_dir=str(tmp_path),
            data_type="submissions",
            platform_config=platform_config,
        )

        assert os.path.exists(output_path)
        assert output_path.endswith(".parquet")
        df = pl.read_parquet(output_path)
        assert len(df) == expected_rows
        assert "dataset" in df.columns
        assert "id" in df.columns
        assert "retrieved_utc" in df.columns
        # Check submission-specific fields present
        assert "title" in df.columns
        assert "selftext" in df.columns

    def test_parse_comments_parquet_row_count(self, config_fixtures_dir, reddit_fixtures_dir, tmp_path):
        import polars as pl

        platform_config = yaml.safe_load(
            (config_fixtures_dir / "valid_platform_reddit.yaml").read_text()
        )
        platform_config["file_format"] = "parquet"
        input_file = _dump(reddit_fixtures_dir, tmp_path, "RC_2024-01")

        with open(input_file) as f:
            expected_rows = sum(1 for line in f if line.strip())

        output_path = parse_to_csv(
            input_file=input_file,
            output_dir=str(tmp_path),
            data_type="comments",
            platform_config=platform_config,
        )

        df = pl.read_parquet(output_path)
        assert len(df) == expected_rows

    def test_parse_no_field_types_raises(self, tmp_path):
        from social_data_pipeline.core.config import ConfigurationError

        platform_config = {
            "fields": {"comments": ["author"]},
            "field_types": {},
        }
        with pytest.raises(ConfigurationError, match="No field_types"):
            parse_to_csv(
                input_file="dummy",
                output_dir=str(tmp_path),
                data_type="comments",
                platform_config=platform_config,
            )

    def test_parse_no_fields_for_data_type_raises(self, tmp_path):
        from social_data_pipeline.core.config import ConfigurationError

        platform_config = {
            "field_types": {"author": "text"},
            "fields": {},
        }
        with pytest.raises(ConfigurationError, match="No fields configured"):
            parse_to_csv(
                input_file="dummy",
                output_dir=str(tmp_path),
                data_type="comments",
                platform_config=platform_config,
            )


# ============================================================================
# process_single_file
# ============================================================================


class TestProcessSingleFile:
    def test_csv_output_uses_temp_rename(self, reddit_fixtures_dir, config_fixtures_dir, tmp_path):
        """Verify that the final CSV file exists (temp was renamed)."""
        platform_config = yaml.safe_load(
            (config_fixtures_dir / "valid_platform_reddit.yaml").read_text()
        )
        input_file = _dump(reddit_fixtures_dir, tmp_path, "RC_2024-01")
        output_file = str(tmp_path / "comments" / "RC_2024-01.csv")
        (tmp_path / "comments").mkdir()

        input_size, out_path = process_single_file(
            input_file=input_file,
            output_file=output_file,
            data_type="comments",
            data_type_config=platform_config["field_types"],
            fields_to_extract=platform_config["fields"]["comments"],
            file_format="csv",
        )

        assert os.path.exists(out_path)
        assert input_size > 0
        # Temp file should not exist
        assert not os.path.exists(output_file + ".temp")

    def test_parquet_output(self, reddit_fixtures_dir, config_fixtures_dir, tmp_path):
        import polars as pl

        platform_config = yaml.safe_load(
            (config_fixtures_dir / "valid_platform_reddit.yaml").read_text()
        )
        input_file = _dump(reddit_fixtures_dir, tmp_path, "RC_2024-01")
        output_file = str(tmp_path / "RC_2024-01.parquet")

        process_single_file(
            input_file=input_file,
            output_file=output_file,
            data_type="comments",
            data_type_config=platform_config["field_types"],
            fields_to_extract=platform_config["fields"]["comments"],
            file_format="parquet",
        )

        df = pl.read_parquet(output_file)
        assert len(df) == 10
        assert "dataset" in df.columns


# ============================================================================
# Values that do not match their column: counted, and the file fails at its end
# ============================================================================


_CHECK_TYPES = {"dataset": ["char", 7], "id": "text", "score": "integer", "stickied": "boolean", "controversiality": "boolean"}


def _write_dump(tmp_path, lines):
    path = tmp_path / "in" / "RC_2024-01"
    path.parent.mkdir()
    path.write_text("".join(json.dumps(line) + "\n" for line in lines))
    return str(path)


class TestRowTypeCheckAtEndOfFile:
    @pytest.mark.parametrize("file_format", ["csv", "parquet"])
    def test_mismatches_are_counted_and_the_file_fails(self, tmp_path, capsys, file_format):
        input_file = _write_dump(tmp_path, [
            {"id": "a1", "score": 1, "stickied": False},
            {"id": "a2", "score": "abc", "stickied": False},
            {"id": "a3", "score": 3.9, "stickied": False},
            {"id": "a4", "score": 2, "stickied": 1},
            {"id": "a5", "score": 5, "stickied": True},
        ])
        output_file = tmp_path / f"RC_2024-01.{file_format}"
        with pytest.raises(RowTypeError):
            process_single_file(input_file, str(output_file), "comments", _CHECK_TYPES, ["score", "stickied"], file_format=file_format)
        out = capsys.readouterr().out
        assert "3 values or lines refused" in out
        for field, found, example in [("score", "text", "'abc' (id a2)"), ("score", "float", "3.9 (id a3)"), ("stickied", "integer", "1 (id a4)")]:
            assert any(field in line and found in line and example in line for line in out.splitlines()), (field, found)
        assert sorted(p.name for p in tmp_path.iterdir()) == ["in"]

    def test_a_value_a_named_rule_refuses_is_counted_under_its_field(self, tmp_path, capsys):
        input_file = _write_dump(tmp_path, [
            {"id": "a1", "controversiality": 2},
            {"id": "a2", "controversiality": 0},
            {"id": "a3", "controversiality": 7},
        ])
        with pytest.raises(RowTypeError, match="2 values"):
            process_single_file(input_file, str(tmp_path / "RC_2024-01.parquet"), "comments", _CHECK_TYPES, ["controversiality"], file_format="parquet")
        assert any("controversiality" in line and "0 or 1" in line and "2 (id a1)" in line for line in capsys.readouterr().out.splitlines())

    def test_an_edited_time_with_a_fraction_fails_the_file(self, tmp_path, capsys):
        input_file = _write_dump(tmp_path, [
            {"id": "a1", "edited": 1600000000.5},
            {"id": "a2", "edited": 1600000000},
            {"id": "a3", "edited": 1600000001.25},
        ])
        types = {**_CHECK_TYPES, "is_edited": "boolean", "edited_on": "integer"}
        with pytest.raises(RowTypeError, match="2 values"):
            process_single_file(input_file, str(tmp_path / "RC_2024-01.parquet"), "comments", types, ["is_edited", "edited_on"], file_format="parquet")
        assert any(line.split()[1:3] == ["edited", "float"] and "1600000000.5 (id a1)" in line for line in capsys.readouterr().out.splitlines())
        assert sorted(p.name for p in tmp_path.iterdir()) == ["in"]

    def test_only_a_created_utc_with_a_fraction_fails_the_file(self, tmp_path):
        input_file = _write_dump(tmp_path, [{"id": "a1", "created_utc": 1682899200.0}, {"id": "a2", "created_utc": 1682899200.5}])
        with pytest.raises(RowTypeError, match="1 value"):
            process_single_file(input_file, str(tmp_path / "RC_2024-01.parquet"), "comments", {**_CHECK_TYPES, "created_utc": "integer"}, ["created_utc"], file_format="parquet")


# ============================================================================
# Reading the input: line ends, lines that give no row, and the three read counts
# ============================================================================


_READ_TYPES = {"dataset": ["char", 7], "id": "text", "score": "integer", "body": "text"}


def _write_raw(tmp_path, data):
    path = tmp_path / "in" / "RC_2024-01"
    path.parent.mkdir()
    path.write_bytes(data)
    return str(path)


def _rows(output_file):
    import polars as pl
    return pl.read_parquet(output_file).select("id", "score", "body").rows()


def _table_row(out, field, found):
    """The line of the printed table for (field, found)."""
    lines = [line for line in out.splitlines() if f" {field} " in f" {line} " and found in line]
    assert len(lines) == 1, (field, found, out)
    return lines[0]


class TestReadingTheInput:
    def test_only_a_line_feed_ends_a_record(self, tmp_path):
        # A carriage return between tokens is JSON whitespace: the record stays one record.
        input_file = _write_raw(tmp_path, b'{"id": "a1",\r"score": 1}\n{"id": "a2", "score": 2}\n')
        output_file = tmp_path / "RC_2024-01.parquet"
        process_single_file(input_file, str(output_file), "comments", _READ_TYPES, ["score", "body"], file_format="parquet")
        assert _rows(output_file) == [("a1", 1, None), ("a2", 2, None)]

    def test_a_raw_carriage_return_inside_a_string_is_one_invalid_line(self, tmp_path, capsys):
        # A raw control character inside a JSON string is not valid JSON; the line counts once, not as two broken halves.
        input_file = _write_raw(tmp_path, b'{"id": "a1", "body": "x\ry"}\n')
        with pytest.raises(RowTypeError, match="1 values"):
            process_single_file(input_file, str(tmp_path / "RC_2024-01.parquet"), "comments", _READ_TYPES, ["body"], file_format="parquet")
        assert " 1 " in _table_row(capsys.readouterr().out, "(line)", "invalid JSON")

    def test_crlf_line_ends_parse(self, tmp_path):
        input_file = _write_raw(tmp_path, b'{"id": "a1", "score": 1}\r\n{"id": "a2", "score": 2}\r\n')
        output_file = tmp_path / "RC_2024-01.parquet"
        process_single_file(input_file, str(output_file), "comments", _READ_TYPES, ["score", "body"], file_format="parquet")
        assert _rows(output_file) == [("a1", 1, None), ("a2", 2, None)]

    @pytest.mark.parametrize("file_format", ["csv", "parquet"])
    def test_lines_that_are_not_records_fail_the_file_and_are_logged(self, tmp_path, capsys, file_format):
        input_file = _write_raw(tmp_path, b'{"id": "a1", "score": 1}\n{not json\n{"id": "a2", "score": 2}\n[1, 2]\n')
        config = {"field_types": _READ_TYPES, "fields": {"comments": ["score"]}, "file_format": file_format}
        with pytest.raises(RowTypeError, match="2 values"):
            parse_to_csv(input_file, str(tmp_path / "out"), "comments", config)
        out = capsys.readouterr().out
        assert "RC_2024-01: Rows: 2" in out
        assert "'{not json'" in _table_row(out, "(line)", "invalid JSON")
        assert "'[1, 2]'" in _table_row(out, "(line)", "not an object")
        assert sorted(p.name for p in (tmp_path / "out" / "comments").iterdir()) == ["parsing_errors_comments.log"]
        assert "{not json" in (tmp_path / "out" / "comments" / "parsing_errors_comments.log").read_text()

    def test_a_record_without_an_id_is_counted_and_not_written(self, tmp_path, capsys):
        input_file = _write_raw(tmp_path, b'{"score": 1}\n{"id": null, "score": 2}\n{"id": "", "score": 3}\n{"id": "a4", "score": 4}\n')
        with pytest.raises(RowTypeError, match="3 values"):
            process_single_file(input_file, str(tmp_path / "RC_2024-01.csv"), "comments", _READ_TYPES, ["score"], file_format="csv")
        out = capsys.readouterr().out
        assert " 3 " in _table_row(out, "id", "missing")
        assert "RC_2024-01: Rows: 1" in out

    def test_replaced_bytes_removed_nul_and_blank_lines_are_counted(self, tmp_path, capsys):
        # Two invalid sequences (3 bytes) become two U+FFFD; a U+FFFD the source holds is not counted.
        body = b"a\xe2\x82b\xffc"
        input_file = _write_raw(tmp_path, b'{"id": "a1", "body": "' + body + b'"}\n\n{"id": "a2", "body": "\xef\xbf\xbd"}\x00\n')
        output_file = tmp_path / "RC_2024-01.parquet"
        process_single_file(input_file, str(output_file), "comments", _READ_TYPES, ["score", "body"], file_format="parquet")
        assert _rows(output_file) == [("a1", None, "a\ufffdb\ufffdc"), ("a2", None, "\ufffd")]
        assert body.decode("utf-8", errors="replace") == "a\ufffdb\ufffdc"
        out = capsys.readouterr().out
        assert "Bytes not valid UTF-8, replaced by U+FFFD: 3" in out
        assert "NUL characters removed: 1" in out
        assert "Blank lines skipped: 1" in out

    def test_an_empty_error_log_is_removed_after_a_failed_file(self, tmp_path):
        input_file = _write_raw(tmp_path, b'{"id": "a1", "score": "abc"}\n')
        config = {"field_types": _READ_TYPES, "fields": {"comments": ["score"]}, "file_format": "csv"}
        with pytest.raises(RowTypeError):
            parse_to_csv(input_file, str(tmp_path / "out"), "comments", config)
        assert list((tmp_path / "out" / "comments").iterdir()) == []
