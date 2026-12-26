"""
Reddit-specific JSON to CSV parsing.

This module contains Reddit-specific parsing logic including:
- Waterfall algorithm for deletion/removal detection
- Base-36 to base-10 ID conversion
- Old/new Reddit data format compatibility
- Mandatory fields (dataset, id; retrieved_utc is populated but kept nullable
  so pre-2010 Arctic Shift dumps without retrieval timestamps can ingest)
"""

import os
import logging
import math
import re
from collections import Counter
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor
from typing import Dict, List, Optional, Tuple

from ...core.config import ConfigurationError
from ...core.parser import (
    escape_string,
    escape_string_parquet,
    quote_field,
    get_nested_data,
    BatchedParquetWriter,
    NdjsonLines,
    RowTypeCheck,
    WrongKind,
    load_record,
)


# Parse errors go to a FileHandler that parse_to_csv adds for one file and removes afterwards, so each data type's errors land in its own log even when one process parses several files (logging.basicConfig only works once).
logger = logging.getLogger(__name__)
logger.setLevel(logging.ERROR)
logger.propagate = False


# Reddit-specific mandatory fields that are always included (not in YAML config).
# `retrieved_utc` is intentionally NOT here even though the parser populates it
# via fallback logic in transform_json — listing it would force NOT NULL on the
# DB column (via mandatory_fields → ingest.py NOT NULL rule), which breaks
# pre-2010 Arctic Shift dumps that genuinely lack any retrieval timestamp.
# It must stay in YAML `fields:` so the column is nullable.
MANDATORY_FIELDS = ['id']

_BASE36_ID = re.compile(r'[0-9a-z]+')
_ASCII_DIGITS = re.compile(r'[0-9]+')
_BASE36_DIGITS = '0123456789abcdefghijklmnopqrstuvwxyz'


def base36_to_int(value: Optional[str]) -> Optional[int]:
    """
    Convert a Reddit id (base 36, digits and lowercase letters only) to its base 10 integer.

    Returns None when the id is None. Raises WrongKind (a ValueError) for any other value that is not a text made only of digits and lowercase letters (empty text, uppercase, a sign, spaces, underscores, a number).
    """
    if value is None:
        return None
    if isinstance(value, str) and _BASE36_ID.fullmatch(value):
        return int(value, 36)
    raise WrongKind('id', value, 'a base-36 id (only 0-9 and a-z)')


def _int_to_base36(value: int) -> str:
    """Write a non-negative integer in base 36, lowercase."""
    if value == 0:
        return '0'
    digits = []
    while value:
        value, remainder = divmod(value, 36)
        digits.append(_BASE36_DIGITS[remainder])
    return ''.join(reversed(digits))


def _is_plain_int(value) -> bool:
    """True for an int that is not a bool."""
    return isinstance(value, int) and not isinstance(value, bool)


# Named conversions: these are the ONLY intended conversions of a source field stored under its own name (a column derived from other fields states its rule in its determine_ function). Each one turns a variant that the dumps are known to hold into the type of the field's column; every value a rule does not cover is passed on unchanged, so that the type check refuses it.
def _convert_created_utc(value, data: Dict):
    # Dumps of 2007-11 to 2015-11 hold created_utc as a text of digits.
    if isinstance(value, str) and _ASCII_DIGITS.fullmatch(value):
        return int(value)
    # The submissions dump of 2023-05 holds created_utc as a number with a decimal point, 1682899200.0.
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return int(value)
    return value


def _convert_upvote_ratio(value, data: Dict):
    # Dumps from 2023-04 hold 0 and 1 as integers.
    if _is_plain_int(value):
        return float(value)
    return value


def _convert_parent_id(value, data: Dict):
    # Some comments of 2023-04 to 2025-03 hold parent_id as the parent's base-10 id, without its kind prefix.
    if _is_plain_int(value) and value >= 0:
        base36 = _int_to_base36(value)
        return f"t3_{base36}" if f"t3_{base36}" == data.get('link_id') else f"t1_{base36}"
    return value


def _convert_controversiality(value, data: Dict):
    if value is None:
        return None
    if _is_plain_int(value) and value in (0, 1):
        return value == 1
    raise WrongKind('controversiality', value, '0 or 1')


NAMED_CONVERSIONS = {
    'created_utc': _convert_created_utc,
    'upvote_ratio': _convert_upvote_ratio,
    'parent_id': _convert_parent_id,
    'controversiality': _convert_controversiality,
}


def apply_named_conversions(data: Dict, fields_to_extract: List[str]) -> None:
    """Apply NAMED_CONVERSIONS in place to the extracted fields the record holds."""
    for field, convert in NAMED_CONVERSIONS.items():
        if field in fields_to_extract and field in data:
            data[field] = convert(data[field], data)


def _wrong_kind(field: str, value, expected: str) -> WrongKind:
    return WrongKind(field, value, expected)


def _get_meta(data: Dict) -> Optional[Dict]:
    """The record's _meta object, or None when it is missing or null. Raises WrongKind when it is not an object."""
    meta = data.get('_meta')
    if meta is None or isinstance(meta, dict):
        return meta
    raise _wrong_kind('_meta', meta, 'an object')


def _text_or_absent(field: str, value) -> Optional[str]:
    """A non-empty text, or None when the value is null or empty text. Raises WrongKind for any other kind."""
    if value is None or value == '':
        return None
    if isinstance(value, str):
        return value
    raise _wrong_kind(field, value, 'a text')


def _flag_is_set(field: str, value) -> bool:
    """True only for True; False and null count as absent. Raises WrongKind for any other value."""
    if value is True:
        return True
    if value is None or value is False:
        return False
    raise _wrong_kind(field, value, 'a boolean')


# Names that _meta.removal_type uses for an event that removed_by_category names otherwise.
_META_REMOVAL_ALIASES = {'removed by reddit': 'reddit'}


def _text_marker(data: Dict) -> Optional[str]:
    """'[removed]' when body (comments) or selftext (submissions) is exactly that, else '[deleted]' when one of them is exactly that, else None. Raises WrongKind for a body or selftext that is not a text or null."""
    texts = (_text_or_absent('body', data.get('body')), _text_or_absent('selftext', data.get('selftext')))
    for marker in ('[removed]', '[deleted]'):
        if marker in texts:
            return marker
    return None


def determine_removal_status(data: Dict) -> Tuple[bool, Optional[str]]:
    """
    Determine whether a record was seen deleted or removed at either of the dump's two fetches, and the name of that removal.

    A waterfall: the levels are read in order and the first match wins. At each level a missing key, null and (for text fields) empty text count as absent; a value of another kind raises WrongKind naming the field and the value.

    Levels, with the records that carry them:
        1. _meta.removal_type (both kinds from 2023-11): its text, lowercased; 'removed by reddit' becomes 'reddit'.
        2. _meta.was_deleted_later is True (both kinds from 2023-11): marks the record as deleted; the name comes from a later level, else 'deleted'.
        3. removed_by_category (submissions from 2019-09): its text, lowercased.
        4. spam is True: 'reddit'.
        5. removed is True: 'removed'.
        6. banned_by: True or the text 'true' in any case gives 'reddit', the text 'automoderator' in any case gives 'automod_filtered', any other text gives 'moderator'; False counts as absent.
        7. body or selftext (every month) is exactly '[removed]': 'removed'; exactly '[deleted]': 'deleted'.
        8. author (every month) is exactly '[deleted]': 'deleted'.

    Names stored: 'deleted', 'author', 'moderator', 'reddit', 'anti_evil_ops', 'admin', 'automod_filtered', 'community_ops', 'content_takedown', 'copyright_takedown', 'trademark_takedown' and 'removed', or any other text from levels 1 and 3 as it comes, lowercased.

    Returns:
        (is_removed, removal name). is_removed is True when any level matches, also on a record that was removed at the first fetch and available again at the second (determine_availability tells those apart); the name is None when no level matches.
    """
    meta = _get_meta(data)

    # Track if content was deleted (may be set early, type determined later)
    was_deleted_later = False

    if meta is not None:
        # Level 1: _meta.removal_type
        meta_removal_type = _text_or_absent('_meta.removal_type', meta.get('removal_type'))
        if meta_removal_type is not None:
            name = meta_removal_type.lower()
            return True, _META_REMOVAL_ALIASES.get(name, name)

        # Level 2: _meta.was_deleted_later (mark deleted, continue to find type)
        was_deleted_later = _flag_is_set('_meta.was_deleted_later', meta.get('was_deleted_later'))

    # Level 3: removed_by_category
    removed_by_category = _text_or_absent('removed_by_category', data.get('removed_by_category'))
    if removed_by_category is not None:
        return True, removed_by_category.lower()

    # Level 4: spam
    if _flag_is_set('spam', data.get('spam')):
        return True, 'reddit'

    # Level 5: removed
    if _flag_is_set('removed', data.get('removed')):
        return True, 'removed'

    # Level 6: banned_by
    banned_by = data.get('banned_by')
    if banned_by is True:
        return True, 'reddit'
    if banned_by is not False:
        banned_by = _text_or_absent('banned_by', banned_by)
        if banned_by is not None:
            banned_by_lower = banned_by.lower()
            if banned_by_lower == 'true':
                return True, 'reddit'
            if banned_by_lower == 'automoderator':
                return True, 'automod_filtered'
            return True, 'moderator'

    # Level 7: text markers (body for comments, selftext for submissions)
    marker = _text_marker(data)
    if marker == '[removed]':
        return True, 'removed'
    if marker == '[deleted]':
        return True, 'deleted'

    # Level 8: author
    if _text_or_absent('author', data.get('author')) == '[deleted]':
        return True, 'deleted'

    # _meta.was_deleted_later was set but no later level named the removal
    if was_deleted_later:
        return True, 'deleted'

    return False, None


def determine_availability(data: Dict, is_removed: bool) -> bool:
    """
    Whether the record was available at its stored retrieval time (determine_retrieved_utc), first match wins.

    Levels:
        1. _meta.was_initially_deleted is True, _meta.was_deleted_later is not, and the text (body or selftext) is not exactly '[removed]' or '[deleted]' (_text_marker): True. The mark says that the record came back at the second fetch, the text says whether it is there: some records with the mark still hold '[removed]', and they go on to level 2. The other fields that the removal waterfall reads hold the first fetch, so they do not decide here.
        2. is_removed, the first value of determine_removal_status for the same record: False.
        3. Otherwise True, also for a record that carries no mark at all.

    Null and False count as absent for both _meta marks. Raises WrongKind for a _meta.was_initially_deleted that is not a boolean or null, and, on a record whose _meta.was_initially_deleted is True, for such a _meta.was_deleted_later or a body or selftext that is not a text or null.
    """
    meta = _get_meta(data)
    if meta is not None and _flag_is_set('_meta.was_initially_deleted', meta.get('was_initially_deleted')):
        if not _flag_is_set('_meta.was_deleted_later', meta.get('was_deleted_later')) and _text_marker(data) is None:
            return True
    return not is_removed


def _second_retrieval(data: Dict, counter: Optional[Counter] = None):
    """The time of the record's second retrieval, _meta.retrieved_2nd_on, or None when it has none: no _meta, or the key missing, null or 0. A 0 is counted under 'retrieved_2nd_on_zero' in counter when one is given."""
    meta = _get_meta(data)
    second = meta.get('retrieved_2nd_on') if meta is not None else None
    if _is_plain_int(second) and second == 0:
        if counter is not None:
            counter['retrieved_2nd_on_zero'] += 1
        return None
    return second


def determine_was_initially_deleted(data: Dict) -> Optional[bool]:
    """
    Whether the dump marks the record as deleted or removed at the first of its two fetches and available again at the second (the mark only: determine_availability also reads the text), first match wins: _meta.was_initially_deleted as it comes when it is True or False; False when the record has a second retrieval (_second_retrieval), because the dumps write the mark only as true; otherwise None, because nobody looked at the record again.

    Raises WrongKind for a _meta.was_initially_deleted that is not a boolean or null.
    """
    meta = _get_meta(data)
    mark = meta.get('was_initially_deleted') if meta is not None else None
    if mark is not None:
        return _flag_is_set('_meta.was_initially_deleted', mark)
    if _second_retrieval(data) is not None:
        return False
    return None


def determine_retrieved_utc(data: Dict, counter: Optional[Counter] = None):
    """
    The record's retrieval time: _meta.retrieved_2nd_on, then retrieved_utc, then retrieved_on, else None; the first present one wins.

    A missing key and null count as absent at every level. A _meta.retrieved_2nd_on of 0 counts as absent too, and is counted under 'retrieved_2nd_on_zero' in counter when one is given.
    """
    second = _second_retrieval(data, counter)
    if second is not None:
        return second
    for key in ('retrieved_utc', 'retrieved_on'):
        value = data.get(key)
        if value is not None:
            return value
    return None


def determine_edited(data: Dict) -> Tuple[Optional[bool], Optional[int]]:
    """
    The record's (is_edited, edited_on), from the raw field edited (false, true, or a time as an integer or a float) and _meta.is_edited (from 2023-11, true when the text changed between the dump's two retrievals).

    is_edited, first match wins: edited is a number or true gives True; _meta.is_edited is true gives True; edited is false gives False; otherwise (edited missing or null) None.

    edited_on: edited when it is an integer, or a float with no fractional part as an integer; otherwise None.

    Raises WrongKind for an edited that is a float with a fractional part or not finite, or of any kind other than a boolean, a number or null, and for a _meta.is_edited that is not a boolean or null.
    """
    edited = data.get('edited')
    edited_on = None
    if _is_plain_int(edited):
        edited_on = edited
    elif isinstance(edited, float):
        if not math.isfinite(edited) or not edited.is_integer():
            raise _wrong_kind('edited', edited, 'a time in whole seconds')
        edited_on = int(edited)
    elif edited is not None and not isinstance(edited, bool):
        raise _wrong_kind('edited', edited, 'a boolean or a time')

    meta = _get_meta(data)
    meta_is_edited = meta.get('is_edited') if meta is not None else None
    if meta_is_edited is not None and not isinstance(meta_is_edited, bool):
        raise _wrong_kind('_meta.is_edited', meta_is_edited, 'a boolean')

    if edited_on is not None or edited is True:
        return True, edited_on
    if meta_is_edited is True:
        return True, None
    if edited is False:
        return False, None
    return None, None


def determine_is_ad(data: Dict) -> bool:
    """
    Whether a submission is an advertising record, first match wins: promoted is true; is_created_from_ads_ui is true; the record carries the key promoted at all (whatever its value); otherwise False.

    Raises WrongKind for a promoted or is_created_from_ads_ui that is not a boolean or null.
    """
    promoted = _flag_is_set('promoted', data.get('promoted'))
    from_ads_ui = _flag_is_set('is_created_from_ads_ui', data.get('is_created_from_ads_ui'))
    return promoted or from_ads_ui or 'promoted' in data


def determine_ad_status(data: Dict) -> Optional[str]:
    """
    Reddit's advertising rating of a submission's subreddit, first match wins: parent_whitelist_status when it is a non-empty text, as it comes; pwls when it is an integer, written as text (6 becomes '6'); otherwise (both missing or null, an empty text counting as absent) None.

    No number is translated to a word, because the number 1 came with three different words, and neither a word nor a number is checked against a list.

    Raises WrongKind, whichever level decides, for a parent_whitelist_status that is not a text or null, and for a pwls that is not an integer or null (a text, a boolean or a float, with or without a fractional part).
    """
    word = _text_or_absent('parent_whitelist_status', data.get('parent_whitelist_status'))
    number = data.get('pwls')
    if number is not None and not _is_plain_int(number):
        raise _wrong_kind('pwls', number, 'an integer')
    if word is not None:
        return word
    if number is not None:
        return str(number)
    return None


def refuse_is_deleted(platform_config: Dict) -> None:
    """Raise ConfigurationError when the platform config still names is_deleted, in field_types or in the fields of any data type: the parser no longer computes it, so the column would be empty in every row."""
    named_in = [platform_config.get('field_types')]
    fields = platform_config.get('fields')
    if fields:
        named_in.extend(fields.values())
    if any(names and 'is_deleted' in names for names in named_in):
        raise ConfigurationError(
            "The column is_deleted was replaced by is_available, which has the opposite sense: true when the record was available at the stored retrieval time. "
            "Update the source's platform.yaml: run 'python sdp.py source add reddit' and answer yes to \"Reconfigure?\", or edit the file and put is_available in place of is_deleted in field_types and fields."
        )


def get_all_columns(data_type: str, fields_to_extract: List[str]) -> List[str]:
    """
    Get the full column list for CSV header.
    
    Column order: [dataset, id, retrieved_utc, ...fields from YAML...]
    """
    return ['dataset'] + MANDATORY_FIELDS + fields_to_extract


def transform_json(data: Dict, dataset: str, fields_to_extract: List[str], file_format: str = 'csv', counter: Optional[Counter] = None) -> List:
    """
    Transform Reddit JSON data into a list of extracted values.

    CSV column order: [dataset, id, ...fields from YAML...]

    Values are not cast: each one is the source's value, or the result of one of the rules below, and RowTypeCheck decides whether it fits its column. A named rule that meets a value of a kind it does not accept raises WrongKind.

    - retrieved_utc comes from determine_retrieved_utc; a _meta.retrieved_2nd_on of 0 is counted in counter when one is given
    - removal_type comes from the removal waterfall (determine_removal_status) and is_available from determine_availability, which uses that waterfall's result
    - was_initially_deleted comes from determine_was_initially_deleted, only when requested
    - is_edited and edited_on come from determine_edited, is_ad from determine_is_ad, each only when requested
    - subreddit_ad_status comes from determine_ad_status, only when requested
    - the extracted fields named in NAMED_CONVERSIONS go through their conversion
    - subreddit and author are lowercased when they are text
    """
    data['retrieved_utc'] = determine_retrieved_utc(data, counter)

    is_removed, removal_type = determine_removal_status(data)
    data['is_available'] = determine_availability(data, is_removed)
    data['removal_type'] = removal_type

    # was_initially_deleted, is_edited, edited_on, is_ad and subreddit_ad_status only when requested in field list
    if 'was_initially_deleted' in fields_to_extract:
        data['was_initially_deleted'] = determine_was_initially_deleted(data)

    if 'is_edited' in fields_to_extract or 'edited_on' in fields_to_extract:
        is_edited, edited_on = determine_edited(data)
        if 'is_edited' in fields_to_extract:
            data['is_edited'] = is_edited
        if 'edited_on' in fields_to_extract:
            data['edited_on'] = edited_on

    if 'is_ad' in fields_to_extract:
        data['is_ad'] = determine_is_ad(data)

    if 'subreddit_ad_status' in fields_to_extract:
        data['subreddit_ad_status'] = determine_ad_status(data)

    # Compute id10 only if requested in field list (base 36 id to base 10)
    if 'id10' in fields_to_extract:
        data['id10'] = base36_to_int(data.get('id'))

    apply_named_conversions(data, fields_to_extract)

    # Lowercase text fields; a missing or non-text value stays as it is
    for key in ('subreddit', 'author'):
        if isinstance(data.get(key), str):
            data[key] = data[key].lower()

    # Select escape function based on format
    _escape = escape_string_parquet if file_format == 'parquet' else escape_string

    # Build extracted list: [dataset, id, retrieved_utc, ...yaml fields...]
    extracted = [dataset]

    # Add mandatory fields first (id, retrieved_utc)
    for field in MANDATORY_FIELDS:
        value = get_nested_data(data, field)
        if isinstance(value, str):
            value = _escape(value)
        extracted.append(value)

    # Add user-configured fields from YAML
    for field in fields_to_extract:
        value = get_nested_data(data, field)
        if isinstance(value, str):
            value = _escape(value)
        extracted.append(value)

    return extracted


def _load_reddit_record(line: str, check: RowTypeCheck, input_file: str) -> Optional[Dict]:
    """The record of one line, or None for a line that gives no row: not valid JSON, not an object (counted by load_record), or a record whose id is missing, null or empty text (counted under field id)."""
    data = load_record(line, check, logger, input_file)
    if data is not None and data.get('id') in (None, ''):
        check.record_line('id', 'missing', 'a non-empty id', line)
        return None
    return data


def process_single_file(
    input_file: str,
    output_file: str,
    data_type: str,
    data_type_config: Dict,
    fields_to_extract: List[str],
    file_format: str = 'csv',
    parquet_row_group_size: int = 0,
) -> tuple:
    """
    Process a single Reddit JSON file and write to CSV or Parquet.

    Uses a .temp file during writing and renames to final name on success.
    This ensures partial files from interrupted runs are not mistaken as complete.

    The input is read through NdjsonLines. Every row passes RowTypeCheck; a row with a value that does not match its column, or that a named rule refuses (WrongKind), is counted and not written, and so is a line that is not valid JSON, not an object, or a record without an id; reading goes on to the end of the file. When anything was counted, the counts are printed, the temp file is removed and RowTypeError is raised.

    Args:
        input_file: Path to decompressed JSON file
        output_file: Path for output file (.csv or .parquet)
        data_type: 'submissions' or 'comments'
        data_type_config: Field type configuration
        fields_to_extract: List of fields to extract
        file_format: 'csv' or 'parquet'
        parquet_row_group_size: Rows per row-group (0 = default from core.parser)

    Returns:
        Tuple of (input_size, output_file)
    """
    prefix = "RS_" if data_type == "submissions" else "RC_"
    dataset = Path(input_file).name.replace(prefix, "")

    output_path = Path(output_file)
    temp_path = output_path.with_suffix(output_path.suffix + '.temp')

    # Clean up any leftover temp file from interrupted run
    if temp_path.exists():
        print(f"[sdp] Removing incomplete temp file: {temp_path.name}")
        temp_path.unlink()

    line_count = 0
    counter = Counter()
    reader = NdjsonLines(input_file)

    # Get column names for header
    columns = get_all_columns(data_type, fields_to_extract)

    try:
        if file_format == 'parquet':
            # Parquet: stream rows via BatchedParquetWriter (bounded memory)
            writer_kwargs = {}
            if parquet_row_group_size:
                writer_kwargs['batch_size'] = parquet_row_group_size
            writer = BatchedParquetWriter(columns, data_type_config, str(output_path), **writer_kwargs)
            try:
                for line in reader:
                    data = _load_reddit_record(line, writer.check, input_file)
                    if data is None:
                        continue
                    try:
                        values = transform_json(data, dataset, fields_to_extract, file_format='parquet', counter=counter)
                        if writer.append(values):
                            line_count += 1
                    except WrongKind as e:
                        writer.check.record_wrong_kind(e, data.get('id'))
                if writer.check.mismatches:
                    reader.print_failed(line_count)
                writer.close()
            except Exception:
                writer.cleanup()
                raise

        else:
            # CSV: original row-by-row write
            check = RowTypeCheck(columns, data_type_config)
            header_row = ','.join(columns)
            with open(temp_path, 'w', newline='', encoding='utf-8') as outfile:

                outfile.write(header_row + '\n')

                for line in reader:
                    data = _load_reddit_record(line, check, input_file)
                    if data is None:
                        continue
                    try:
                        csv_data = transform_json(data, dataset, fields_to_extract, counter=counter)
                        if check.check(csv_data):
                            csv_row = ','.join(map(quote_field, csv_data))
                            outfile.write(csv_row + '\n')
                            line_count += 1
                    except WrongKind as e:
                        check.record_wrong_kind(e, data.get('id'))

            if check.mismatches:
                reader.print_failed(line_count)
            check.raise_if_any(output_path.name)
            temp_path.rename(output_path)

    except Exception:
        if temp_path.exists():
            temp_path.unlink()
        raise

    input_size = os.path.getsize(input_file)
    output_size = os.path.getsize(output_file)

    print(f"[sdp] {Path(input_file).name} -> {Path(output_file).name}")
    print(f"[sdp] Rows: {line_count:,}, Output: {output_size / (1024**3):.2f} GB")
    for summary_line in reader.summary_lines():
        print(summary_line)
    if counter['retrieved_2nd_on_zero']:
        print(f"[sdp] _meta.retrieved_2nd_on of 0, read as absent: {counter['retrieved_2nd_on_zero']:,} rows")

    return input_size, output_file


def parse_to_csv(
    input_file: str,
    output_dir: str,
    data_type: str,
    platform_config: Dict,
    use_type_subdir: bool = True
) -> str:
    """
    Parse a decompressed Reddit JSON file to CSV or Parquet.

    Output format is determined by platform_config['file_format'] (default: 'csv').

    Args:
        input_file: Path to decompressed JSON file (e.g., RC_2023-01)
        output_dir: Directory for output file (or base dir if use_type_subdir=True)
        data_type: 'submissions' or 'comments'
        platform_config: Loaded platform configuration dict (fields, field_types, etc.)
        use_type_subdir: If True, output to output_dir/data_type/ (default: True)

    Returns:
        Path to the output file

    Raises:
        ConfigurationError: If config is missing required keys or still names is_deleted
    """
    refuse_is_deleted(platform_config)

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

    # Configure logging
    log_filename = output_dir / f"parsing_errors_{data_type}.log"

    # Determine output filename
    input_path = Path(input_file)
    ext = '.parquet' if file_format == 'parquet' else '.csv'
    output_file = output_dir / f"{input_path.name}{ext}"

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
        )
    finally:
        logger.removeHandler(log_handler)
        log_handler.close()
        # Remove the log when nothing was written to it, whether the file succeeded or failed
        try:
            if log_filename.exists() and log_filename.stat().st_size == 0:
                log_filename.unlink()
        except Exception:
            pass

    return output_path


def _parse_file_worker(args: Tuple[str, str, str, Dict]) -> Tuple[str, str, str]:
    """
    Worker function for parallel parsing. Must be at module level for pickling.

    Args:
        args: Tuple of (input_file, output_dir, data_type, platform_config)

    Returns:
        Tuple of (input_file, output_path, data_type)
    """
    input_file, output_dir, data_type, platform_config = args
    output_path = parse_to_csv(input_file, output_dir, data_type, platform_config)
    return input_file, output_path, data_type


def parse_files_parallel(
    files: List[Tuple[str, str]],
    output_dir: str,
    platform_config: Dict,
    workers: int
) -> List[Tuple[str, str]]:
    """
    Parse multiple Reddit JSON files in parallel.

    Args:
        files: List of tuples (input_file, data_type)
        output_dir: Directory for output files
        platform_config: Loaded platform configuration dict
        workers: Number of parallel workers

    Returns:
        List of tuples (output_path, data_type) in the same order as input

    Raises:
        ConfigurationError: If the config still names is_deleted
    """
    refuse_is_deleted(platform_config)

    if not files:
        return []

    print(f"[sdp] Starting parallel parsing with up to {workers} workers for {len(files)} files")

    # Prepare arguments for workers
    worker_args = [
        (input_file, output_dir, data_type, platform_config)
        for input_file, data_type in files
    ]
    
    results = []
    with ProcessPoolExecutor(max_workers=workers) as executor:
        # Submit all tasks
        futures = [executor.submit(_parse_file_worker, args) for args in worker_args]
        
        # Collect results in order
        for (input_path, _), future in zip(files, futures):
            try:
                input_file, output_path, data_type = future.result()
                results.append((output_path, data_type))
            except Exception as e:
                print(f"[sdp] Error parsing {Path(input_path).name}: {e}")
                raise
    
    print(f"[sdp] Parallel parsing complete: {len(results)} files processed")
    return results
