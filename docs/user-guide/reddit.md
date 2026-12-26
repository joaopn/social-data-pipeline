---
title: "Reddit dumps"
parent: "User guide"
nav_order: 4
---
# Reddit dumps

This page covers the Reddit data dumps from [Arctic Shift](https://github.com/ArthurHeitmann/arctic_shift): where to put them, which fields you get, and how they are typed and indexed. You end up with one table (or collection) of submissions and one of comments per database.

## What the pipeline handles

The Reddit platform (`PLATFORM=reddit`) is the default and the only built-in platform. A source named `reddit` gets it: `python sdp.py source add reddit` copies the Reddit template, and any other source name becomes a custom platform (see [Your own data and Hugging Face](custom-data.md)).

| Type | File pattern | Description |
|------|--------------|-------------|
| `submissions` | `RS_YYYY-MM.*` | Reddit posts (submissions) |
| `comments` | `RC_YYYY-MM.*` | Reddit comments |

The parser adds Reddit-specific work on top of plain field extraction: it works out whether each record was available when it was retrieved, names the removal of deleted and removed content, marks records that were removed at first and then restored, reads the retrieval time from whichever field each era of dumps carries, splits the dump's `edited` field in two, marks advertising submissions, stores the advertising rating of each submission's subreddit, converts the base-36 ids to numbers, and applies four named conversions to values that some dumps hold in another form. Every other value is written as the dump gives it, and must be exactly of its column's type: a file with a value that does not fit is not written (see [Parsing](parsing.md#how-parse-checks-every-row)).

## Where to put the dumps

Put each type in its own subfolder of the source's dumps directory (asked by `python sdp.py source add reddit`, default `data/dumps/reddit/`). This is the layout of the Arctic Shift torrents:

```
data/dumps/reddit/
├── submissions/
│   ├── RS_2024-01.zst      # one file per month
│   └── RS_2024-02.zst
└── comments/
    ├── RC_2024-01.zst
    └── RC_2024-02.zst
```

Parse looks only inside `submissions/` and `comments/`. Files placed directly in `data/dumps/reddit/` are not detected, and the run reports `Found 0 compressed files`.

Supported compressed formats are `.zst`, `.gz`, `.xz` and `.tar.gz`. Already-decompressed files can go in `data/extracted/reddit/<type>/` instead, and parse picks them up from there.

File patterns (from `config/sources/reddit/platform.yaml`):

| Stage | Pattern | Example |
|-------|---------|---------|
| Compressed dump | `RS_(\d{4}-\d{2})\..+` | `RS_2024-01.zst`, `RS_2024-01.gz` |
| Decompressed | `RS_(\d{4}-\d{2})` | `RS_2024-01` |
| Parsed Parquet | `RS_(\d{4}-\d{2})\.parquet` | `RS_2024-01.parquet` |
| Parsed CSV | `RS_(\d{4}-\d{2})\.csv` | `RS_2024-01.csv` |

Comments use the same patterns with `RC_`.

## Mandatory fields

These fields are always emitted by the parser regardless of the `fields` config and are `NOT NULL` in the database schema:

| Field | Type | Description |
|-------|------|-------------|
| `dataset` | char(7) | Derived from the file name (`RS_2024-01` → `2024-01`) |
| `id` | text | Reddit's base-36 unique identifier, stored whole whatever its length |

A record without an `id` (missing, null or empty text) gives no row: it is counted, and the file fails at its end like a value that does not fit its column.

`retrieved_utc` is always emitted by the parser too, but its database column is nullable by design: pre-2010 Arctic Shift dumps have no retrieval timestamp, so those rows store NULL. When the same id appears in several dumps, a row with a real timestamp always wins over one with NULL. How the parser picks the timestamp is under [Retrieval time](#retrieval-time); the full deduplication order is in [Databases and ingestion](../architecture/databases.md#fast-initial-load-new-tables).

## Fields

The template extracts 35 fields for submissions and 22 for comments, after `dataset` and `id`, in this order within each data type:

| Group | Field | Type | Data types | How it is filled |
|-------|-------|------|------------|------------------|
| Core | `retrieved_utc` | integer | both | The retrieval time (see [Retrieval time](#retrieval-time)) |
| Core | `created_utc` | integer | both | The dump's value; text of digits, or a whole number written with a decimal point, becomes an integer (see [Named conversions](#named-conversions)) |
| Core | `id10` | bigint | submissions | The base-10 value of `id` (see [id10](#id10)) |
| Core | `score` | integer | both | The dump's value |
| Core | `upvote_ratio` | float | submissions | The dump's value; an integer becomes a float (see [Named conversions](#named-conversions)) |
| Core | `num_comments` | integer | submissions | The dump's value |
| Core | `num_crossposts` | integer | submissions | The dump's value |
| Core | `crosspost_parent` | text | submissions | The dump's value: the full id of the submission this one is a crosspost of |
| Core | `link_id` | text | comments | The dump's value, stored whole |
| Core | `parent_id` | text | comments | The dump's value, stored whole; a number is written as a Reddit id (see [Named conversions](#named-conversions)) |
| Core | `controversiality` | boolean | comments | The dump's 0 and 1 as false and true (see [Named conversions](#named-conversions)) |
| Core | `total_awards_received` | integer | both | The dump's value |
| Subreddit | `subreddit` | text | both | The dump's value, lowercased |
| Subreddit | `subreddit_type` | text | both | The dump's value (see [Subreddit type, spoiler and post hint](#subreddit-type-spoiler-and-post-hint)) |
| Subreddit | `subreddit_subscribers` | integer | submissions | The dump's value |
| Subreddit | `subreddit_ad_status` | text | submissions | Reddit's advertising rating of the subreddit: the dump's word, else its number as text (see [Advertising rating of the subreddit](#advertising-rating-of-the-subreddit)) |
| Status | `stickied` | boolean | both | The dump's value |
| Status | `gilded` | integer | both | The dump's value |
| Status | `distinguished` | text | both | The dump's value |
| Status | `locked`, `quarantine`, `over_18` | boolean | submissions | The dump's values |
| Status | `spoiler` | boolean | submissions | The dump's value (see [Subreddit type, spoiler and post hint](#subreddit-type-spoiler-and-post-hint)) |
| Status | `is_available` | boolean | both | Whether the record was available at the stored retrieval time (see [Deleted and removed content](#deleted-and-removed-content)) |
| Status | `removal_type` | text | both | The name of the removal seen at either retrieval, also one that was undone; empty when none was seen (see [Deleted and removed content](#deleted-and-removed-content)) |
| Status | `was_initially_deleted` | boolean | both | Whether the dump marks the record as removed at the first retrieval and available again at the second; empty when it was not retrieved twice (see [Deleted and removed content](#deleted-and-removed-content)) |
| Status | `is_ad` | boolean | submissions | Whether the submission is an advertisement (see [Edits and advertisements](#edits-and-advertisements)) |
| Status | `is_edited` | boolean | both | Whether the record was edited (see [Edits and advertisements](#edits-and-advertisements)) |
| Status | `edited_on` | integer | both | When it was edited, as a Unix time (see [Edits and advertisements](#edits-and-advertisements)) |
| Author | `author` | text | both | The dump's value, lowercased |
| Author | `author_flair_text` | text | both | The dump's value |
| Author | `author_created_utc` | integer | both | The dump's value |
| Author | `is_submitter` | boolean | comments | The dump's value |
| Content | `post_hint` | text | submissions | The dump's value (see [Subreddit type, spoiler and post hint](#subreddit-type-spoiler-and-post-hint)) |
| Content | `link_flair_text`, `domain`, `url`, `title`, `selftext` | text | submissions | The dump's values |
| Content | `body` | text | comments | The dump's value |

The `field_types` section of `config/sources/reddit/platform.yaml` also types fields that are not in the default lists: `comment_karma` and `link_karma` (integer), `profile_over_18` and `active` (boolean), and the language columns that lingua adds, `lang` and `lang2` (`['varchar', 2]`), `lang_prob` and `lang2_prob` (float), `lang_chars` (integer). What each type accepts (an `integer` is a whole number within 32 bits, a `float` a 32-bit float) is under [How parse checks every row](parsing.md#how-parse-checks-every-row).

**A field the dump does not have is stored empty.** When a record lacks a field, or holds null for it, the column is empty (NULL): a missing boolean such as `is_submitter` is not stored as false, a missing `subreddit` or `author` is not stored as empty text, and `removal_type` is empty for a record on which no removal was seen. `subreddit` and `author` are lowercased only when they are text.

Edit the `fields` section in `config/sources/reddit/platform.yaml` to choose which fields are extracted, or run `python sdp.py source configure reddit` to reconfigure interactively (or **Reconfigure…** on the source's page in the [web UI](webui.md#reconfiguring-a-source-and-its-classifiers)). A field you add needs an entry in `field_types` too: parse refuses a source whose written columns are not all typed, before it reads any file.

## Named conversions

The parser changes the form of a field stored under its own name only through these four rules, each for forms that the dumps are known to hold. Any other value that does not match its column's type fails the file. Columns that the parser derives from other fields have their rules in their own sections below; one of them, `subreddit_ad_status`, writes a number as text (see [Advertising rating of the subreddit](#advertising-rating-of-the-subreddit)).

| Field | The dump gives | Stored as |
|-------|----------------|-----------|
| `created_utc` | Text of ASCII digits, for example `"1136073600"`, or a whole number written with a decimal point, for example `1682899200.0` | That integer, `1136073600` or `1682899200`. A number with a fractional part fails the file |
| `upvote_ratio` | An integer, `0` or `1` | The same number as a float, `0.0` or `1.0` |
| `parent_id` | A number: the parent's base-10 id without its prefix | The number in base 36 with the prefix `t3_` when that equals the record's `link_id` (the parent is the submission), else `t1_` (the parent is a comment). `32053427645` becomes `t1_eq3s725` |
| `controversiality` | `0` or `1` | `false` or `true`. Any other value fails the file |

## Retrieval time

`retrieved_utc` is the first of these the record holds:

1. `_meta.retrieved_2nd_on`, the time of the second retrieval in dumps from 2023-11 on.
2. `retrieved_utc`.
3. `retrieved_on`, the field's name in older dumps.

A null counts as absent at every level, and so does a `_meta.retrieved_2nd_on` of 0. The run prints how many rows of a file had a second retrieval of 0, for example `_meta.retrieved_2nd_on of 0, read as absent: 1 rows`. When none of the three is present (pre-2010 dumps), `retrieved_utc` is empty.

## Edits and advertisements

The dump's `edited` field holds `false`, `true` or the time of the edit, so it becomes two columns. Dumps from 2023-11 on also say in `_meta.is_edited` whether the text changed between the dump's two retrievals.

| Column | Value |
|--------|-------|
| `is_edited` | True when `edited` is true or a time, or when `_meta.is_edited` is true; false when `edited` is false and `_meta.is_edited` is not true; empty otherwise (no `edited`, or a null one, and no `_meta.is_edited` of true) |
| `edited_on` | The time in `edited` when it is one, as a whole number of seconds; empty otherwise |

A time in `edited` with a fraction of a second, or an `edited` or `_meta.is_edited` of another kind (a text, for example), fails the file.

`is_ad` (submissions) is true when `promoted` is true, when `is_created_from_ads_ui` is true, or when the record carries the key `promoted` at all, whatever its value; it is false otherwise. A `promoted` or `is_created_from_ads_ui` that is neither a boolean nor null fails the file.

## Advertising rating of the subreddit

`subreddit_ad_status` (submissions) is Reddit's advertising rating of the subreddit a submission was posted in. It rates the subreddit, not the submission: the submission's own rating (`whitelist_status` and `wls` in the dumps) is not stored. It is not an NSFW flag either.

The dumps carry this rating in two fields: as a word in `parent_whitelist_status` (for example `all_ads`) and as a number in `pwls` (for example `6`). The column takes the first of these that the record holds:

1. **The word**, when `parent_whitelist_status` is a non-empty text. It is stored exactly as it comes: not lowercased and not checked against a list.
2. **The number, written as text**, when there is no word and `pwls` is an integer: `6` is stored as the text `6`. Any integer is accepted, and none is translated to a word.
3. **Empty** (NULL), when the record has neither. A missing field, a null and an empty word all count as absent.

A value of another kind in either field fails the file, even when the other field would have decided: a `parent_whitelist_status` that is neither a text nor null, or a `pwls` that is neither an integer nor null (a text such as `"6"`, a boolean, or a number with a decimal point such as `6.0`).

### What the column holds in each period

Which of the two fields a dump has depends on its month, so the same rating appears as a word in one period and as a number in another:

| Dumps | Fields in the dump | `subreddit_ad_status` holds |
|-------|--------------------|-----------------------------|
| 2005-06 to 2010-12 | `parent_whitelist_status` | The word |
| 2011-01 to 2017-07 | Neither | Nothing: empty on every submission |
| 2017-08 to 2018-02 | `parent_whitelist_status` | The word |
| 2018-03 to 2024-09 | Both | The word, or the number on a record that has only the number |
| 2024-10 | Both, but the word stops partway through the month | The word, or the number: 8,507,314 of the month's 38,990,206 submissions have only the number |
| From 2024-11 on | `pwls` | The number, as text |

In the periods that have the fields, they are often null, and the column is then empty: both are empty on 36 % of the submissions of 2018-06 and on 52 % of those of 2026-11. An empty value says only that the record carries no rating. It does not say that the subreddit had no advertising; the word for that is `no_ads`.

### Why numbers are not translated

The dumps do not say what each number means. The only evidence is which word came with which number on the records that have both. These are the counts over all 11,904,498 submissions of 2018-06 and all 38,990,206 of 2024-10:

| `pwls` | `parent_whitelist_status` in 2018-06 (records) | `parent_whitelist_status` in 2024-10 (records) |
|--------|------------------------------------------------|------------------------------------------------|
| 0 | `no_ads` (167,265) | Not in the month |
| 1 | `house_only` (869,769), `promo_specified` (11,752), `promo_adult` (65) | `house_only` (435) |
| 3 | `promo_adult_nsfw` (753,960) | Not in the month |
| 5 | `promo_all` (40,591) | Not in the month |
| 6 | `all_ads` (5,755,932) | `all_ads` (7,460,304) |
| 7 | Not in the month | `some_ads` (1,010,654) |

The number 1 came with three different words, so a record that has only `1` does not say which of the three it is. Storing one of them would be a guess, so the parser stores every number as the dump gives it, and you can apply a translation of your own.

- In 2024-10, the submissions with a number and no word have `6` (7,474,672), `7` (1,032,201) or `1` (441).
- No word came with two different numbers. The numbers 2 and 4 are in neither month.
- In Arctic Shift's published per-month statistics, `promo_adult` is last listed in 2018-09 and `promo_specified` in 2018-10.
- The pairing in the table reproduces the monthly mean of `pwls` in those statistics within 0.04 for every month from 2018-04 to 2024-10. It does not for 2018-03, the first month with numbers (3.71 published, 5.14 computed), so the numbers of that month are unexplained. Its records that have a word are unaffected, since the word is what is stored.

### Comparing words and numbers

To compare submissions across the change from words to numbers, turn the words into numbers in your query, not the numbers into words. In the table each word has exactly one number, while the number 1 has three words. The cost is that `house_only`, `promo_specified` and `promo_adult` become one group:

```sql
CASE subreddit_ad_status
    WHEN 'no_ads' THEN '0'
    WHEN 'house_only' THEN '1'
    WHEN 'promo_specified' THEN '1'
    WHEN 'promo_adult' THEN '1'
    WHEN 'promo_adult_nsfw' THEN '3'
    WHEN 'promo_all' THEN '5'
    WHEN 'all_ads' THEN '6'
    WHEN 'some_ads' THEN '7'
    ELSE subreddit_ad_status
END
```

The `ELSE` keeps numbers, empty values and any word that is not in the table as they are. This translation is yours, not the dump's: it rests on the two months counted above, and the dumps before 2018-03 have no numbers to check it against. The numbers stand for categories, so do not average them.

## Subreddit type, spoiler and post hint

These three fields are stored as the dump has them: nothing is derived, lowercased or translated. Only some dumps have them:

| Field | Dumps that have it | Values |
|-------|--------------------|--------|
| `subreddit_type` | Submissions of 2005-06 to 2010-12 and from 2017-11 on; comments from 2017-11 on | `public`, `restricted`, `user`, `private`, `archived`, `gold_restricted`, `gold_only`, `employees_only` |
| `spoiler` | Submissions of 2005-06 to 2010-12 and from 2016-10 on | true, false |
| `post_hint` | Submissions of 2005-06 to 2010-12 and from 2014-01 on, on part of the records only (38.7 % of all submissions) | `image`, `link`, `self`, `rich:video`, `hosted:video`, `video`, `gallery` |

A record whose dump does not have the field, or that has no value or null for it, gets an empty value (NULL), never `false` or empty text. An empty `spoiler` therefore does not say that the submission was not marked as a spoiler.

In dumps from 2023-11 on, Arctic Shift retrieves each record a second time about 36 hours after the first and refreshes a fixed list of fields (see [Retrieval time](#retrieval-time)): `spoiler` is on that list, while `subreddit_type` and `post_hint` are not and hold the value of the first retrieval.

## id10

`id10` holds the base-10 value of the base-36 `id`, for applications that need numeric ids or sorting. It is computed only when `id10` is listed in the data type's `fields` (submissions, by default). It is read only from an id made of digits and lowercase letters: any other id fails the file, and so does an id whose value does not fit in a 64-bit `bigint`. See [Platforms](../architecture/platforms.md#id10-base-36-conversion).

## Deleted and removed content

In the dumps from 2023-11 on, Arctic Shift retrieves records twice, the second time about 36 hours after the first, and merges the two into one record. A record can therefore be deleted or removed at the first retrieval and back at the second (a **restored** record), or the other way round. Three columns keep these cases apart:

| Column | Question it answers | Empty when |
|--------|---------------------|------------|
| `is_available` | Was the record available at the stored retrieval time, `retrieved_utc`? | Never |
| `removal_type` | Which removal was seen, at either retrieval? | No removal was seen |
| `was_initially_deleted` | Does the dump mark the record as deleted or removed at the first retrieval and available again at the second? | The record was not retrieved a second time |

### The cases side by side

| Case | `is_available` | `was_initially_deleted` | `removal_type` |
|------|----------------|-------------------------|----------------|
| Never removed, retrieved twice | true | false | empty |
| Never removed, retrieved once or from a dump older than 2023-11 | true | empty | empty |
| Deleted or removed at the stored retrieval | false | false, or empty when retrieved once or from a dump older than 2023-11 | The removal's name |
| Restored: removed at the first retrieval, available at the second | true | true | The name of the removal that was undone |
| Marked as restored, but the text is still `[removed]` or `[deleted]` | false | true | The removal's name |
| Restored, and marked as deleted again | false | true | The removal's name |

### is_available

`is_available` says whether the record was available at the stored retrieval time, which is the time in `retrieved_utc`. The first of these rules that applies decides:

1. **Restored: true.** `_meta.was_initially_deleted` is true, `_meta.was_deleted_later` is not true, and the text (`body` or `selftext`) is not exactly `[removed]` or `[deleted]`. The mark says that the record came back, and the text says whether it is there: some records carry the mark while their text is still `[removed]`, and those go on to the next rule. The other fields that mark a removal are not read for this decision, because they hold what the first retrieval saw.
2. **Marked as deleted or removed: false.** Any of the fields that give `removal_type` its name marks the record (see [removal_type](#removal_type)).
3. **Everything else: true.** This includes a record with no mark at all. The dumps have no field that says "available", so true here means that nothing in the record says it was deleted or removed.

For a record retrieved once, `is_available` is the state at that one retrieval. If the record was deleted later, the dump does not know it. This is not limited to the older dumps: in the 2026-11 comments dump, 24.5 % of the records have no `_meta` and so no second retrieval.

### removal_type

`removal_type` names the removal that was seen at either retrieval, in the source's own words, lowercased. On a restored record it names the removal that was undone, so a value in `removal_type` does not by itself mean that the record was not available: use `is_available` for that.

| `removal_type` | What it means | Where it comes from |
|----------------|---------------|---------------------|
| `deleted` | Deleted | `_meta.removal_type` or `removed_by_category` `deleted`; a `body` or `selftext` of exactly `[deleted]`; an `author` of `[deleted]`; `_meta.was_deleted_later` true with no other mark |
| `removed` | Removed, without saying by whom | `_meta.removal_type` `removed`; the `removed` flag true; a `body` or `selftext` of exactly `[removed]` |
| `author` | The source's category `author`, kept apart from `deleted` | `_meta.removal_type` or `removed_by_category` |
| `moderator` | A moderator of the subreddit | `_meta.removal_type` or `removed_by_category` `moderator`; a `banned_by` holding any name other than AutoModerator |
| `automod_filtered` | AutoModerator | `_meta.removal_type` or `removed_by_category` `automod_filtered`; a `banned_by` of `AutoModerator` (in any case) |
| `reddit` | Reddit | `_meta.removal_type` or `removed_by_category` `reddit`; `_meta.removal_type` `removed by reddit`; the `spam` flag true; a `banned_by` of true (or the text `true`) |
| `anti_evil_ops` | Reddit's Anti-Evil Operations | `_meta.removal_type` or `removed_by_category` |
| `admin` | A Reddit admin | `_meta.removal_type` or `removed_by_category` |
| `community_ops` | Reddit Community Operations | `_meta.removal_type` or `removed_by_category` |
| `content_takedown` | A legal takedown | `_meta.removal_type` or `removed_by_category` |
| `copyright_takedown` | A copyright takedown | `_meta.removal_type` or `removed_by_category` |
| `trademark_takedown` | A trademark takedown | `_meta.removal_type` or `removed_by_category` |
| Any other text | The category as the source gives it, lowercased | `_meta.removal_type` or `removed_by_category` |
| empty | No removal was seen | |

The fields are read in a fixed order, and the first one that marks the record decides its name: `_meta.removal_type`, `_meta.was_deleted_later`, `removed_by_category`, `spam`, `removed`, `banned_by`, the text of `body` or `selftext`, then `author`. A record marked only by `_meta.was_deleted_later` takes its name from a later field when one marks it, else `deleted`. At every step a missing field, null and empty text say nothing; a value of another kind (a number in `removed_by_category`, for example) fails the file. The order and the eras of each field are in [Platforms](../architecture/platforms.md#is_available-removal_type-and-was_initially_deleted-waterfall-algorithms).

### was_initially_deleted

The first of these rules that applies decides:

1. `_meta.was_initially_deleted` is true: **true**.
2. `_meta.was_initially_deleted` is false: **false**.
3. The record has a second retrieval, that is, a `_meta.retrieved_2nd_on` that is not missing, null or 0 (the same reading as for [`retrieved_utc`](#retrieval-time)): **false**. The dumps write the mark only when it is true, so its absence on a record retrieved twice is an answer.
4. Otherwise: **empty**.

False and empty say different things. False means that the second retrieval looked at the record again and did not mark it as restored. Empty means that nobody looked again: the record was retrieved once, or its dump is older than 2023-11. In a query, `was_initially_deleted = false` leaves out the empty rows too.

The column is the dump's mark and nothing more: it is also true on a record whose text is still `[removed]`, so it does not say that the text is there. `is_available` does take the text into account.

A `_meta.was_initially_deleted` that is neither a boolean nor null fails the file.

### What a record marked as restored holds

Over the dumps of 2023-11 to 2026-11, 58,469,934 comments and 27,010,873 submissions carry `_meta.was_initially_deleted`. Most of them are available records, but not all their columns are comparable with those of other records:

- **The text is restored on nearly all of them.** `body` or `selftext` then holds what the second retrieval found. On a few it is still `[removed]` (see the counts below), and `is_available` is false.
- **`is_edited` is true when the text was restored.** The dump marks the restoration as a change of text (`_meta.is_edited`), so on these records `is_edited` does not say that the author edited anything. A few records whose text was not restored lack that mark, and their `is_edited` depends on the dump's `edited` alone.
- **Only some fields are refreshed.** The second retrieval replaces the values of `archived`, `controversiality`, `downs`, `hide_score`, `locked`, `num_comments`, `num_crossposts`, `over_18`, `score`, `score_hidden`, `spoiler`, `stickied`, `ups` and `upvote_ratio`. Every other field, apart from the restored text, keeps the value of the first retrieval, taken while the record was removed. Among the stored columns, `author_flair_text` and `distinguished` are therefore almost always empty on restored comments.

These figures come from the first 3,000,000 comments of the 2026-10 dump:

| | Restored comments (15,597) | Other comments retrieved twice (2,981,380) |
|---|---|---|
| `is_edited` is true | All | 4.6 % |
| `author_flair_text` has a value | 0.1 % | 16.3 % |
| `distinguished` has a value | 0.2 % | 3.4 % |

All 15,597 have a second retrieval time, a `body` that is not `[deleted]` or `[removed]` and an `author` that is not `[deleted]`. Of these, 196 are also marked as deleted later, so their `is_available` is false although their text is there; the other 15,401 are available.

The whole 2026-10 comments dump also holds records with the mark and no restored text. 766,776 comments carry the mark. On 2,700 of them that are not marked as deleted later, the `body` is still `[removed]`; all of these have `_meta.removal_type` `removed by reddit` (stored as `reddit`) and the dump's `removal_reason` `legal`, and the first was created on 2026-10-06. 892 more have the `body` `[removed]` and are also marked as deleted later. `is_available` is false on all of these. 2,684 of the 766,776 have no `_meta.is_edited`, and the `body` of each of those is `[removed]`.

No restored submission was examined: what this section says about submissions rests on Arctic Shift's description of the merge.

To leave restored records out of an analysis of flairs, distinguished comments or edits, drop the rows where `was_initially_deleted` is true and keep both the false and the empty ones.

### Data parsed with is_deleted

Earlier versions stored `is_deleted` instead of `is_available`. It was true when the record was seen deleted or removed at either of the two retrievals. `is_available` is its opposite on every record except those marked as restored, not marked as deleted again, and with a text that is not `[removed]` or `[deleted]`: those had `is_deleted` true and have `is_available` true. `removal_type` named the removal seen at either retrieval then, and still does.

The column has a new name because it says something else, and `is_deleted` is no longer written. Parse refuses a source whose `platform.yaml` still names `is_deleted` in `field_types` or in a `fields` list, before it reads or decompresses any file. To update the file, run `python sdp.py source add reddit` and answer yes to "Reconfigure?", which writes it again from the template, or edit it: put `is_available` in place of `is_deleted` in `field_types` and in both `fields` lists.

## Database indexes

Default indexes (from `platform.yaml`):

| Type | Indexed fields |
|------|----------------|
| Submissions | `dataset`, `author`, `subreddit`, `domain` |
| Comments | `dataset`, `author`, `subreddit`, `link_id` |

Override them in the source's `platform.yaml` or `postgres.yaml`, or run `python sdp.py source configure reddit`.

Classifier tables (`comments_lingua`, `submissions_toxicity_en`, and so on) are not covered by these defaults. They have their own sets, `ml_indexes` (postgres_ml) and `sr_ml_indexes` (sr_ml), keyed by table name and shipped empty in the template:

```yaml
ml_indexes:
  comments_lingua: [lang]
sr_ml_indexes:
  comments_lingua: [lang]
```

There is no fallback from these to `indexes`, because the base fields name columns the classifier tables do not have. `python sdp.py db create-indexes` writes to the right set automatically.

For StarRocks, a plain list means a bitmap index; use `{bitmap: [...], bloomfilter: [...]}` to pick per column. See [Choosing a StarRocks index type](databases.md#choosing-a-starrocks-index-type).
