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

The parser adds Reddit-specific work on top of plain field extraction: it detects deleted and removed content and names the removal, reads the retrieval time from whichever field each era of dumps carries, splits the dump's `edited` field in two, marks advertising submissions, converts the base-36 ids to numbers, and applies four named conversions to values that some dumps hold in another form. Every other value is written as the dump gives it, and must be exactly of its column's type: a file with a value that does not fit is not written (see [Parsing](parsing.md#how-parse-checks-every-row)).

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

The template extracts 33 fields for submissions and 21 for comments, after `dataset` and `id`, in this order within each data type:

| Group | Field | Type | Data types | How it is filled |
|-------|-------|------|------------|------------------|
| Core | `retrieved_utc` | integer | both | The retrieval time (see [Retrieval time](#retrieval-time)) |
| Core | `created_utc` | integer | both | The dump's value; text of digits becomes an integer (see [Named conversions](#named-conversions)) |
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
| Status | `stickied` | boolean | both | The dump's value |
| Status | `gilded` | integer | both | The dump's value |
| Status | `distinguished` | text | both | The dump's value |
| Status | `locked`, `quarantine`, `over_18` | boolean | submissions | The dump's values |
| Status | `spoiler` | boolean | submissions | The dump's value (see [Subreddit type, spoiler and post hint](#subreddit-type-spoiler-and-post-hint)) |
| Status | `is_deleted` | boolean | both | Whether the record was deleted or removed (see [Deleted and removed content](#deleted-and-removed-content)) |
| Status | `removal_type` | text | both | The name of the removal; empty when the record is not removed (see [Deleted and removed content](#deleted-and-removed-content)) |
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

**A field the dump does not have is stored empty.** When a record lacks a field, or holds null for it, the column is empty (NULL): a missing boolean such as `is_submitter` is not stored as false, a missing `subreddit` or `author` is not stored as empty text, and `removal_type` is empty for a record that is not removed. `subreddit` and `author` are lowercased only when they are text.

Edit the `fields` section in `config/sources/reddit/platform.yaml` to choose which fields are extracted, or run `python sdp.py source configure reddit` to reconfigure interactively (or **Reconfigure…** on the source's page in the [web UI](webui.md#reconfiguring-a-source-and-its-classifiers)). A field you add needs an entry in `field_types` too: parse refuses a source whose written columns are not all typed, before it reads any file.

## Named conversions

The parser changes the form of a source value only through these four rules, each for a form that the dumps are known to hold. Any other value that does not match its column's type fails the file.

| Field | The dump gives | Stored as |
|-------|----------------|-----------|
| `created_utc` | Text of ASCII digits, for example `"1136073600"` | That integer, `1136073600` |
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

`is_deleted` is true when the record was deleted or removed, false otherwise. `removal_type` names the removal, in the source's own words, lowercased; it is empty when the record is not removed.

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
| empty | Not removed | |

The fields are read in a fixed order, and the first one that marks the record decides its name: `_meta.removal_type`, `_meta.was_deleted_later`, `removed_by_category`, `spam`, `removed`, `banned_by`, the text of `body` or `selftext`, then `author`. A record marked only by `_meta.was_deleted_later` takes its name from a later field when one marks it, else `deleted`. At every step a missing field, null and empty text say nothing; a value of another kind (a number in `removed_by_category`, for example) fails the file. The order and the eras of each field are in [Platforms](../architecture/platforms.md#is_deleted-and-removal_type-waterfall-algorithm).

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
