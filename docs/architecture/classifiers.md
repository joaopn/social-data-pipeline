---
title: "Classifiers"
parent: "Architecture"
nav_order: 4
---
# Classifiers

The classifier profiles read parsed files and write one output file per input file into `output/<source>/<classifier>/`: `lingua` detects language on the CPU, `ml` runs Hugging Face models on one or more NVIDIA GPUs. This page describes how each works, the text cleaning both share, how they resume, what the outputs contain and who reads them, and how a custom Python classifier plugs into the registry. Running and configuring them is on [Language detection and classifiers](../user-guide/classifiers.md).

## How it connects

```mermaid
flowchart TD
    SETUP["source add, or source add-classifiers"] --> LY["config/sources/name/lingua.yaml"]
    SETUP --> MY["config/sources/name/ml.yaml"]
    BASEL["config/lingua"] --> LINGUA["run lingua, PROFILE lingua"]
    LY --> LINGUA
    BASEM["config/ml"] --> ML["run ml, PROFILE ml"]
    MY --> ML
    PARSED["data/parsed"] --> LINGUA
    LINGUA --> OL["data/output/lingua"]
    LINGUA --> OLI["data/output/lingua_ingest"]
    OL --> ML
    PARSED --> ML
    ML --> OC["data/output/toxic_roberta, go_emotions, ..."]
    OL --> BASE["postgres_ingest or sr_ingest"]
    OLI --> CLS["postgres_ml or sr_ml"]
    OC --> CLS
    OC --> REPAIR["repair and convert scripts"]
```

Both profiles run the same module, `orchestrators/ml.py`, switched by the `PROFILE` variable each compose service sets. `ml` reads the Lingua output by default (`use_lingua: true`) so it can skip texts outside each model's languages; the database stage loads each output folder as its own table.

## The two profiles

| | `lingua` | `ml` |
|---|---|---|
| Hardware | CPU (Rust library, many threads) | One or more NVIDIA GPUs |
| Image | The CPU image | The GPU image (PyTorch, ONNX Runtime) |
| Runs | The `lingua` language detector | Each classifier in `gpu_classifiers` |
| Input | `parsed/` | `output/lingua/` when `use_lingua: true`, else `parsed/` |
| Output rows | Every input row | Only rows that were classified |
| Base config | `config/lingua/pipeline.yaml`, `cpu_classifiers.yaml` | `config/ml/pipeline.yaml`, `gpu_classifiers.yaml` |
| Source override | `config/sources/<name>/lingua.yaml` | `config/sources/<name>/ml.yaml` |

A run of `ml` can also go to a GPU worker on another machine, which runs the same stage there on the source's folders in a shared folder (see [A GPU worker](../user-guide/gpu-worker.md)).

`--filter "<glob>"` narrows the input files and `--classifier <name>` runs only one classifier from the list. Each entry of the run list is a name (all data types) or `{name, data_types}` (only those data types). Every classifier other than `lingua` must have a `suffix` and a `model`, and `lingua` a `suffix` and `languages`, or the run stops with a config error; a name in the run list with no settings at all is skipped with a message. In the `lingua` profile every entry of `languages` must also be a language Lingua knows: an unknown name stops the run before any file is processed, with a message that says to remove the entry, not to correct its spelling, because a corrected name adds a language and changes which rows existing classifier outputs should contain.

## Text cleaning pipeline

Both profiles clean text the same way before classifying it:

1. Concatenate the configured text columns (for example title + selftext for submissions).
2. Remove exact strings: `[deleted]`, `[removed]`, `[unavailable]`.
3. Remove regex patterns: URLs (`https?://\S+`), subreddit mentions (`r/\w+`), user mentions (`u/\w+`).
4. Normalize whitespace.

The cleaning is configured with `text_columns`, `remove_strings` and `remove_patterns` in each profile's classifier config file.

## How lingua works

1. **Text cleaning**: removes the configured strings (`[deleted]`, `[removed]`, `[unavailable]`) and patterns (URLs, subreddit and user mentions), then normalizes whitespace.
2. **Text validity filtering**: texts shorter than `min_chars` (default 5) after cleaning are skipped and get empty language values.
3. **Detection**: texts are sorted by length (descending) for the best Rayon parallel use. Detection runs in configurable batches (default 2M rows) to bound memory, over the languages listed in `languages`.
4. **Output**: appends the language columns to the original data, in the same format as the input (Parquet or CSV).
5. **Row check**: the output must have exactly as many rows as the input; otherwise it is deleted and the file counts as failed.

| Column | Meaning |
|--------|---------|
| `lang`, `lang2` | Most and second most likely language, ISO 639-1 code; empty when its confidence is 0.0 (see below) or the text is shorter than `min_chars` |
| `lang_prob`, `lang2_prob` | Their confidence, above 0 and up to 1, rounded to 4 decimals and stored as 32-bit floats; empty when the language beside it is empty |
| `lang_chars` | Length of the cleaned text given to the detector, so short texts can be filtered at query time; a 32-bit integer, the width of its declared type `integer` in the databases; empty only for a text shorter than `min_chars` |

A language whose confidence is 0.0 is not stored. For a text without letters (only emoji, digits or punctuation) Lingua gives every language 0.0, in no stable order, so `lang`, `lang_prob`, `lang2` and `lang2_prob` are all empty while `lang_chars` keeps the text's length; when only the second language has 0.0 (a text Lingua gives entirely to one language), `lang2` and `lang2_prob` are empty. The decision is made on the confidence as it is stored, rounded to 4 decimals, so a stored confidence of 0.0 never comes with a language. A row without a language counts as skipped in the summary lingua prints per file.

When either `postgres_ingest` or `sr_ingest` of the source has `prefer_lingua: false`, lingua also writes `output/lingua_ingest/`: only the key columns, the configured `fields` and the language columns, which `postgres_ml` and `sr_ml` load as a separate `<data_type>_lingua` table.

`workers` is the total thread budget. With `file_workers` above 1, it is divided evenly among the files processed at once (at most one process per pending file).

## How the transformer classifiers work

1. **Model loading**: models are downloaded from Hugging Face and cached in `$HF_HOME/sdb_models/`; the whole model repository is fetched before the GPU threads load it. Each GPU worker thread loads its models once at startup and reuses them across files (persistent workers).
2. **Text cleaning**: the same pipeline as lingua.
3. **Tokenization**: parallel tokenization with Hugging Face tokenizers, on `tokenize_workers` threads.
4. **Filtering**:
   - **Language filter** (optional): when `use_lingua: true`, only texts whose `lang` column matches the classifier's `supported_languages` are processed. With `lang2_fallback: true`, `lang2` is checked too.
   - **Min tokens filter**: texts with fewer than `min_tokens` tokens are skipped (applied after cleaning and tokenization).
5. **Chunking**, for texts longer than `max_length`:
   - **`truncate`** (default): a single chunk, truncated to `max_length`.
   - **`chunk`**: a sliding window with a configurable `stride` (overlap), producing several chunks per text.
6. **Inference**: batched inference on the GPU(s), with a configurable `classifier_batch_size`.
7. **Chunk aggregation**: with the `chunk` strategy, each label independently selects its top-k chunks by logit value and averages them. This per-label top-k pooling lets different labels focus on different parts of a long text. With `top_k: 1` it is max-pooling.
8. **Activation**:
   - `sigmoid`: multi-label classification (each label independent, probabilities 0 to 1).
   - `softmax`: single-label classification (outputs sum to 1).
9. **Output**: a file in the input's format (Parquet or CSV) with the key columns, the configured extra `fields`, and the classifier output columns (see [What the outputs contain](#what-the-outputs-contain)).

Shipped classifiers, in `config/ml/gpu_classifiers.yaml`: `toxic_roberta` and `go_emotions` (English, in the default run list), `multilingual_sentiment` and `xlmr_toxicity` (several languages, defined but not in the default run list), and `openai_detector` (commented out).

## Multi-GPU architecture

The `ml` profile uses persistent worker threads for GPU inference:

| Part | How it works |
|------|--------------|
| GPU threads | One executor thread per GPU in `gpu_ids`, with its models loaded into thread-local storage; thread affinity makes each worker process only on its assigned GPU |
| File workers | `file_workers` controls how many files are processed in parallel, as separate processes; each file uses all GPUs |
| Model lifetime | Models are loaded once at startup and reused across files |
| GPU memory | Each file-worker process loads the model on every GPU, so each GPU holds `file_workers` copies; raising it helps only with small models |

## How classifiers resume

Both profiles check for an existing output file (`output/<classifier>/<data_type>/<file id><suffix>.<ext>`) before processing an input file. If the output file exists, the input is skipped. Deleting an output file, or a whole classifier output folder, makes the next run process those inputs again. `--filter` narrows the input set before this check. Outputs are written under a `.temp` name and renamed when complete, and a leftover `.temp` is deleted before the file is redone.

## When a file fails

A file fails when its processing raises an error, for example a missing column (below) or a lingua output whose row count differs from the input's. The run prints `[sdp] <classifier> ERROR <file id>: <message>`, writes no output for that file and goes on with the next one; the summary counts it under `Failed:`. A one-shot run then exits with code 1, as every other profile does. In watch mode the loop goes on and the next check tries the file again, since it still has no output.

Before reading any rows, each file is checked for the columns its output must carry; a missing one fails the file with an error that names the column, instead of an output without it:

| Output | Columns that must be in the input |
|---|---|
| `output/lingua/` | The platform's `mandatory_fields` |
| `output/lingua_ingest/` (when it is written) | The `mandatory_fields` and lingua's `fields` |
| A transformer classifier's output | The `mandatory_fields` and the classifier's `fields`, checked before its model is loaded |

## What the outputs contain

Each input file gives one output file named after it, `output/<classifier>/<data_type>/<file id><suffix>.parquet` (or `.csv` when the source uses CSV):

| Columns | Content |
|---------|---------|
| Key columns | The platform's `mandatory_fields` (Reddit: `dataset`, `id`), used to join to the base table |
| Extra fields | The configured `fields` (default: `retrieved_utc`, `author`, `subreddit`); none when `fields` is empty |
| Scores | One Float32 column per model label, named in snake_case (`very_negative`, `toxic`), each score rounded to 4 decimals |

| Reader | Uses |
|--------|------|
| `postgres_ml`, `sr_ml` | Each classifier's folder, loaded into a `<data_type><suffix>` table |
| `postgres_ingest`, `sr_ingest` | `output/lingua/` instead of `parsed/` when `prefer_lingua: true` |
| `parse` (unless `--no-skip-lingua-files`) | `output/lingua/` as proof that a file is done |

All of them find files by classifier name and suffix, so renaming a classifier or changing its `suffix` makes existing outputs invisible.

## The repair and convert scripts

Two scripts at the top of the repository fix classifier outputs written by older versions, or written before the source was parsed again. They run on the host from the repository root (they are in no image and need `polars`, `pyarrow` and `pyyaml`). Every mode that writes files writes to a new folder, never in place, skips files already written so it can be rerun to resume, and checks row counts after every write.

| Script | Use it when | What it does |
|--------|-------------|--------------|
| `scripts/repair_classifier_outputs.py <in> <out> --platform-config ... --lingua-dir ... --suffix ...` | Parquet outputs have string score columns, or lack `retrieved_utc` | Casts columns to the `platform.yaml` types and scores to Float32, re-adds `retrieved_utc` from the matching Lingua file by `id`, reorders columns, and skips files with `LABEL_*` columns (those need reclassifying) |
| `scripts/repair_classifier_outputs.py reparse-report <classifier_dir> --lingua-dir ... --suffix ...` | The source was parsed again and language detection ran again on the new parse; the classifier outputs are older | Prints, per classifier file, what differs from its new language detection file; changes nothing |
| `scripts/repair_classifier_outputs.py reparse-repair <classifier_dir> <output_dir> [files ...] --lingua-dir ... --suffix ...` | The same, after the report | Writes copies of the classifier files whose ids, authors and subreddits come from the new language detection files |
| `scripts/convert_csv_classifier_outputs.py <in> <out> --platform-config ...` | Outputs are CSV or CSV.zst from before Parquet | Converts to typed Parquet with the same column order and snake_case score names as fresh outputs (`--keep-score-names` keeps the originals) |

### After a new parse: `reparse-report` and `reparse-repair`

These two modes compare a classifier's outputs with a language detection run made from the new parse, and carry its ids, authors and subreddits into the classifier outputs. The first argument chooses the mode. Both find each classifier file's language detection file by name: `<data_type>/<base><suffix>.parquet` in the classifier folder pairs with `<data_type>/<base><lingua suffix>.parquet` in `--lingua-dir`. In both, the scores, `dataset`, `retrieved_utc`, the column order and every column's type of a classifier file stay as they are. They read only the columns they need, in hash buckets of the ids, so memory follows the bucket size, not the file size. Two integer columns of different widths (`retrieved_utc` as a 64-bit integer in a classifier file and a 32-bit one in a new file) are compared by value; any other type difference between the two files is not compared in the report and stops the file in the repair.

| Option | Mode | Meaning |
|---|---|---|
| `classifier_dir` | Both | Classifier output folder with `<data_type>/` subfolders (for example `.../output/reddit/go_emotions`) |
| `--lingua-dir` | Both, required | New language detection output folder, made from the new parse |
| `--suffix` | Both, required | Classifier file name suffix (for example `_emotions_en`), stripped to find the language detection file |
| `--lingua-suffix` | Both | Language detection file name suffix (default `_lingua`) |
| `--languages` | `reparse-report` | Comma-separated languages the classifier supports (for example `en,de`): count the rows whose new `lang` is outside them |
| `--old-lingua-dir` | `reparse-report` | Older language detection output folder: count the rows whose `lang` changed |
| `output_dir` | `reparse-repair` | Destination folder; the `<data_type>/` structure is mirrored. Must differ from `classifier_dir` |
| `files` | `reparse-repair` | Classifier file names to repair (default: every file of the folder) |

**`reparse-report`** changes nothing on disk. For each classifier file it prints one line: its row count, how many of its ids the new language detection file lacks (with up to 5 examples), how many rows differ from the new file in `author`, `subreddit` and `retrieved_utc` (an empty text against null is a difference, counted again in its own sub-count), how many rows now have a `lang` outside `--languages`, and, with `--old-lingua-dir`, how many rows of the two language detection files have a different `lang` and how many of them moved into or out of `--languages`. Then the file's columns with their Arrow types, and at the end a total line. It exits with 0 whatever it finds.

```bash
python scripts/repair_classifier_outputs.py reparse-report \
    /path/to/output/reddit/go_emotions \
    --lingua-dir /path/to/output/reddit/lingua \
    --suffix _emotions_en \
    --languages en \
    --old-lingua-dir /path/to/output/reddit/lingua_old
```

**`reparse-repair`** writes a repaired copy of each classifier file (all of the folder, or the files named after the output folder). A row agrees with a row of the new language detection file when both have the same `author` and `subreddit` (an empty text in the classifier file equals null) and the same `retrieved_utc` (null equals null). A row whose id is in the new file must agree with that file's row, and then takes its `author` and `subreddit`. A row whose id is not there (an id that was cut short) takes `id`, `author` and `subreddit` from the one row of the new file whose id starts with it and agrees with it. The file stops, with nothing written for it and up to 5 of the rows named, when a row whose id is in the new file does not agree with it, when a row has no such longer match or several, when two rows would take the same new id, or when a new id is already held by another row; the run then goes on with the next file and exits with 1 at the end. Existing outputs are skipped, and a file with no language detection file counts as failed.

```bash
python scripts/repair_classifier_outputs.py reparse-repair \
    /path/to/output/reddit/go_emotions \
    /path/to/output/reddit/go_emotions_reparsed \
    --lingua-dir /path/to/output/reddit/lingua \
    --suffix _emotions_en \
    RC_2026-09_emotions_en.parquet
```

## Custom Python classifiers

For classifiers that need custom logic (non-Hugging Face models, special preprocessing and so on), write a Python classifier class. The config-only approach for Hugging Face models is on [Custom classifiers](../user-guide/custom-classifiers.md).

**1. Create the classifier module.** Write `social_data_pipeline/classifiers/my_classifier.py`:

```python
from .base import register_classifier


@register_classifier('my_classifier')
class MyClassifier:
    def __init__(self, name, classifier_config, global_config):
        """
        Initialize the classifier.

        Args:
            name: Classifier name (e.g., 'my_classifier')
            classifier_config: Per-classifier config from gpu_classifiers.yaml
            global_config: Full config including global settings
        """
        self.name = name
        self.config = classifier_config
        # Load your model, initialize resources, etc.

    def process_csv(self, input_csv, output_csv, data_type, config):
        """
        Process a single CSV file.

        Args:
            input_csv: Path to input CSV file
            output_csv: Path to write output CSV
            data_type: Data type being processed (e.g., 'submissions')
            config: Full pipeline configuration
        """
        # Read input CSV
        # Run classification
        # Write output CSV with the key columns (id, dataset) and retrieved_utc
        #   + any extra fields + classifier output columns
        pass
```

**2. Import it.** The decorator runs only when the module is imported, and nothing imports a new module by itself: add `from . import my_classifier` to `social_data_pipeline/classifiers/__init__.py`.

**3. Register it in the configuration.** Add it to `config/ml/gpu_classifiers.yaml`. The run checks every classifier other than `lingua` for a `suffix` and a `model` key, so both must be present even when your class does not use `model`:

```yaml
my_classifier:
  suffix: "_my_output"
  model: "unused"
  # Add any custom config your classifier needs
  my_option: value
```

Then add it to the matching `pipeline.yaml`:

```yaml
gpu_classifiers:
  - my_classifier
```

Only the `ml` profile can run it: the `lingua` profile runs the built-in detector under the name `lingua`, and any other name there takes the GPU path without the GPU settings and stops with an error.

### How the registry works

The `@register_classifier('name')` decorator registers the class in a global registry. When the pipeline meets a classifier name on its sequential path (`file_workers: 1`, or a single pending file), it:

1. Checks the registry for a custom classifier.
2. If found, instantiates it with the config.
3. If not found and the config has a `model` key, falls back to the built-in `TransformerClassifier`.
4. If neither, reports that it could not create the classifier and counts its files as failed.

With `file_workers` above 1 and more than one pending file, the parallel path builds a `TransformerClassifier` directly and does not consult the registry, so a custom classifier needs `file_workers: 1`.

### Output requirements

The `process_csv` output must include:

| Columns | Why |
|---------|-----|
| The key columns, `id` and `dataset` (the platform's `mandatory_fields` for Reddit), and `retrieved_utc` | Needed for database ingestion with ON CONFLICT and its dedup order |
| Classifier output columns | Your classification results |
| Optional extra fields | Any additional columns from the input, controlled by the `fields` config |

## Design decisions

**One orchestrator, two profiles.** Lingua and the transformers share file detection, filtering, skip logic and output layout, but need different images: Lingua is a CPU library, the transformers need CUDA, and GPU libraries are imported only when a classifier runs, so the module also loads in CPU containers. The cost is that `orchestrators/ml.py` holds both paths, with `lingua` special-cased by name.

**Language first, then models.** Most models are trained on one language, so running Lingua once and letting each classifier filter on `lang` avoids spending GPU time on texts a model cannot score, and stores the language for querying anyway. The cost is an ordering dependency: with `use_lingua: true`, a file without a Lingua output is not classified until `lingua` has run.

**Separate output per classifier, joined by key.** Each classifier writes its own files with only key columns, chosen extras and scores, so a classifier can be added, rerun or dropped without touching the base tables or the other classifiers. The cost is that the name and `suffix` are part of the file names, and changing either orphans existing outputs.

**Models stay on the GPU between files.** Loading a large model costs seconds to minutes, so persistent per-GPU threads load it once per run, and the model repository is fetched before they start, which also avoids Hugging Face rate limits when several threads start together. The cost is GPU memory: every file worker keeps its own copy on every GPU.

**One naming rule for scores.** Labels from model metadata vary in style (`Very Negative`, `toxic`), and one function (`normalize_score_name`) turns them into snake_case for fresh outputs and converted historical ones alike, so tables from old and new runs have the same columns and need no quoting in SQL. The cost is that a column name can differ from the label the model card shows.
