"""The files a run of each step of a source would take if it were started now, for `sdp source pending`.

`pending_steps` answers for every step the source has a profile for. A step's files are found by the detection functions and config loaders of its own run (`orchestrators/<profile>.py`, `run_pipeline`), given the source's folders on the host in place of the container's `/data/...`, with the settings of a plain `sdp run`: no file filter, and parse skips the files that already have a lingua output. The orchestrators that import a database driver (`sr_ingest`, `sr_ml`, `postgres_ingest`, `postgres_ml`) cannot be imported on the host, so their selection is written out here with the same detection functions; a change of a run's selection is made here too.

Reads only: no folder or state file is made (`core.state.PipelineState` creates its folder, so the state files are read here). A database is never asked, so a load whose state file is missing counts every file as pending, where a run first recovers its state from the database. Prints nothing.
"""

import json
import os
from pathlib import Path

from social_data_pipeline.core.config import ConfigurationError, get_required, load_profile_config, load_yaml_file, normalize_classifier_entries, resolve_classifier_runs, validate_classifier_config, validate_processing_config
from social_data_pipeline.orchestrators import ml, mongo_ingest, parse

# Why a step could not be read. None of them holds an input value.
CONFIG_NOT_READABLE = "the step's config cannot be read or used"
FILES_NOT_READABLE = "a file or folder of the step cannot be read"
STATE_NOT_READABLE = "the step's state file cannot be read"
PATH_NOT_VALID = "a path in the source config is empty or not text"


class _NotReadable(Exception):
    """A step cannot be read; the argument is one of the reasons above."""


class _Source:
    """What the steps read of one source: its name, its platform.yaml (`platform`), the config folder, its stage folders on the host (`folders`: a path or None per stage) and the folder of the state files of each database (`state_dirs`)."""

    def __init__(self, name, platform, config_dir, folders, state_dirs):
        self.name, self.platform, self.config_dir, self.folders, self.state_dirs = name, platform, str(config_dir), folders, state_dirs
        self.patterns = platform.get("file_patterns", {})
        self.file_format = platform.get("file_format", "csv")
        self.ext = "parquet" if self.file_format == "parquet" else "csv"
        self.input_format = platform.get("input_format", "ndjson")

    def folder(self, stage):
        if self.folders[stage] is None:
            raise _NotReadable(PATH_NOT_VALID)
        return Path(self.folders[stage])

    def profile(self, profile):
        return load_profile_config(profile, self.config_dir, source=self.name, quiet=True)

    def data_types(self, config):
        """The data types of a profile's config, else those of platform.yaml, as every run but lingua's and ml's takes them."""
        data_types = config.get("processing", {}).get("data_types") or self.platform.get("data_types")
        if not data_types:
            raise ConfigurationError("no data_types configured")
        return data_types

    def loaded(self, database, profile, data_types):
        """The file ids the state files of a load list as loaded, {data type: set of ids}. A missing or empty file lists none, as for a run."""
        loaded = {}
        for data_type in data_types:
            try:
                text = (Path(self.state_dirs[database]) / f"{self.name}_{profile}_{data_type}.json").read_text()
                loaded[data_type] = set(json.loads(text)["processed"]) if text.strip() else set()
            except FileNotFoundError:
                loaded[data_type] = set()
            except Exception:
                raise _NotReadable(STATE_NOT_READABLE) from None
        return loaded


def _listable(folder, data_types):
    """Raise OSError when a data type's folder exists but cannot be listed: the detection functions that use `glob` take such a folder for an empty one."""
    for data_type in data_types:
        if (folder / data_type).is_dir():
            os.scandir(folder / data_type).close()


def _ids(files):
    """The (data type, file id) pairs of the (path, file id, data type) entries a detection function returns."""
    return {(data_type, file_id) for _, file_id, data_type in files}


def _parsed_files(source, data_types, patterns=None):
    _listable(source.folder("parsed"), data_types)
    return ml.detect_parsed_files(str(source.folder("parsed")), data_types, patterns, file_format=source.file_format)


def _lingua_files(source, data_types, suffix):
    folder = source.folder("output") / "lingua"
    _listable(folder, data_types)
    return ml.detect_lingua_files(data_types, {"suffix": suffix, "output_dir": str(folder)}, file_format=source.file_format)[0]


def _load_counts(files, loaded):
    """The counts of a load, from the files it has as input and the ids its state files list."""
    return len({(data_type, file_id) for data_type, file_id in files if file_id not in loaded[data_type]}), sum(len(ids) for ids in loaded.values())


# ── the steps ──
# Each returns (pending, done), or raises when the step cannot be read.

def _parse(source):
    config = source.profile("parse")
    validate_processing_config(config, "parse")
    data_types = source.data_types(config)
    extracted, parsed = source.folder("extracted"), source.folder("parsed")

    dumps = {(data_type, parse.get_file_identifier(path)) for path, data_type in parse.detect_dump_files(str(source.folder("dumps")), data_types, source.patterns)}
    inputs = _ids(parse.detect_json_files(str(extracted), data_types, source.patterns))
    if source.input_format == "parquet":
        inputs |= _ids(parse.detect_parquet_input_files(str(extracted), data_types, source.patterns))
    _listable(parsed, data_types)
    parsed_ids = {file_id for _, file_id, _ in parse.detect_parsed_files(str(parsed), data_types, source.patterns, file_format=source.file_format)}
    lingua_done = set()
    if (source.folder("output") / "lingua").is_dir():
        lingua_done = parse._detect_lingua_done(str(source.folder("output")), get_required(source.profile("lingua"), "lingua", "suffix"))

    pending_dumps = {(data_type, file_id) for data_type, file_id in dumps if file_id not in parsed_ids and not (extracted / data_type / file_id).exists()} - lingua_done
    pending = pending_dumps | ({(data_type, file_id) for data_type, file_id in inputs if file_id not in parsed_ids} - lingua_done)
    if pending:
        # A run that has something to do looks at the extracted files again, each against its own parsed file (its phase 3).
        pending = pending_dumps | ({(data_type, file_id) for data_type, file_id in inputs if not (parsed / data_type / f"{file_id}.{source.ext}").exists()} - lingua_done)
    return len(pending), len((dumps | inputs) - pending)


def _classifiers(source, profile, only=None):
    """The counts of the classifiers of the profile `lingua` or `ml`: of the one named `only`, else of all of them, a file that any of them would take counted once."""
    config = source.profile(profile)
    validate_processing_config(config, profile)
    data_types = config["processing"]["data_types"]
    entries = normalize_classifier_entries(get_required(config, "cpu_classifiers" if profile == "lingua" else "gpu_classifiers"), data_types, profile)
    output = source.folder("output")
    use_lingua = profile == "ml" and get_required(config, "use_lingua")
    lingua_suffix = config.get("lingua", {}).get("suffix", "_lingua")
    files = _ids(_lingua_files(source, data_types, lingua_suffix) if use_lingua else _parsed_files(source, data_types))

    inputs, pending = set(), set()
    for entry in entries:
        name, scope = entry["name"], entry["data_types"]
        # A run skips a classifier that is listed but not configured.
        if name not in config or (only is not None and name != only):
            continue
        settings = config[name]
        validate_classifier_config(settings, name, profile)
        taken = files
        if profile == "ml" and settings.get("use_lingua", use_lingua) and settings.get("supported_languages"):
            taken = {(data_type, file_id) for data_type, file_id in files if (output / "lingua" / data_type / f"{file_id}{lingua_suffix}.{source.ext}").exists()}
        if scope is not None:
            taken = {(data_type, file_id) for data_type, file_id in taken if data_type in scope}
        _listable(output / name, data_types)
        inputs |= taken
        pending |= {(data_type, file_id) for data_type, file_id in taken if not (output / name / data_type / f"{file_id}{settings['suffix']}.{source.ext}").exists()}
    return len(pending), len(inputs - pending)


def _sr_ingest(source):
    config = source.profile("sr_ingest")
    validate_processing_config(config, "sr_ingest")
    data_types = source.data_types(config)
    if get_required(config, "processing", "prefer_lingua"):
        files = _lingua_files(source, data_types, get_required(source.profile("lingua"), "lingua", "suffix"))
    else:
        files = _parsed_files(source, data_types, source.patterns)
    return _load_counts(_ids(files), source.loaded("starrocks", "sr_ingest", data_types))


def _mongo_ingest(source):
    config = source.profile("mongo_ingest")
    validate_processing_config(config, "mongo_ingest")
    data_types = source.data_types(config)
    extracted = str(source.folder("extracted"))
    files = _ids(mongo_ingest.detect_json_files(extracted, data_types, source.patterns))
    extracted_ids = {file_id for _, file_id in files}
    if source.input_format == "parquet":
        files |= _ids(mongo_ingest.detect_parquet_files(extracted, data_types, source.patterns))
    dumps = {(data_type, mongo_ingest.get_file_identifier(path)) for path, data_type in mongo_ingest.detect_dump_files(str(source.folder("dumps")), data_types, source.patterns)}
    files |= {(data_type, file_id) for data_type, file_id in dumps if file_id not in extracted_ids}
    return _load_counts(files, source.loaded("mongo", "mongo_ingest", data_types))


def _postgres_ingest(source):
    config = source.profile("postgres_ingest")
    validate_processing_config(config, "postgres_ingest")
    data_types = source.data_types(config)
    lingua_config = ml.get_lingua_config(source.config_dir, source=source.name) if config["processing"].get("prefer_lingua", False) else None
    if lingua_config:
        files = _ids(_lingua_files(source, data_types, lingua_config["suffix"]))
    else:
        # This run extracts and parses what is not parsed yet. Its state holds the ids of the parsed files, which `parse.get_file_identifier` gives for a dump.
        files = _ids(_parsed_files(source, data_types, source.patterns))
        files |= _ids(parse.detect_json_files(str(source.folder("extracted")), data_types, source.patterns))
        files |= {(data_type, parse.get_file_identifier(path)) for path, data_type in parse.detect_dump_files(str(source.folder("dumps")), data_types, source.patterns)}
    return _load_counts(files, source.loaded("postgres", "postgres_ingest", data_types))


def _results_load(source, database, profile, prefer_lingua):
    """The counts of `sr_ml` or `postgres_ml`. `resolve_classifier_runs` prints a line for a classifier turned off for the load, so those are left out here."""
    config = source.profile(profile)
    data_types = source.data_types(config)
    overrides = config.get("classifiers", {}) or {}
    off = {name for name, override in overrides.items() if not (override or {}).get("enabled", True)}
    runs = resolve_classifier_runs(config_dir=source.config_dir, source=source.name, ingestion_overrides={name: override for name, override in overrides.items() if name not in off}, prefer_lingua=prefer_lingua)
    files = set()
    for run in runs:
        if run["name"] in off:
            continue
        run_data_types = data_types if run["data_types"] is None else [data_type for data_type in data_types if data_type in run["data_types"]]
        _listable(source.folder("output") / run["source_dir"], run_data_types)
        files |= {(data_type, file_id) for _, data_type, file_id in ml.detect_classifier_csvs(str(source.folder("output")), run["name"], run["source_dir"], run["suffix"], run_data_types, file_format=source.file_format)}
    return _load_counts(files, source.loaded(database, profile, data_types))


def _sr_ml(source):
    return _results_load(source, "starrocks", "sr_ml", get_required(source.profile("sr_ingest"), "processing", "prefer_lingua"))


def _postgres_ml(source):
    try:
        prefer_lingua = source.profile("postgres_ingest").get("processing", {}).get("prefer_lingua", True)
    except Exception:
        # As the run does.
        prefer_lingua = True
    return _results_load(source, "postgres", "postgres_ml", prefer_lingua)


def _named_classifiers(name, config_dir):
    """The classifiers the source's own ml.yaml names, in its order: one step each. Empty when it names none or cannot be read: then `ml` is one step."""
    try:
        entries = load_yaml_file(Path(config_dir) / "sources" / name / "ml.yaml")["pipeline"]["gpu_classifiers"]
        names = [entry if isinstance(entry, str) else entry["name"] for entry in entries]
    except Exception:
        return []
    return [name for name in names if isinstance(name, str)]


def pending_steps(name, platform, profiles, config_dir, folders, state_dirs):
    """One entry per step the source has a profile for, in the order of its execution graph (`webui/graph.py`, whose node ids `step` equals): `step`, `profile`, `classifier` (None but for a classifier's step), `pending` (the files a run would take), `done` (for parse, lingua and the classifiers the input files a run would skip, for a load the files its state files list as loaded) and `not_readable` (None, or a constant reason; `pending` and `done` are then None). `platform` is the source's platform.yaml, a mapping; `folders` its dumps, extracted, parsed and output folder on the host, None for one that is not a usable path; `state_dirs` the state folder of `postgres`, `mongo` and `starrocks`. A step that cannot be read never keeps another from being read."""
    steps = [("parse", "parse", None, _parse), ("lingua", "lingua", None, lambda source: _classifiers(source, "lingua"))]
    for classifier in _named_classifiers(name, config_dir) or [None]:
        steps.append(("ml" if classifier is None else f"ml.{classifier}", "ml", classifier, lambda source, only=classifier: _classifiers(source, "ml", only)))
    steps += [("sr_ingest", "sr_ingest", None, _sr_ingest), ("mongo_ingest", "mongo_ingest", None, _mongo_ingest), ("postgres_ingest", "postgres_ingest", None, _postgres_ingest), ("sr_ml", "sr_ml", None, _sr_ml), ("postgres_ml", "postgres_ml", None, _postgres_ml)]

    entries = []
    for step, profile, classifier, count in steps:
        if profile not in profiles:
            continue
        pending = done = not_readable = None
        try:
            pending, done = count(_Source(name, platform, config_dir, folders, state_dirs))
        except _NotReadable as e:
            not_readable = str(e)
        except OSError:
            not_readable = FILES_NOT_READABLE
        except Exception:
            # A config of any shape gets here: a missing key, a value of another type, a file pattern that is no regular expression.
            not_readable = CONFIG_NOT_READABLE
        entries.append({"step": step, "profile": profile, "classifier": classifier, "pending": pending, "done": done, "not_readable": not_readable})
    return entries
