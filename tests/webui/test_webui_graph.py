"""The execution graph's builder (`webui/graph.py`): which steps a source's settings make and what each reads from."""

from social_data_pipeline.webui import graph


def edges_of(built):
    return {(edge["source"], edge["target"], edge["dashed"]) for edge in built["edges"]}


def test_a_full_source_has_every_step_and_each_reads_from_the_right_one():
    """Bug class: a step drawn off the wrong input (MongoDB off lingua although it loads the extracted files, a load off parse although the source prefers lingua), a classifier-results load missing a classifier or its table's load, or a column the source has no step in."""
    built = graph.build({"profiles": ["parse", "lingua", "ml", "sr_ingest", "sr_ml", "mongo_ingest"], "answers": {"ml_classifiers": ["toxic_roberta", "go_emotions"], "sr_prefer_lingua": True}})
    assert [(node["id"], node["column"], node["kind"], node["profile"], node["classifier"]) for node in built["nodes"]] == [
        ("dumps", 0, "files", None, None), ("parse", 1, "cpu", "parse", None), ("lingua", 2, "cpu", "lingua", None),
        ("ml.toxic_roberta", 3, "gpu", "ml", "toxic_roberta"), ("ml.go_emotions", 3, "gpu", "ml", "go_emotions"),
        ("sr_ingest", 4, "db", "sr_ingest", None), ("sr_ml", 5, "db", "sr_ml", None), ("mongo_ingest", 4, "db", "mongo_ingest", None),
    ]
    assert edges_of(built) == {
        ("dumps", "parse", False), ("parse", "lingua", False), ("lingua", "ml.toxic_roberta", False), ("lingua", "ml.go_emotions", False),
        ("lingua", "sr_ingest", False), ("ml.toxic_roberta", "sr_ml", False), ("ml.go_emotions", "sr_ml", False), ("sr_ingest", "sr_ml", True), ("parse", "mongo_ingest", False),
    }
    drawn = graph.layout(built)
    assert [column["label"] for column in drawn["columns"]] == list(graph.COLUMNS)
    assert all(edge["d"].startswith("M") for edge in drawn["edges"])


def test_without_lingua_the_classifiers_and_loads_read_the_parsed_files():
    """Bug class: the classifiers or a load drawn off a lingua step the source does not have (or the graph failing on it), or an empty column drawn."""
    built = graph.build({"profiles": ["parse", "ml", "sr_ingest"], "answers": {"ml_classifiers": ["toxic_roberta"], "sr_prefer_lingua": True}})
    assert [node["id"] for node in built["nodes"]] == ["dumps", "parse", "ml.toxic_roberta", "sr_ingest"]
    assert edges_of(built) == {("dumps", "parse", False), ("parse", "ml.toxic_roberta", False), ("parse", "sr_ingest", False)}
    assert [column["label"] for column in graph.layout(built)["columns"]] == ["Input", "Prepare", "Classify", "Load"]


def test_a_results_load_reads_lingua_when_its_database_does_not():
    """Bug class: a classifier-results load drawn without its lingua input although it loads lingua's language columns as their own table when the database's load does not read lingua's output (`core.config.resolve_classifier_runs`), so the graph of a source with lingua and sr_ml but no ml shows a load fed by nothing."""
    built = graph.build({"profiles": ["parse", "lingua", "sr_ingest", "sr_ml"], "answers": {"sr_prefer_lingua": False}})
    assert edges_of(built) == {("dumps", "parse", False), ("parse", "lingua", False), ("parse", "sr_ingest", False), ("lingua", "sr_ml", False), ("sr_ingest", "sr_ml", True)}
    preferring = graph.build({"profiles": ["parse", "lingua", "sr_ingest", "sr_ml"], "answers": {"sr_prefer_lingua": True}})
    assert ("lingua", "sr_ml", False) not in edges_of(preferring)
