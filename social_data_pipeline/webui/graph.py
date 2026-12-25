"""A source's execution graph, made from its settings alone: `build(settings)` gives its steps (nodes) and what each reads from (edges), `layout(graph)` the boxes and lines to draw them. Pure functions, no I/O; the Sources page and, smaller (`COMPACT`), the Overview draw the result (`templates/_graph.html`) with each step's state from their own reads.

`settings` is shaped as the answer of `source.settings` (`setup.source_change.settings_read`): `profiles` (the source's profiles, one per file of its settings folder) and `answers`, of which `ml_classifiers` (the classifiers' names), `sr_prefer_lingua` and `pg_prefer_lingua` are read here. A missing `*_prefer_lingua` is what setup writes by default: true when the source has lingua.

The steps: the source's files (`dumps`, always), `parse`, `lingua`, one step per classifier of `ml` (`ml.<name>`; `ml` alone when no classifier is named), each database load (`sr_ingest`, `mongo_ingest`, `postgres_ingest`) and each load of the classifier results (`sr_ml`, `postgres_ml`). What feeds what: parse reads the files; lingua reads the parsed files; the classifiers read lingua's output when the source has lingua, else the parsed files; StarRocks and PostgreSQL load lingua's output when the source prefers it, else the parsed files; MongoDB loads the extracted files, so it hangs off parse; a classifier-results load reads every classifier's output (a solid edge from each) and, when the source has lingua and that database's load does not read lingua's output, lingua's output as a table of its own (`core.config.resolve_classifier_runs`), into the table its database's load made (a dashed edge from that load)."""

COLUMNS = ("Input", "Prepare", "Language", "Classify", "Load", "Results")
# Each database: its load, the source's setting that makes it read lingua's output, its load of the classifier results (None: MongoDB has none).
LOADS = (("sr_ingest", "sr_prefer_lingua", "sr_ml", "StarRocks"), ("mongo_ingest", None, None, "MongoDB"), ("postgres_ingest", "pg_prefer_lingua", "postgres_ml", "PostgreSQL"))
# What a step does, in a few words (the line under its name).
DESCRIPTIONS = {
    "dumps": "the source's files", "parse": "select and type fields", "lingua": "language of each record", "ml": "a classifier",
    "sr_ingest": "records into StarRocks", "mongo_ingest": "records into MongoDB", "postgres_ingest": "records into PostgreSQL",
    "sr_ml": "results into StarRocks", "postgres_ml": "results into PostgreSQL",
}

# The box of a step, the gap between two columns (where a line bends) and between two rows. The height and the row gap add up to an even number: a step may sit half a row off its neighbours (`_rows`).
NODE_WIDTH = 126
NODE_HEIGHT = 50
COLUMN_GAP = 20
ROW_GAP = 12
# The column headings' band above the nodes, and the margin around the drawing.
HEAD = 26
PAD = 4
# The Overview's smaller graphs: `layout(graph, **COMPACT)`, a node one line high (name, state and figure, the bar under them) and no headings' band.
COMPACT = {"node_width": 150, "node_height": 38, "column_gap": 26, "row_gap": 8, "head": 0}


def build(settings):
    """The steps and edges of a source: {"nodes": [...], "edges": [...]}. A node: `id`, `column` (an index of COLUMNS), `label`, `kind` (`files`, `cpu`, `gpu` or `db`), `profile` (None for the files), `classifier` (None but for a classifier's step), `description`. An edge: `source`, `target` (node ids), `dashed` (needs the table the source made, reads no files of it)."""
    profiles = list(settings.get("profiles") or [])
    answers = settings.get("answers") or {}
    nodes, edges = [], []

    def add(node_id, column, label, kind, profile=None, classifier=None, description=None):
        nodes.append({"id": node_id, "column": column, "label": label, "kind": kind, "profile": profile, "classifier": classifier, "description": description or DESCRIPTIONS[profile or node_id]})

    def edge(source, target, dashed=False):
        edges.append({"source": source, "target": target, "dashed": dashed})

    add("dumps", 0, "dumps", "files")
    prepared = "dumps"
    if "parse" in profiles:
        add("parse", 1, "parse", "cpu", "parse")
        edge("dumps", "parse")
        prepared = "parse"
    lingua = "lingua" in profiles
    if lingua:
        add("lingua", 2, "lingua", "cpu", "lingua")
        edge(prepared, "lingua")
    classifiers = []
    if "ml" in profiles:
        names = [name for name in answers.get("ml_classifiers") or [] if isinstance(name, str)]
        for name in names or [None]:
            node_id = "ml" if name is None else "ml." + name
            add(node_id, 3, name or "ml", "gpu", "ml", name)
            edge("lingua" if lingua else prepared, node_id)
            classifiers.append(node_id)
    for load, prefer, results, _ in LOADS:
        if load in profiles:
            add(load, 4, load, "db", load)
            reads_lingua = prefer is not None and lingua and answers.get(prefer, lingua) is True
            edge("lingua" if reads_lingua else prepared, load)
        if results and results in profiles:
            add(results, 5, results, "db", results)
            for node_id in classifiers:
                edge(node_id, results)
            if lingua and answers.get(prefer, lingua) is not True:
                edge("lingua", results)
            if load in profiles:
                edge(load, results, dashed=True)
    return {"nodes": nodes, "edges": edges}


def _rows(graph):
    """The row of each node, {node id: row}, a whole or a half number from 0 on, such that no line passes behind a box: a line runs level with its target from the column after its source on (`layout`), so no box of a column between the two may stand within half a row of that target. The classifiers, then the loads under them, one a row; the loads of the classifier results centred on the classifiers; the steps before them in the middle of it all; each of the last two half a row higher when a line would pass behind a box, which puts the line in the gap between two boxes."""
    columns = {node["id"]: node["column"] for node in graph["nodes"]}
    rows = {}

    def place(ids, tops):
        for shift in (0, 0.5):
            rows.update({node_id: top - shift for node_id, top in zip(ids, tops)})
            if not any(columns[edge["source"]] < columns[other] < columns[edge["target"]] and abs(row - rows[edge["target"]]) < 0.5 for edge in graph["edges"] if edge["target"] in rows for other, row in rows.items()):
                return

    classifiers, loads, results = ([node_id for node_id, column in columns.items() if column == wanted] for wanted in (3, 4, 5))
    place(classifiers + loads, range(len(classifiers + loads)))
    place(results, [(len(classifiers) - len(results)) / 2 + index for index in range(len(results))])
    middle = (min(rows.values()) + max(rows.values())) // 1 / 2 if rows else 0
    trunk = [node_id for node_id, column in columns.items() if column < 3]
    place(trunk, [middle] * len(trunk))
    first = min(rows.values(), default=0)
    return {node_id: row - first for node_id, row in rows.items()}


def layout(graph, node_width=NODE_WIDTH, node_height=NODE_HEIGHT, column_gap=COLUMN_GAP, row_gap=ROW_GAP, head=HEAD):
    """Where to draw `graph` (from `build`): {"width", "height", "columns", "nodes", "edges"}, with nodes of the given size, the gaps between columns and between rows, and the band of the column headings above the nodes (`COMPACT` for the Overview's). Only the columns that hold a node are drawn, side by side from the left; `columns` are their headings (`label`, `x`, `width`). Each node is the node with `x`, `y`, `width`, `height`, its row from `_rows`. Each edge is the edge with `d`: from the middle of its source's right side a curve to the height of its target, within the gap right after the source, then a level line to the middle of the target's left side."""
    place = {column: index for index, column in enumerate(sorted({node["column"] for node in graph["nodes"]}))}
    rows = _rows(graph)
    boxes = {node["id"]: {"x": PAD + place[node["column"]] * (node_width + column_gap), "y": head + PAD + int(rows[node["id"]] * (node_height + row_gap)), "width": node_width, "height": node_height} for node in graph["nodes"]}
    edges = []
    for item in graph["edges"]:
        start, end = boxes[item["source"]], boxes[item["target"]]
        x1, y1 = start["x"] + node_width, start["y"] + node_height // 2
        x2, y2 = end["x"], end["y"] + node_height // 2
        middle = x1 + column_gap // 2
        edges.append({**item, "d": f"M{x1},{y1} C{middle},{y1} {middle},{y2} {x1 + column_gap},{y2} L{x2},{y2}"})
    columns = [{"label": COLUMNS[column], "x": PAD + index * (node_width + column_gap), "width": node_width} for column, index in place.items()]
    return {
        "width": PAD * 2 + len(place) * node_width + max(len(place) - 1, 0) * column_gap,
        "height": max((box["y"] + node_height for box in boxes.values()), default=head) + PAD,
        "columns": columns, "nodes": [{**node, **boxes[node["id"]]} for node in graph["nodes"]], "edges": edges,
    }
