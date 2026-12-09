"""A source's execution graph, made from its settings alone: `build(settings)` gives its steps (nodes) and what each reads from (edges), `layout(graph)` the boxes and curves to draw them. Pure functions, no I/O; the Sources page and, smaller (`COMPACT`), the Overview draw the result (`templates/_graph.html`) with each step's state from their own reads.

`settings` is shaped as the answer of `source.settings` (`setup.source_change.settings_read`): `profiles` (the source's profiles, one per file of its settings folder) and `answers`, of which `ml_classifiers` (the classifiers' names), `sr_prefer_lingua` and `pg_prefer_lingua` are read here. A missing `*_prefer_lingua` is what setup writes by default: true when the source has lingua.

The steps: the source's files (`dumps`, always), `parse`, `lingua`, one step per classifier of `ml` (`ml.<name>`; `ml` alone when no classifier is named), each database load (`sr_ingest`, `mongo_ingest`, `postgres_ingest`) and each load of the classifier results (`sr_ml`, `postgres_ml`). What feeds what: parse reads the files; lingua reads the parsed files; the classifiers read lingua's output when the source has lingua, else the parsed files; StarRocks and PostgreSQL load lingua's output when the source prefers it, else the parsed files; MongoDB loads the extracted files, so it hangs off parse; a classifier-results load reads every classifier's output (a solid edge from each) and, when the source has lingua and that database's load does not read lingua's output, lingua's output as a table of its own (`core.config.resolve_classifier_runs`), into the table its database's load made (a dashed edge from that load)."""

COLUMNS = ("Input", "Prepare", "Language", "Classify", "Load", "Classifier results")
# Each database: its load, the source's setting that makes it read lingua's output, its load of the classifier results (None: MongoDB has none).
LOADS = (("sr_ingest", "sr_prefer_lingua", "sr_ml", "StarRocks"), ("mongo_ingest", None, None, "MongoDB"), ("postgres_ingest", "pg_prefer_lingua", "postgres_ml", "PostgreSQL"))
# What a step does, in a few words (the line under its name).
DESCRIPTIONS = {
    "dumps": "the source's files", "parse": "select and type fields", "lingua": "language of each record", "ml": "a classifier",
    "sr_ingest": "records into StarRocks", "mongo_ingest": "records into MongoDB", "postgres_ingest": "records into PostgreSQL",
    "sr_ml": "results into StarRocks", "postgres_ml": "results into PostgreSQL",
}

NODE_WIDTH = 164
NODE_HEIGHT = 84
COLUMN_GAP = 28
ROW_GAP = 12
# The column headings' band above the nodes, and the margin around the drawing.
HEAD = 34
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


def layout(graph, node_width=NODE_WIDTH, node_height=NODE_HEIGHT, column_gap=COLUMN_GAP, row_gap=ROW_GAP, head=HEAD):
    """Where to draw `graph` (from `build`): {"width", "height", "columns", "nodes", "edges"}, with nodes of the given size, the gaps between columns and between rows, and the band of the column headings above the nodes (`COMPACT` for the Overview's). Only the columns that hold a node are drawn, side by side from the left; `columns` are their headings (`label`, `x`, `width`). The nodes of a column are stacked and centred on the drawing's height; each node is the node with `x`, `y`, `width`, `height`. Each edge is the edge with `d`: a cubic curve from the middle of its source's right side to the middle of its target's left side."""
    used = sorted({node["column"] for node in graph["nodes"]})
    place = {column: index for index, column in enumerate(used)}
    stacks = {column: [node for node in graph["nodes"] if node["column"] == column] for column in used}
    rows = max((len(stack) for stack in stacks.values()), default=0)
    body = rows * node_height + max(rows - 1, 0) * row_gap
    boxes, nodes = {}, []
    for column, stack in stacks.items():
        x = PAD + place[column] * (node_width + column_gap)
        top = head + PAD + (body - (len(stack) * node_height + (len(stack) - 1) * row_gap)) // 2
        for row, node in enumerate(stack):
            box = {"x": x, "y": top + row * (node_height + row_gap), "width": node_width, "height": node_height}
            boxes[node["id"]] = box
            nodes.append({**node, **box})
    edges = []
    for item in graph["edges"]:
        start, end = boxes[item["source"]], boxes[item["target"]]
        x1, y1 = start["x"] + start["width"], start["y"] + start["height"] // 2
        x2, y2 = end["x"], end["y"] + end["height"] // 2
        bend = (x2 - x1) // 2
        edges.append({**item, "d": f"M{x1},{y1} C{x1 + bend},{y1} {x2 - bend},{y2} {x2},{y2}"})
    columns = [{"label": COLUMNS[column], "x": PAD + place[column] * (node_width + column_gap), "width": node_width} for column in used]
    width = PAD * 2 + len(used) * node_width + max(len(used) - 1, 0) * column_gap
    return {"width": width, "height": head + PAD * 2 + body, "columns": columns, "nodes": nodes, "edges": edges}
