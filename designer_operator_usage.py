# Databricks notebook source
# Lakeflow Designer operator usage
# Finds Designer files that appear in the audit log, opens each one, and lists the operators it uses,
# across the workspace and per user. Run it as a workspace admin with SELECT on system.access.audit.
# It only sees files with audit activity in the last LOOKBACK_DAYS days, in the workspace where it runs.
# To keep history, set TARGET_TABLE and schedule this notebook as a job.
import base64, fnmatch, json, posixpath, re
from collections import Counter
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError, NotFound, PermissionDenied
from databricks.sdk.service.workspace import ExportFormat

LOOKBACK_DAYS = 90
TARGET_TABLE = ""   # set to a table such as "main.designer_admin.operator_usage" to save each run; leave blank to only display
MIN_OPERATORS_PER_FILE = 2   # set to 1 to keep single-node starter canvases

BUILT_IN = {
    "aggregate": "Aggregate", "ai_function": "AI Function", "combine": "Combine",
    "enter_data": "Enter Data", "filter": "Filter", "geospatial": "Geospatial",
    "guardrails": "Guardrails", "html": "HTML", "join": "Join", "limit": "Limit",
    "multi_row_formula": "Multi-Row Formula", "notifications": "Notifications",
    "output": "Output", "pivot": "Pivot", "prepare": "Prepare", "python": "Python",
    "sort": "Sort", "source": "Source", "sql": "SQL", "transform": "Transform",
    "unique": "Unique", "visualization": "Visualization",
}
CANVAS_TOOLS = {"group", "markdown"}
REGISTRY_FILES = (".custom_operators.yaml", ".user_defined_operators.yaml")

w = WorkspaceClient()
WORKSPACE_ID = w.get_workspace_id()
NODE_HEADER = re.compile(r'\A\s*"""\s*\n(.*?)\n"""', re.S)
INLINE_DEF = re.compile(r'\A\s*(?:%md\s*\n)?---\s*\n(.*?)\n---', re.S)

def field(text, key, indent=""):
    m = re.search(rf'(?m)^{indent}{re.escape(key)}:\s*["\']?([^"\'\n]+?)["\']?\s*$', text)
    return m.group(1) if m else None

def norm(op_id):
    return re.sub(r'[^0-9a-z]+', '_', (op_id or '').lower()).strip('_')

def ws_path(p):
    return re.sub(r'^/Workspace', '', p)

def read_text(path):
    try:
        return w.workspace.download(ws_path(path)).read().decode("utf-8", "replace")
    except DatabricksError:
        return None

def name_from_node_id(node_id):
    base = re.sub(r'_\d+$', '', node_id or '')
    if not base or re.fullmatch(r'[0-9a-f_]{20,}', base):
        return None
    return base.replace('_', ' ').title()

# ---- 1. Designer files from the audit log ----
paths = [r.path for r in spark.sql(f"""
  SELECT DISTINCT regexp_replace(request_params.path, '^/Workspace', '') AS path
  FROM system.access.audit
  WHERE request_params.path LIKE '%.designer.ipynb'
    AND request_params.path NOT LIKE '%/.Trash/%'
    AND event_date >= current_date() - INTERVAL {LOOKBACK_DAYS} DAYS
    AND workspace_id = '{WORKSPACE_ID}'   -- only files in this workspace
""").collect()]

# ---- 2. Parse each file: operator nodes + local (inline) operator definitions ----
files, skip_reasons = [], Counter()
for path in paths:
    try:
        content = w.workspace.export(path, format=ExportFormat.JUPYTER).content
    except (NotFound, PermissionDenied) as e:
        skip_reasons[type(e).__name__] += 1
        continue
    owner_match = re.match(r'^/Users/([^/]+)/', path)
    nodes, inline_names = [], {}
    for cell in json.loads(base64.b64decode(content))["cells"]:
        src = "".join(cell["source"]) if isinstance(cell["source"], list) else cell["source"]
        m = INLINE_DEF.match(src)
        if m and field(m.group(1), "template") == "inline_udo":
            inline_names[norm(field(m.group(1), "id"))] = field(m.group(1), "name")
            continue
        m = NODE_HEADER.match(src)
        if not m or field(m.group(1), "disabled") == "true":
            continue
        template = field(m.group(1), "template")
        if template and template not in CANVAS_TOOLS:
            nodes.append((field(m.group(1), "id"), template))
    files.append((path, owner_match.group(1) if owner_match else None, nodes, inline_names))

# ---- 3. Shared operator registry: workspace root + each owner's home folder ----
shared_names = {}
registry_dirs = ["/"] + sorted({f"/Users/{o}" for _, o, _, _ in files if o})
for d in registry_dirs:
    registry = None
    for fname in REGISTRY_FILES:   # Designer reads only .custom_operators.yaml when both exist
        registry = read_text(posixpath.join(d, fname))
        if registry:
            break
    if not registry:
        continue
    for entry in re.findall(r'(?m)^\s*-\s*["\']?(/[^"\'\n#]+?)["\']?\s*$', registry):
        targets = [entry]
        if any(ch in entry for ch in "*?["):
            try:
                targets = [o.path for o in w.workspace.list(ws_path(posixpath.dirname(entry)))
                           if fnmatch.fnmatch(o.path, ws_path(entry))]
            except DatabricksError:
                targets = []
        for t in targets:
            text = read_text(t)
            if text and field(text, "id") and field(text, "name"):
                shared_names.setdefault(norm(field(text, "id")), field(text, "name"))
    for cat, sch, fn in re.findall(
            r'catalog:\s*(\S+)\s*\n\s*schema:\s*(\S+)\s*\n\s*functionName:\s*(\S+)', registry):
        try:
            body = w.functions.get(f"{cat}.{sch}.{fn}").routine_definition or ""
        except DatabricksError:
            continue
        # YAML embedded in a function body may be indented
        uc_id, uc_name = field(body, "id", r"[ \t]*"), field(body, "name", r"[ \t]*")
        if uc_id and uc_name:
            shared_names.setdefault(norm(uc_id), uc_name)

# ---- 4. Resolve display names ----
rows, starter_files, name_sources = [], 0, Counter()
for path, owner, nodes, inline_names in files:
    if len(nodes) < MIN_OPERATORS_PER_FILE:
        starter_files += 1
        continue
    for node_id, template in nodes:
        key = norm(template)
        if template in BUILT_IN:
            kind, name, source = "Built-in", BUILT_IN[template], "built-in"
        elif key in inline_names:
            kind, name, source = "Local custom", inline_names[key], "local definition"
        elif key in shared_names:
            kind, name, source = "Shared custom", shared_names[key], "shared registry"
        else:
            kind = "Local custom" if template.startswith("inline_udo_") else "Shared custom"
            inferred = name_from_node_id(node_id)
            name, source = (f"{inferred} (inferred)", "node name") if inferred else (template, "unresolved")
        name_sources[source] += 1
        rows.append((path, owner or "(shared folder)", kind, name, template, source))

print(f"{len(paths)} files found | skipped: {dict(skip_reasons)} | {starter_files} starter files excluded | "
      f"{len(rows)} operator nodes | shared operators in registry: {len(shared_names)} | "
      f"name sources: {dict(name_sources)}")

spark.createDataFrame(
    rows, "path string, owner string, operator_kind string, operator string, operator_id string, name_source string"
).createOrReplaceTempView("designer_operators")

# Workspace-wide
display(spark.sql("""
  SELECT operator, operator_kind,
         array_join(sort_array(collect_set(operator_id)), ', ') AS operator_ids,
         count(*)              AS operator_nodes,
         count(DISTINCT path)  AS designer_files,
         round(100 * count(DISTINCT path) / (SELECT count(DISTINCT path) FROM designer_operators), 1)
                               AS pct_of_files,
         count(DISTINCT owner) AS users
  FROM designer_operators GROUP BY operator, operator_kind ORDER BY designer_files DESC
"""))

# Per user
display(spark.sql("""
  SELECT owner, operator, operator_kind, operator_id,
         count(*) AS operator_nodes, count(DISTINCT path) AS designer_files
  FROM designer_operators GROUP BY ALL ORDER BY owner, operator_nodes DESC
"""))

# ---- 5. Optional: save a snapshot so a scheduled job builds history ----
if TARGET_TABLE:
    from pyspark.sql import functions as F
    (spark.table("designer_operators")
          .withColumn("workspace_id", F.lit(str(WORKSPACE_ID)))
          .withColumn("snapshot_ts", F.current_timestamp())
          .write.mode("append").saveAsTable(TARGET_TABLE))
    print(f"Saved {len(rows)} operator rows to {TARGET_TABLE}")
