# databricks-designer-operator-usage

A Databricks notebook (source format) that shows which Lakeflow Designer operators are in use, across the workspace and per user.

It finds Designer files (`.designer.ipynb`) that appear in the audit log, opens each one, and lists the operators in it. Custom operators are matched to their names from local definitions, the shared operator registry, and Unity Catalog functions.

## Usage

1. Import `designer_operator_usage.py` into a workspace (Workspace > Import).
2. Run it as a workspace admin with `SELECT` on `system.access.audit`.
3. Optional: set `LOOKBACK_DAYS` (default 90) and set `TARGET_TABLE`, for example `main.designer_admin.operator_usage`, to save each run. Then schedule the notebook as a job to build history.

Notes:

- It only sees files with audit activity in the last `LOOKBACK_DAYS` days, in the workspace where it runs.
- With `TARGET_TABLE` left blank, it only reads and displays results.

Provided as is, with no warranty. This is not an official Databricks tool.
