# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Run a SQL file from the repo
# MAGIC
# MAGIC Runs every statement of a repo SQL file (DDL or validation checks) in order and shows each result,
# MAGIC so a whole `sql/validation/*.sql` file can be checked in one go. Stops at the first failing statement.
# MAGIC
# MAGIC `sql_file` is relative to the repo root, e.g. `sql/validation/phase4_3_stage_load_checks.sql`.

# COMMAND ----------

dbutils.widgets.text("sql_file", "sql/validation/phase4_3_stage_load_checks.sql")

import os
import sys


def find_repo_root(start: str | None = None) -> str:
    path = os.path.abspath(start or os.getcwd())
    while path != os.path.dirname(path):
        if os.path.isdir(os.path.join(path, "src", "retail_insights")):
            return path
        path = os.path.dirname(path)
    raise FileNotFoundError("Repo root not found. Run this notebook from the Git folder.")


REPO_ROOT = find_repo_root()
if os.path.join(REPO_ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(REPO_ROOT, "src"))
for _m in [m for m in sys.modules if m == "retail_insights" or m.startswith("retail_insights.")]:
    del sys.modules[_m]

from retail_insights.framework import split_sql_statements  # noqa: E402

path = os.path.join(REPO_ROOT, dbutils.widgets.get("sql_file"))
with open(path, encoding="utf-8") as fh:
    statements = split_sql_statements(fh.read())
print(f"{path}: {len(statements)} statements")

# COMMAND ----------

for i, stmt in enumerate(statements, 1):
    first = next((ln for ln in stmt.splitlines() if ln.strip() and not ln.strip().startswith("--")), "")
    print(f"[{i}/{len(statements)}] {first[:110]}")
    df = spark.sql(stmt)
    if df.columns:
        display(df)
print(f"All {len(statements)} statements succeeded")
