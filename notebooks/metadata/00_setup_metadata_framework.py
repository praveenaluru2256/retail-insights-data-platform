# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 – Set up the metadata framework
# MAGIC
# MAGIC Creates the five metadata tables in `retail_insights.metadata` and registers the 10 source objects.
# MAGIC
# MAGIC | Step | Script |
# MAGIC |---|---|
# MAGIC | Create tables | `sql/metadata/01_create_metadata_tables.sql` |
# MAGIC | Seed `object_config` + initialise `object_state` | `sql/metadata/02_seed_object_config.sql` |
# MAGIC
# MAGIC **Run from:** the Databricks Git folder (so the SQL files and `src/` are available).
# MAGIC **Compute:** Serverless. **Safe to re-run:** yes.

# COMMAND ----------

import os
import sys


def find_repo_root(start: str | None = None) -> str:
    """Walk up from the notebook folder until the repo root (contains src/retail_insights)."""
    path = os.path.abspath(start or os.getcwd())
    while path != os.path.dirname(path):
        if os.path.isdir(os.path.join(path, "src", "retail_insights")):
            return path
        path = os.path.dirname(path)
    raise FileNotFoundError("Repo root not found. Run this notebook from the Git folder.")


REPO_ROOT = find_repo_root()
if os.path.join(REPO_ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(REPO_ROOT, "src"))
# Drop modules cached by an earlier run so a Git pull is always picked up without restarting Python
for _m in [m for m in sys.modules if m == "retail_insights" or m.startswith("retail_insights.")]:
    del sys.modules[_m]

from retail_insights.framework import FrameworkConfig, run_sql_file  # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
print(f"repo root : {REPO_ROOT}")
print(f"catalog   : {cfg.catalog}.{cfg.metadata_schema}")

# COMMAND ----------

for script in ("01_create_metadata_tables.sql", "02_seed_object_config.sql"):
    print(f"Running {script}")
    n = run_sql_file(spark, os.path.join(REPO_ROOT, "sql", "metadata", script))
    print(f"  -> {n} statement(s) OK\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate

# COMMAND ----------

display(spark.sql(f"""
    SELECT table_name, comment
    FROM {cfg.catalog}.information_schema.tables
    WHERE table_schema = '{cfg.metadata_schema}'
    ORDER BY table_name
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT c.object_id, c.object_name, c.source_format, c.primary_keys, c.load_order,
           c.bronze_table, c.gold_table, c.gold_scd_type, c.file_name_regex,
           s.last_status, s.consecutive_failures
    FROM {cfg.table('object_config')} c
    JOIN {cfg.table('object_state')} s USING (object_id)
    ORDER BY c.load_order, c.object_id
"""))
