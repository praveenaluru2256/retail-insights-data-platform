# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Reset Stage batches (dev only)
# MAGIC
# MAGIC Restarts batch numbering so the next load is **batch 10001**:
# MAGIC
# MAGIC 1. Empties every stage table (`stage_<system>.<object>`). Nothing is lost: stage is rebuilt from the
# MAGIC    landing files, and an empty stage table is always reloaded from every valid file.
# MAGIC 2. Deletes all rows of `metadata.batch_log`.
# MAGIC 3. Clears `batch_id` on earlier STAGE rows of `metadata.execution_log` (run history is kept; only the
# MAGIC    old batch numbers are removed so they cannot be confused with the new ones).
# MAGIC
# MAGIC Then run `02_load_stage` – it creates batch 10001. Set `confirm_reset = RESET` to run; anything else is a dry run.

# COMMAND ----------

dbutils.widgets.text("confirm_reset", "no")
CONFIRMED = dbutils.widgets.get("confirm_reset").strip() == "RESET"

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

from retail_insights.framework import FrameworkConfig, ensure_batch_log, load_object_configs, stage_table_spec  # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ensure_batch_log(spark, cfg)
objects = load_object_configs(spark, cfg)
tables = [cfg.qualify(o.stage_table) for o in objects]

display(spark.sql(f"SELECT * FROM {cfg.table('batch_log')} ORDER BY batch_id"))
print(("RESETTING" if CONFIRMED else "DRY RUN (set confirm_reset = RESET)") + f": {len(tables)} stage tables")
for t in tables:
    print(f"  {t:<50} rows={spark.table(t).count()}")

# COMMAND ----------

if CONFIRMED:
    for t in tables:
        spark.sql(f"TRUNCATE TABLE {t}")
    spark.sql(f"DELETE FROM {cfg.table('batch_log')}")
    spark.sql(f"UPDATE {cfg.table('execution_log')} SET batch_id = NULL WHERE layer = 'STAGE' AND batch_id IS NOT NULL")
    print("Reset done: stage tables empty, batch_log empty -> next load of 02_load_stage is batch 10001")
    for t in tables:
        assert spark.table(t).count() == 0, t
    assert spark.table(cfg.table("batch_log")).count() == 0
else:
    print("Nothing changed (dry run).")
