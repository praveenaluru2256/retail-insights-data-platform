# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Stage: `stage_manhattan_wms.inventory`
# MAGIC
# MAGIC | Step | What |
# MAGIC |---|---|
# MAGIC | 1. Read source | `raw/manhattan_wms/inventory.csv` in the landing volume (written by `put_delivery_s3`) |
# MAGIC | 2. Load | `get_increment_stage`: rows with `LASTMODIFIEDDATE` > watermark → insert into stage; new watermark → `object_state` |
# MAGIC | 3. Archive | the file moves to `archive/manhattan_wms/YYYY/MM/DD/` |
# MAGIC
# MAGIC The table is created once by `notebooks/metadata/00_setup_metadata_framework` (`sql/stage/stage_manhattan_wms/inventory.sql`).

# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one
dbutils.widgets.text("run_date", "")                # processing date YYYY-MM-DD, empty = today

OBJECT_NAME  = "inventory"
TARGET_TABLE = "retail_insights.stage_manhattan_wms.inventory"
SOURCE_FILE  = "raw/manhattan_wms/inventory.csv"
DELTA_COLUMN = "LASTMODIFIEDDATE"

import datetime as dt
import os
import sys


def find_repo_root(path: str) -> str:
    while not os.path.isdir(os.path.join(path, "src", "retail_insights")):
        if path == os.path.dirname(path):
            raise FileNotFoundError("Run this notebook from the Git folder")
        path = os.path.dirname(path)
    return path


REPO_ROOT = find_repo_root(os.getcwd())
sys.path.insert(0, os.path.join(REPO_ROOT, "src"))
for m in [m for m in sys.modules if m.split(".")[0] == "retail_insights"]:   # pick up a fresh Git pull
    del sys.modules[m]

from retail_insights.framework import FrameworkConfig, RunContext                        # noqa: E402
from retail_insights.macros import archive_file, archive_path, get_increment_stage       # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))
RUN_DATE = dt.date.fromisoformat(dbutils.widgets.get("run_date") or dt.date.today().isoformat())
SOURCE_PATH = f"{cfg.landing_root}/{SOURCE_FILE}"
print(f"{OBJECT_NAME}: {SOURCE_PATH} -> {TARGET_TABLE}  run_id={ctx.run_id}  run_date={RUN_DATE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read the source file

# COMMAND ----------

if not os.path.exists(SOURCE_PATH):
    dbutils.notebook.exit(f"No new file: {SOURCE_FILE} - nothing to load")

df = spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(SOURCE_PATH)
print(f"{df.count()} rows, columns: {df.columns}")
display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load new rows into stage (delta column > watermark) and update the watermark

# COMMAND ----------

archive_rel = archive_path(cfg, SOURCE_PATH, RUN_DATE)     # where the file goes after the load (= LH_SOURCE_FILE_PATH)
result = get_increment_stage(spark, df, object_name=OBJECT_NAME, target_table=TARGET_TABLE,
                             delta_column=DELTA_COLUMN, cfg=cfg, ctx=ctx,
                             source_file=archive_rel, run_date=RUN_DATE)
for k, v in result.items():
    print(f"{k:<17} {v}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Archive the source file

# COMMAND ----------

print("archived:", archive_file(cfg, SOURCE_PATH, archive_rel))
from pyspark.sql import functions as F  # noqa: E402

display(spark.table(TARGET_TABLE).groupBy("LH_BATCH_ID")
        .agg(F.count(F.lit(1)).alias("rows"), F.max(DELTA_COLUMN).alias("max_delta"))
        .orderBy("LH_BATCH_ID"))
