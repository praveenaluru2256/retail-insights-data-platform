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
# MAGIC | 1. Read source | each waiting file `raw/manhattan_wms/inventory_<YYYYMMDD>.csv` (oldest first) – columns = the table's business columns |
# MAGIC | 2. Load | `get_increment_stage`: rows with `LASTMODIFIEDDATE` > watermark → insert into stage; new watermark → `object_state` |
# MAGIC | 3. Archive | the file moves to `archive/manhattan_wms/YYYY/MM/DD/` |
# MAGIC
# MAGIC The table is created once by running its DDL script in the SQL Editor (`sql/stage/stage_manhattan_wms/inventory.sql`).

# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one
dbutils.widgets.text("run_date", "")                # processing date YYYY-MM-DD, empty = today

OBJECT_NAME  = "inventory"
TARGET_TABLE = "retail_insights.stage_manhattan_wms.inventory"
SOURCE_FILES = ["raw/manhattan_wms/inventory_*.csv", "raw/manhattan_wms/inventory.csv"]   # dated files (+ an older undated one)
DELTA_COLUMN = "LASTMODIFIEDDATE"

import datetime as dt
import glob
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
waiting = sorted({p for pattern in SOURCE_FILES for p in glob.glob(f"{cfg.landing_root}/{pattern}")},
                 key=lambda p: (os.path.basename(p) != f"{OBJECT_NAME}.csv", p))   # undated first, then by date
print(f"{OBJECT_NAME} -> {TARGET_TABLE}  run_id={ctx.run_id}  run_date={RUN_DATE}")
print(f"{len(waiting)} file(s) waiting:" + "".join(f"\n   {os.path.relpath(p, cfg.landing_root)}" for p in waiting))
if not waiting:
    dbutils.notebook.exit(f"No new file for {OBJECT_NAME} - nothing to load")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read → load new rows (delta column > watermark) → archive, one file at a time

# COMMAND ----------

for source_path in waiting:
    # 1. read the source file
    df = spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(source_path)

    # 2. insert rows with LASTMODIFIEDDATE > watermark, then move the watermark (object_state)
    archive_rel = archive_path(cfg, source_path, RUN_DATE)      # where the file goes (= LH_SOURCE_FILE_PATH)
    result = get_increment_stage(spark, df, object_name=OBJECT_NAME, target_table=TARGET_TABLE,
                                 delta_column=DELTA_COLUMN, cfg=cfg, ctx=ctx,
                                 source_file=archive_rel, run_date=RUN_DATE)

    # 3. archive the source file
    archive_file(cfg, source_path, archive_rel)
    print(f"{os.path.basename(source_path)}: read={result['rows_read']} loaded={result['rows_loaded']} "
          f"batch={result['batch_id']} watermark {result['watermark_before']} -> {result['watermark_after']} "
          f"archived to {archive_rel}")

# COMMAND ----------

from pyspark.sql import functions as F  # noqa: E402

display(spark.table(TARGET_TABLE).groupBy("LH_BATCH_ID")
        .agg(F.count(F.lit(1)).alias("rows"), F.max(DELTA_COLUMN).alias("max_delta"))
        .orderBy("LH_BATCH_ID"))
