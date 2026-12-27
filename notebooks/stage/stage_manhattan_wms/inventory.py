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
# MAGIC | 0. Header checks | file name, not empty, columns = the table's columns (`tests/schema`) – a bad file goes to `error/` |
# MAGIC | 1. Read source | each waiting file `raw/manhattan_wms/inventory_<YYYYMMDD>.csv` (oldest first) – columns = the table's business columns |
# MAGIC | 2. Load | `get_increment_stage`: rows with delta column (`object_config.watermark_column`: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE, as epoch) > watermark → insert into stage; new watermark → `object_state` |
# MAGIC | 3. Archive | the file moves to `archive/manhattan_wms/YYYY/MM/DD/` |
# MAGIC | 4. Reconcile | source → stage, stage → source, sums per file (`tests/validation`) |
# MAGIC | 5. Data quality | not_null, unique, accepted_values, relationships, row and table rules on the rows loaded, total records |
# MAGIC
# MAGIC Rules: `metadata.dq_rules` (MERGE at the end of the DDL script) · results: `metadata.dq_results` · summary: `metadata.dq_logs` · failures: `metadata.execution_error` + `metadata.error_notification`. An ERROR rule that fails fails this task after the results are saved; WARN is logged only.
# MAGIC
# MAGIC The table is created once by running its DDL script in the SQL Editor (`sql/stage/stage_manhattan_wms/inventory.sql`).

# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one
dbutils.widgets.text("run_date", "")                # processing date YYYY-MM-DD, empty = today

OBJECT_NAME  = "inventory"
TARGET_TABLE = "retail_insights.stage_manhattan_wms.inventory"
SOURCE_FILES = ["raw/manhattan_wms/inventory_*.csv", "raw/manhattan_wms/inventory.csv"]   # dated files (+ an older undated one)
FILE_FORMAT  = "csv"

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
sys.path[:0] = [os.path.join(REPO_ROOT, "src"), REPO_ROOT]          # src/ (framework) and tests/ (DQ checks)
for m in [m for m in sys.modules if m.split(".")[0] in ("retail_insights", "tests")]:   # pick up a fresh Git pull
    del sys.modules[m]

from retail_insights.framework import FrameworkConfig, RunContext                        # noqa: E402
from retail_insights.macros import archive_file, archive_path, delta_column_of, get_increment_stage, get_object  # noqa: E402
from tests.dq import DQRun                                                              # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))
RUN_DATE = dt.date.fromisoformat(dbutils.widgets.get("run_date") or dt.date.today().isoformat())
DELTA_COLUMN = delta_column_of(get_object(spark, cfg, OBJECT_NAME))   # object_config.watermark_column
waiting = sorted({p for pattern in SOURCE_FILES for p in glob.glob(f"{cfg.landing_root}/{pattern}")},
                 key=lambda p: (os.path.basename(p) != f"{OBJECT_NAME}.csv", p))   # undated first, then by date
print(f"{OBJECT_NAME} -> {TARGET_TABLE}  run_id={ctx.run_id}  run_date={RUN_DATE}  delta column={DELTA_COLUMN}")
print(f"{len(waiting)} file(s) waiting:" + "".join(f"\n   {os.path.relpath(p, cfg.landing_root)}" for p in waiting))
if not waiting:
    dbutils.notebook.exit(f"No new file for {OBJECT_NAME} - nothing to load")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Header checks → read → load new rows (delta column > watermark) → archive → reconcile, one file at a time
# MAGIC Then the column, row and table rules run on the rows this run loaded, and every result goes to `metadata.dq_results`.

# COMMAND ----------

def read(path):
    return spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(path)


dq = DQRun(spark, cfg, ctx, object_name=OBJECT_NAME, target_table=TARGET_TABLE, run_date=RUN_DATE,
           delta_column=DELTA_COLUMN)
run_error = None
try:
    for source_path in waiting:
        # 0. header / file checks; a bad file goes to error/ (or stays in raw/ for a new column) and stops this table
        df = dq.check_file(source_path, FILE_FORMAT, read)
        if df is None:
            break

        # 1-2. insert rows with LASTMODIFIEDDATE > watermark, then move the watermark (object_state)
        archive_rel = archive_path(cfg, source_path, RUN_DATE)      # where the file goes (= LH_SOURCE_FILE_PATH)
        result = get_increment_stage(spark, df, object_name=OBJECT_NAME, target_table=TARGET_TABLE,
                                     delta_column=DELTA_COLUMN, cfg=cfg, ctx=ctx,
                                     source_file=archive_rel, run_date=RUN_DATE)

        # 3. archive the source file
        archive_file(cfg, source_path, archive_rel)

        # 4. reconcile the file: source -> stage, stage -> source, sums
        dq.reconcile_file(result, archive_rel, read)               # reads the archived file again
        print(f"{os.path.basename(source_path)}: read={result['rows_read']} loaded={result['rows_loaded']} "
              f"batch={result['batch_id']} watermark {result['watermark_before']} -> {result['watermark_after']} "
              f"archived to {archive_rel}")

    # 5. column / row / table rules on the rows this run loaded, and total records of the table
    dq.check_loaded()
except Exception as e:  # noqa: BLE001 - logged to metadata.execution_error by dq.finish, then raised again
    run_error = e
finally:
    dq.save()                                                    # results -> dq_results, summary -> dq_logs

# COMMAND ----------

from pyspark.sql import functions as F  # noqa: E402

display(spark.table(TARGET_TABLE).groupBy("LH_BATCH_ID")
        .agg(F.count(F.lit(1)).alias("rows"), F.max(DELTA_COLUMN).alias("max_delta"))
        .orderBy("LH_BATCH_ID"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data-quality results of this run (FAILED first)

# COMMAND ----------

display(dq.results_df().orderBy(F.col("status") != "FAILED", F.col("severity"), "rule_group", "rule_id")
        .select("status", "severity", "rule_group", "rule_id", "failed_count", "checked_count", "message",
                "failed_sample", "source_file"))
dq.finish(run_error)          # failures -> execution_error + error_notification, then this task fails
