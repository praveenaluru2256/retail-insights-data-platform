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
# MAGIC | 2. Load | `get_increment_stage`: rows with delta column (`object_config.delta_column`: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE, as epoch ms) > watermark → insert into stage; new watermark → `object_state` |
# MAGIC | 3. Archive | the file moves to `archive/manhattan_wms/YYYY/MM/DD/` |
# MAGIC | 4. Reconcile | source → stage, stage → source, sums per file (`tests/validation`) |
# MAGIC | 5. Data quality | not_null, unique, accepted_values, relationships, row and table rules on the rows loaded, total records |
# MAGIC | 6. Status | `object_config` (STAGE row): `last_run_id`, `last_execution_status` = SUCCESS / FAILED (load crashed) / ERROR (data quality or rejected file) |
# MAGIC
# MAGIC **Reload a table:** `UPDATE retail_insights.metadata.object_config SET last_execution_status = 'RELOAD' WHERE object_name = '<TABLE>'` – the next run empties the stage table, sets the watermark to 0 and loads every archived file again.
# MAGIC
# MAGIC Rules: `metadata.dq_rules` (MERGE at the end of the DDL script) · results: `metadata.dq_results` · summary: `metadata.dq_logs` · failures: `metadata.execution_error` + `metadata.error_notification`. An ERROR rule that fails fails this task after the results are saved; WARN is logged only.
# MAGIC
# MAGIC The table is created once by running its DDL script in the SQL Editor (`sql/stage/stage_manhattan_wms/inventory.sql`).

# MAGIC
# MAGIC <sub>© 2026 Praveen Aluru · All rights reserved · view only, see LICENSE</sub>
# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one
dbutils.widgets.text("run_date", "")                # job start (UTC) or YYYY-MM-DD; empty = today in cfg.timezone

OBJECT_NAME  = "inventory"
TARGET_TABLE = "retail_insights.stage_manhattan_wms.inventory"
SOURCE_FILES = ["raw/manhattan_wms/inventory_*.csv", "raw/manhattan_wms/inventory.csv"]   # dated files (+ an older undated one)
FILE_FORMAT  = "csv"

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
from retail_insights.framework.run_context import processing_date                       # noqa: E402
from retail_insights.macros import (archive_file, archive_path, delta_column_of, get_increment_stage,  # noqa: E402
                                    get_object, set_last_execution, start_reload)
from tests.dq import DQRun                                                              # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"), default_task_key=f"stage_{OBJECT_NAME}")
RUN_DATE = processing_date(dbutils.widgets.get("run_date"), cfg.timezone)   # local date, not the UTC date
OBJ = get_object(spark, cfg, OBJECT_NAME)
DELTA_COLUMN = delta_column_of(OBJ)      # object_config.delta_column: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE
RELOAD = OBJ.wants_reload               # object_config.last_execution_status = RELOAD (set by hand)
waiting = sorted({p for pattern in SOURCE_FILES for p in glob.glob(f"{cfg.landing_root}/{pattern}")},
                 key=lambda p: (os.path.basename(p) != f"{OBJECT_NAME}.csv", p))   # undated first, then by date
print(f"{OBJECT_NAME} -> {TARGET_TABLE}  run_id={ctx.run_id}  run_date={RUN_DATE}  delta column={DELTA_COLUMN}")
print(f"{len(waiting)} file(s) waiting:" + "".join(f"\n   {os.path.relpath(p, cfg.landing_root)}" for p in waiting))
# RELOAD: empty the stage table, watermark back to 0, load every archived file again (then the waiting ones)
reload_files = start_reload(spark, cfg, OBJ, TARGET_TABLE) if RELOAD else []
to_load = reload_files + waiting
if not to_load:
    set_last_execution(spark, cfg, OBJECT_NAME, layer="STAGE", run_id=ctx.run_id, status="SUCCESS")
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
    for source_path in to_load:
        # 0. header / file checks; a bad file goes to error/ (or stays in raw/ for a new column) and stops this table
        df = dq.check_file(source_path, FILE_FORMAT, read)
        if df is None:
            break

        # 1-2. insert rows with LASTMODIFIEDDATE > watermark, then move the watermark (object_state)
        archived = source_path in reload_files                     # RELOAD: the file is already in archive/
        archive_rel = (os.path.relpath(source_path, cfg.landing_root) if archived
                       else archive_path(cfg, source_path, RUN_DATE))  # where the file goes (= LH_SOURCE_FILE_PATH)
        result = get_increment_stage(spark, df, object_name=OBJECT_NAME, target_table=TARGET_TABLE,
                                     delta_column=DELTA_COLUMN, cfg=cfg, ctx=ctx,
                                     source_file=archive_rel, run_date=RUN_DATE)

        # 3. archive the source file
        if not archived:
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
    dq.save(run_error)                                           # results -> dq_results, summary -> dq_logs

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
dq.finish(run_error)   # object_config status; failures -> execution_error + error_notification, then the task fails
