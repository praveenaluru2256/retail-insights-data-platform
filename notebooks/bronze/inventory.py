# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: inventory
# MAGIC
# MAGIC `retail_insights.stage_manhattan_wms.inventory` → `retail_insights.bronze.inventory` — one row per business key (`STORE_ID + PRODUCT_ID`), the latest version.
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 1. Batches | stage batches not merged yet: stage `LH_BATCH_ID` > `object_state.watermark` (layer BRONZE), oldest first |
# MAGIC | 2. Latest | per batch, the newest version of each key (delta column in epoch ms, then `LH_ROW_ID`) |
# MAGIC | 3. MERGE | new key → INSERT · newer version → UPDATE · source delete (`IS_DELETED` / `LH_DELETE_FLAG`) → soft DELETE · same or older version → nothing (`LH_OPERATION_CHANGE`, `LH_IS_DELETED`, `LH_IS_ACTIVE`, `LH_IS_CURRENT`) |
# MAGIC | 4. Watermark | after each batch: `object_state` (BRONZE) watermark = that stage batch — a failure resumes from the failed batch |
# MAGIC | 5. Checks | `tests/validation/bronze_checks.py`: key filled and unique, flags agree, bronze = latest stage version of every key, soft deletes = stage → `metadata.dq_results` / `dq_logs` |
# MAGIC | 6. Status | `object_config.last_layer` = BRONZE, `last_run_id`, `last_execution_status` = SUCCESS / FAILED / ERROR (a RELOAD waiting for stage is left alone) |
# MAGIC
# MAGIC Rebuild bronze from stage: `TRUNCATE TABLE retail_insights.bronze.inventory` — the next run starts again from the first stage batch.
# MAGIC The table is created once by running `sql/bronze/inventory.sql` in the SQL Editor.

# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one

OBJECT_NAME  = "inventory"
STAGE_TABLE  = "retail_insights.stage_manhattan_wms.inventory"
BRONZE_TABLE = "retail_insights.bronze.inventory"
BUSINESS_KEY = ['STORE_ID', 'PRODUCT_ID']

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
from retail_insights.macros import (BRONZE_DELTA_COLUMN, bronze_watermark, delta_column_of,  # noqa: E402
                                    get_increment_bronze, get_object)
from tests.dq import DQRun, LoadedFile                                                  # noqa: E402
from tests.validation import bronze_checks                                              # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))
OBJ = get_object(spark, cfg, OBJECT_NAME)
print(f"{STAGE_TABLE} -> {BRONZE_TABLE}  key={BUSINESS_KEY}  run_id={ctx.run_id}  delta column={delta_column_of(OBJ)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE each new stage batch, then check bronze against stage

# COMMAND ----------

dq = DQRun(spark, cfg, ctx, object_name=OBJECT_NAME, target_table=BRONZE_TABLE, layer="BRONZE",
           delta_column=BRONZE_DELTA_COLUMN, excluded_columns=())
dq.object_id, dq.recipients = OBJ.object_id, list(OBJ.notification_recipients or [])
run_error = None
try:
    results = get_increment_bronze(spark, object_name=OBJECT_NAME, stage_table=STAGE_TABLE, bronze_table=BRONZE_TABLE,
                                   business_key=BUSINESS_KEY, cfg=cfg, ctx=ctx)
    for r in results:                                                 # one entry per stage batch merged
        dq.loaded.append(LoadedFile(archive_rel=f"stage batch {r['stage_batch']}", source_name=STAGE_TABLE,
                                    rows_read=r["stage_rows"], rows_loaded=r["inserted"] + r["updated"] + r["deleted"],
                                    batch_id=r["bronze_batch"], watermark_before=r["stage_batch"]))
    dq.files_checked = len(results)                                  # dq_logs.files_checked = stage batches merged
    bronze_checks.run(dq, stage_table=STAGE_TABLE, business_key=BUSINESS_KEY, delta_column=delta_column_of(OBJ),
                      watermark=bronze_watermark(spark, cfg, OBJ.object_id, BRONZE_TABLE))
except Exception as e:  # noqa: BLE001 - recorded below, then re-raised by dq.finish
    run_error = e
dq.save(run_error)        # metadata.dq_results + one dq_logs row
dq.finish(run_error)      # object_config status; failures -> execution_error + error_notification, then fail the task

# COMMAND ----------

display(spark.sql(f"""
    SELECT LH_OPERATION_CHANGE, LH_IS_DELETED, LH_IS_ACTIVE, count(*) AS rows, max(LH_STAGE_BATCH_ID) AS last_stage_batch
    FROM {BRONZE_TABLE} GROUP BY ALL ORDER BY ALL"""))
