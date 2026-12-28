# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: order_items
# MAGIC
# MAGIC `retail_insights.stage_oracle_xstore.order_items` → `retail_insights.bronze_oracle_xstore.order_items` — one row per business key (`ORDER_ITEM_ID`), the latest version.
# MAGIC Source table, target table and business key come from `metadata.object_config` (object `order_items`, layer BRONZE).
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 0. Reload | BRONZE row `last_execution_status` = RELOAD → empty the bronze table, watermark 0 |
# MAGIC | 1. Batches | stage batches not merged yet: stage `LH_BATCH_ID` > `object_state.watermark` (layer BRONZE), oldest first |
# MAGIC | 2. Latest | per batch, the newest version of each key (stage delta column in epoch ms, then `LH_ROW_ID`) |
# MAGIC | 3. MERGE | on the business key: new key → INSERT (new `LH_ROW_ID`) · newer version → UPDATE · source delete (`IS_DELETED` / `LH_DELETE_FLAG`) → soft DELETE · same or older version → nothing. `LH_KEY_HASH` = md5(key), `LH_ROW_HASH` = md5(business columns) |
# MAGIC | 4. Watermark | after each batch: `object_state` (BRONZE) watermark = that stage `LH_BATCH_ID` — a failure resumes from the failed batch |
# MAGIC | 5. Checks | `tests/validation/bronze_checks.py`: key filled and unique, `LH_ROW_ID` unique, key hash, flags agree, bronze = latest stage version of every key, soft deletes = stage → `metadata.dq_results` / `dq_logs` |
# MAGIC | 6. Status | `object_config` (BRONZE row): `last_run_id`, `last_execution_status` = SUCCESS / FAILED / ERROR |
# MAGIC
# MAGIC Rebuild bronze from stage: `UPDATE retail_insights.metadata.object_config SET last_execution_status = 'RELOAD' WHERE object_name = 'ORDER_ITEMS' AND layer = 'BRONZE'`.
# MAGIC The table is created once by running `sql/bronze/bronze_oracle_xstore/order_items.sql` in the SQL Editor.

# MAGIC
# MAGIC <sub>© 2026 Praveen Aluru · All rights reserved · view only, see LICENSE</sub>
# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one

OBJECT_NAME = "order_items"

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
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"), default_task_key=f"bronze_{OBJECT_NAME}")
OBJ = get_object(spark, cfg, OBJECT_NAME, "BRONZE")                  # object_config row, layer BRONZE
STAGE_TABLE, BRONZE_TABLE, BUSINESS_KEY = OBJ.source_location, OBJ.target_table, OBJ.business_key_columns
VERSION_COLUMN = delta_column_of(get_object(spark, cfg, OBJECT_NAME, "STAGE"))   # the record version in stage
print(f"{STAGE_TABLE} -> {BRONZE_TABLE}  key={BUSINESS_KEY}  run_id={ctx.run_id}  "
      f"watermark column={OBJ.delta_column}  version column={VERSION_COLUMN}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE each new stage batch, then check bronze against stage

# COMMAND ----------

dq = DQRun(spark, cfg, ctx, object_name=OBJECT_NAME, target_table=BRONZE_TABLE, layer="BRONZE",
           delta_column=BRONZE_DELTA_COLUMN, excluded_columns=())
dq.object_id, dq.recipients = OBJ.object_id, list(OBJ.notification_recipients or [])
run_error = None
try:
    results = get_increment_bronze(spark, object_name=OBJECT_NAME, cfg=cfg, ctx=ctx)
    for r in results:                                                 # one entry per stage batch merged
        dq.loaded.append(LoadedFile(archive_rel=f"stage batch {r['stage_batch']}", source_name=STAGE_TABLE,
                                    rows_read=r["stage_rows"], rows_loaded=r["inserted"] + r["updated"] + r["deleted"],
                                    batch_id=r["bronze_batch"], watermark_before=r["watermark"]))
    dq.files_checked = len(results)                                  # dq_logs.files_checked = stage batches merged
    bronze_checks.run(dq, stage_table=STAGE_TABLE, business_key=BUSINESS_KEY, delta_column=VERSION_COLUMN,
                      watermark=bronze_watermark(spark, cfg, OBJ.object_id, BRONZE_TABLE))
except Exception as e:  # noqa: BLE001 - recorded below, then re-raised by dq.finish
    run_error = e
dq.save(run_error)        # metadata.dq_results + one dq_logs row
dq.finish(run_error)      # object_config status (BRONZE row); failures -> execution_error + error_notification

# COMMAND ----------

display(spark.sql(f"""
    SELECT LH_OPERATION_CHANGE, LH_IS_DELETED, LH_IS_ACTIVE, count(*) AS rows, max(LH_ROW_ID) AS max_row_id,
           max(LH_STAGE_BATCH_ID) AS last_stage_batch
    FROM {BRONZE_TABLE} GROUP BY ALL ORDER BY ALL"""))
