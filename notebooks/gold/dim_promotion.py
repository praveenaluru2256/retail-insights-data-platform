# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: dim_promotion
# MAGIC
# MAGIC `retail_insights.gold.dim_promotion` — dimension: promotion (SCD1: latest values; 0 = no promotion). Key: `PROMOTION_SK`. Config: `metadata.object_config` (object `dim_promotion`, layer GOLD).
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 1. Build | `BUILD_SQL` below with `{watermark}` = `object_state.watermark` (layer GOLD): the silver rows with `LH_BATCH_ID` > watermark |
# MAGIC | 2. Merge | by the key: new → INSERT, changed (`LH_ROW_HASH`) → UPDATE |
# MAGIC | 3. Watermark | = the highest silver `LH_BATCH_ID` read, only after success — a failed run is rebuilt by the next one |
# MAGIC | 4. Checks | `tests/validation/gold_checks.py` → `metadata.dq_results` / `dq_logs` |
# MAGIC
# MAGIC Includes the unknown member (-1) and 0 = no promotion.
# MAGIC The table is created once by running `sql/gold/dim_promotion.sql` in the SQL Editor.

# MAGIC
# MAGIC <sub>© 2026 Praveen Aluru · All rights reserved · view only, see LICENSE</sub>
# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one

OBJECT_NAME = "dim_promotion"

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
from retail_insights.macros import GOLD_DELTA_COLUMN, get_increment_gold, get_object      # noqa: E402
from tests.dq import DQRun, LoadedFile                                                  # noqa: E402
from tests.validation import gold_checks                                                # noqa: E402

# COMMAND ----------

# MAGIC %md
# MAGIC ## Business logic

# COMMAND ----------

BUILD_SQL = """
        SELECT LH_SK AS PROMOTION_SK,
               PROMOTION_ID,
               PROMOTION_NAME,
               PROMOTION_TYPE,
               DISCOUNT_PCT,
               APPLIES_TO_CATEGORY,
               START_DATE,
               END_DATE,
               IS_ACTIVE,
               DURATION_DAYS,
               START_YEAR_MONTH,
               LH_IS_DELETED AS IS_DELETED,
               LH_VERSION AS VERSION,
               LH_EFFECTIVE_FROM AS EFFECTIVE_FROM,
               LH_EFFECTIVE_TO AS EFFECTIVE_TO,
               LH_IS_CURRENT AS IS_CURRENT,
               LH_BATCH_ID AS LH_SOURCE_BATCH_ID
        FROM retail_insights.silver_salesforce_mc.promotions
        WHERE LH_BATCH_ID > {watermark}           -- silver rows changed since the last gold run
        UNION ALL
        SELECT CAST(-1 AS BIGINT), 'UNKNOWN', 'Unknown promotion', CAST(NULL AS STRING), CAST(NULL AS DECIMAL(5,2)), CAST(NULL AS STRING), CAST(NULL AS DATE), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN), CAST(NULL AS INT), CAST(NULL AS STRING), false, 1, TIMESTAMP '1900-01-01 00:00:00', TIMESTAMP '9999-12-31 00:00:00', true, 0   -- unknown member
        UNION ALL
        SELECT CAST(0 AS BIGINT), 'NONE', 'No promotion', CAST(NULL AS STRING), CAST(NULL AS DECIMAL(5,2)), CAST(NULL AS STRING), CAST(NULL AS DATE), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN), CAST(NULL AS INT), CAST(NULL AS STRING), false, 1, TIMESTAMP '1900-01-01 00:00:00', TIMESTAMP '9999-12-31 00:00:00', true, 0   -- no promotion
"""

# COMMAND ----------

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"), default_task_key=f"gold_{OBJECT_NAME}")
OBJ = get_object(spark, cfg, OBJECT_NAME, "GOLD")                    # object_config row, layer GOLD
GOLD_TABLE, KEY = OBJ.target_table, OBJ.business_key_columns
print(f"-> {GOLD_TABLE}  key={KEY}  run_id={ctx.run_id}")

# COMMAND ----------

dq = DQRun(spark, cfg, ctx, object_name=OBJECT_NAME, target_table=GOLD_TABLE, layer="GOLD",
           delta_column=GOLD_DELTA_COLUMN, excluded_columns=())
dq.object_id, dq.recipients = OBJ.object_id, list(OBJ.notification_recipients or [])
run_error = None
try:
    r = get_increment_gold(spark, object_name=OBJECT_NAME, build_sql=BUILD_SQL, cfg=cfg, ctx=ctx)
    dq.loaded.append(LoadedFile(archive_rel=f"silver batches up to {r['watermark']}", source_name=OBJ.source_location,
                                rows_read=r["rows"], rows_loaded=r["inserted"] + r["updated"],
                                batch_id=r["gold_batch"], watermark_before=r["watermark"]))
    dq.files_checked = 1
    gold_checks.run(dq, key=KEY)
except Exception as e:  # noqa: BLE001 - recorded below, then re-raised by dq.finish
    run_error = e
dq.save(run_error)        # metadata.dq_results + one dq_logs row
dq.finish(run_error)      # object_config status (GOLD row); failures -> execution_error + error_notification

# COMMAND ----------

display(spark.sql(f"SELECT count(*) AS rows, max(LH_BATCH_ID) AS last_gold_batch, max(LH_SOURCE_BATCH_ID) AS last_silver_batch FROM {GOLD_TABLE}"))
