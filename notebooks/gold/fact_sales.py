# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: fact_sales
# MAGIC
# MAGIC `retail_insights.gold.fact_sales` — fact: one row per order line (sales, discount, cost, margin). Key: `ORDER_ITEM_ID`. Config: `metadata.object_config` (object `fact_sales`, layer GOLD).
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 1. Build | `BUILD_SQL` below with `{watermark}` = `object_state.watermark` (layer GOLD): the silver rows with `LH_BATCH_ID` > watermark |
# MAGIC | 2. Merge | by the key: new → INSERT, changed (`LH_ROW_HASH`) → UPDATE |
# MAGIC | 3. Watermark | = the highest silver `LH_BATCH_ID` read, only after success — a failed run is rebuilt by the next one |
# MAGIC | 4. Checks | `tests/validation/gold_checks.py` → `metadata.dq_results` / `dq_logs` |
# MAGIC
# MAGIC Facts pointing to an unknown member (-1) are rebuilt by every run until the dimension has the key (**self-healing** for late-arriving dimensions).
# MAGIC The table is created once by running `sql/gold/fact_sales.sql` in the SQL Editor.

# MAGIC
# MAGIC <sub>© 2026 Praveen Aluru · All rights reserved · view only, see LICENSE</sub>
# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one

OBJECT_NAME = "fact_sales"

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
        WITH oi AS (SELECT * FROM retail_insights.silver_oracle_xstore.order_items WHERE LH_IS_CURRENT),
             o AS (SELECT * FROM retail_insights.silver_oracle_xstore.orders WHERE LH_IS_CURRENT),
             heal AS (SELECT ORDER_ITEM_ID FROM retail_insights.gold.fact_sales      -- self-healing: rows with an unknown member
                      WHERE CUSTOMER_SK = -1 OR PRODUCT_SK = -1 OR STORE_SK = -1 OR PROMOTION_SK = -1 OR DATE_KEY = -1)
        SELECT oi.ORDER_ITEM_ID, oi.ORDER_ID, oi.LINE_NUMBER,
               coalesce(CAST(date_format(o.ORDER_DATE, 'yyyyMMdd') AS INT), -1) AS DATE_KEY,
               coalesce(c.CUSTOMER_SK, -1) AS CUSTOMER_SK, coalesce(p.PRODUCT_SK, -1) AS PRODUCT_SK,
               coalesce(s.STORE_SK, -1) AS STORE_SK,
               CASE WHEN o.PROMOTION_ID IS NULL THEN 0 ELSE coalesce(pr.PROMOTION_SK, -1) END AS PROMOTION_SK,
               o.ORDER_TS, o.CHANNEL, o.ORDER_STATUS, o.IS_CANCELLED,
               oi.QUANTITY, oi.UNIT_PRICE, oi.GROSS_AMOUNT, oi.DISCOUNT_AMOUNT, oi.LINE_TOTAL AS NET_AMOUNT,
               p.UNIT_COST, CAST(oi.QUANTITY * p.UNIT_COST AS DECIMAL(18,2)) AS COST_AMOUNT,
               CAST(oi.LINE_TOTAL - oi.QUANTITY * p.UNIT_COST AS DECIMAL(18,2)) AS MARGIN_AMOUNT,
               oi.LH_IS_DELETED OR o.LH_IS_DELETED AS IS_DELETED,
               greatest(oi.LH_BATCH_ID, o.LH_BATCH_ID) AS LH_SOURCE_BATCH_ID
        FROM oi
        JOIN o ON o.ORDER_ID = oi.ORDER_ID
        LEFT JOIN retail_insights.gold.dim_customer c ON c.CUSTOMER_ID = o.CUSTOMER_ID AND o.ORDER_TS >= c.EFFECTIVE_FROM AND o.ORDER_TS < c.EFFECTIVE_TO
        LEFT JOIN retail_insights.gold.dim_product p ON p.PRODUCT_ID = oi.PRODUCT_ID AND o.ORDER_TS >= p.EFFECTIVE_FROM AND o.ORDER_TS < p.EFFECTIVE_TO
        LEFT JOIN retail_insights.gold.dim_store s ON s.STORE_ID = o.STORE_ID AND o.ORDER_TS >= s.EFFECTIVE_FROM AND o.ORDER_TS < s.EFFECTIVE_TO
        LEFT JOIN retail_insights.gold.dim_promotion pr ON pr.PROMOTION_ID = o.PROMOTION_ID
        WHERE oi.LH_BATCH_ID > {watermark} OR o.LH_BATCH_ID > {watermark}
           OR oi.ORDER_ITEM_ID IN (SELECT ORDER_ITEM_ID FROM heal)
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
