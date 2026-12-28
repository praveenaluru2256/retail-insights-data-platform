# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: orders
# MAGIC
# MAGIC `retail_insights.bronze_oracle_xstore.orders` → `retail_insights.silver_oracle_xstore.orders` — typed and cleaned, with business columns and **SCD1** (latest value only).
# MAGIC Source, target, business key (`ORDER_ID`) and SCD type come from `metadata.object_config` (object `orders`, layer SILVER); the business logic is the `SPEC` below.
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | 0. Reload | SILVER row `last_execution_status` = RELOAD → empty the table, clear its quarantine, watermark 0 |
# MAGIC | 1. Changes | bronze **Change Data Feed**: commits with `_commit_version` > `object_state.watermark` (layer SILVER; from version 0 when silver is empty), `insert` / `update_postimage` rows only, **one row per key and commit** (no duplicates); feed not readable (VACUUM) → snapshot of bronze |
# MAGIC | 2. Retry | **self-healing (record level)**: rows waiting in `metadata.silver_quarantine` (keys without a new commit) are tried again with their current bronze version |
# MAGIC | 3. Transform | parse each column into its type, clean it, add the business columns (`SPEC.columns`, `SPEC.derived`) |
# MAGIC | 4. Validate | empty key, invalid number / date / boolean, `SPEC.reject_rules`, missing parent in silver (`SPEC.parents`) → quarantine with the reasons |
# MAGIC | 5. Merge | SCD1: a business change updates the row in place (`LH_VERSION` + 1); rows that load resolve their quarantine entry |
# MAGIC | 6. Watermark | after each commit: `object_state` (SILVER) watermark = that bronze commit version — **self-healing**: a failure resumes from that commit; a commit read twice changes nothing (same `LH_ROW_HASH` → no new row) |
# MAGIC | 7. Checks | `tests/validation/silver_checks.py` → `metadata.dq_results` / `dq_logs` |
# MAGIC
# MAGIC Rebuild: `UPDATE retail_insights.metadata.object_config SET last_execution_status = 'RELOAD' WHERE object_name = 'ORDERS' AND layer = 'SILVER'`.
# MAGIC The table is created once by running `sql/silver/silver_oracle_xstore/orders.sql` in the SQL Editor (change it together with the `SPEC`).

# MAGIC
# MAGIC <sub>© 2026 Praveen Aluru · All rights reserved · view only, see LICENSE</sub>
# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")   # a job passes its run id; manual runs get a new one

OBJECT_NAME = "orders"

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
from retail_insights.macros import (SILVER_DELTA_COLUMN, SilverSpec, get_increment_silver,  # noqa: E402
                                    get_object, silver_watermark)
from tests.dq import DQRun, LoadedFile                                                  # noqa: E402
from tests.validation import silver_checks                                              # noqa: E402

# COMMAND ----------

# MAGIC %md
# MAGIC ## Business logic

# COMMAND ----------

SPEC = SilverSpec(
    columns=[  # (silver column, type, cleaning of the parsed value {v})
        ("ORDER_ID", "STRING", "upper({v})"),
        ("CUSTOMER_ID", "STRING", "upper({v})"),
        ("STORE_ID", "STRING", "upper({v})"),
        ("ORDER_TS", "TIMESTAMP", None),
        ("CHANNEL", "STRING", "upper({v})"),
        ("ORDER_STATUS", "STRING", "upper({v})"),
        ("PROMOTION_ID", "STRING", "upper({v})"),
        ("SUBTOTAL_AMOUNT", "DECIMAL(18,2)", None),
        ("DISCOUNT_AMOUNT", "DECIMAL(18,2)", "coalesce({v}, 0)"),
        ("TAX_AMOUNT", "DECIMAL(18,2)", "coalesce({v}, 0)"),
        ("TOTAL_AMOUNT", "DECIMAL(18,2)", None),
        ("CURRENCY", "STRING", "upper({v})"),
        ("CREATED_AT", "TIMESTAMP", None),
        ("IS_DELETED", "BOOLEAN", None),
        ("SYSTEMMODIFIEDDATE", "TIMESTAMP", None),
        ("LASTMODIFIEDDATE", "TIMESTAMP", None),
    ],
    derived=[  # business columns added by silver
        ("ORDER_DATE", "DATE", "to_date(ORDER_TS)"),
        ("ORDER_HOUR", "INT", "hour(ORDER_TS)"),
        ("NET_AMOUNT", "DECIMAL(18,2)", "SUBTOTAL_AMOUNT - DISCOUNT_AMOUNT"),
        ("IS_PROMO_ORDER", "BOOLEAN", "PROMOTION_ID IS NOT NULL"),
        ("IS_CANCELLED", "BOOLEAN", "ORDER_STATUS = 'CANCELLED'"),
    ],
    reject_rules=[  # (reason, condition that is true for a bad row) -> quarantine
        ("CUSTOMER_ID is required", "CUSTOMER_ID IS NULL"),
        ("STORE_ID is required", "STORE_ID IS NULL"),
        ("ORDER_TS is required", "ORDER_TS IS NULL"),
        ("TOTAL_AMOUNT must be >= 0", "TOTAL_AMOUNT < 0"),
    ],
    parents=[  # (column, parent table, parent column): must exist in the parent's silver table
        ("CUSTOMER_ID", "customers", "CUSTOMER_ID"),
        ("STORE_ID", "stores", "STORE_ID"),
        # PROMOTION_ID is optional: an order is not held back by a missing or rejected promotion; gold links it to the
        # unknown promotion (-1) and fixes the link once the promotion loads
    ],
)

# COMMAND ----------

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"), default_task_key=f"silver_{OBJECT_NAME}")
OBJ = get_object(spark, cfg, OBJECT_NAME, "SILVER")                  # object_config row, layer SILVER
BRONZE_TABLE, SILVER_TABLE, BUSINESS_KEY = OBJ.source_location, OBJ.target_table, OBJ.business_key_columns
print(f"{BRONZE_TABLE} -> {SILVER_TABLE}  key={BUSINESS_KEY}  SCD{OBJ.scd_type}  run_id={ctx.run_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the bronze Change Data Feed, retry the quarantine, load each new commit, then check silver against bronze

# COMMAND ----------

dq = DQRun(spark, cfg, ctx, object_name=OBJECT_NAME, target_table=SILVER_TABLE, layer="SILVER",
           delta_column=SILVER_DELTA_COLUMN, excluded_columns=())
dq.object_id, dq.recipients = OBJ.object_id, list(OBJ.notification_recipients or [])
run_error = None
try:
    results = get_increment_silver(spark, object_name=OBJECT_NAME, spec=SPEC, cfg=cfg, ctx=ctx)
    for r in results:                                                 # one entry per pass (retry, bronze commit)
        dq.loaded.append(LoadedFile(archive_rel=f"bronze {r['pass_']}", source_name=BRONZE_TABLE,
                                    rows_read=r["rows"], rows_loaded=r["inserted"] + r["updated"] + r["deleted"],
                                    batch_id=r["silver_batch"], watermark_before=r["watermark"]))
    dq.files_checked = len(results)                                  # dq_logs.files_checked = passes
    silver_checks.run(dq, bronze_table=BRONZE_TABLE, business_key=BUSINESS_KEY,
                      watermark=silver_watermark(spark, cfg, OBJ.object_id, SILVER_TABLE),
                      quarantine_table=cfg.table("silver_quarantine"))
except Exception as e:  # noqa: BLE001 - recorded below, then re-raised by dq.finish
    run_error = e
dq.save(run_error)        # metadata.dq_results + one dq_logs row
dq.finish(run_error)      # object_config status (SILVER row); failures -> execution_error + error_notification

# COMMAND ----------

display(spark.sql(f"""
    SELECT LH_IS_CURRENT, LH_OPERATION_CHANGE, LH_IS_DELETED, count(*) AS rows, max(LH_VERSION) AS max_version,
           max(LH_BRONZE_COMMIT_VERSION) AS last_bronze_commit
    FROM {SILVER_TABLE} GROUP BY ALL ORDER BY ALL"""))
display(spark.sql(f"""
    SELECT status, count(*) AS rows, max(attempts) AS max_attempts, min(reasons) AS example_reason
    FROM {cfg.table("silver_quarantine")} WHERE OBJECT_NAME = '{OBJECT_NAME.upper()}' GROUP BY ALL"""))
