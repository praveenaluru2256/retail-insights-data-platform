# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 – Framework smoke test
# MAGIC
# MAGIC Proves the framework end to end against the real metadata tables, using a temporary test object
# MAGIC (`object_id = 999`) so real objects' watermarks are not touched.
# MAGIC
# MAGIC | Scenario | Expected result |
# MAGIC |---|---|
# MAGIC | A. Successful load | 1 `SUCCEEDED` execution with row counts, watermark advanced |
# MAGIC | B. Re-run an older date | `SUCCEEDED`, watermark **does not move backwards** (idempotent recovery) |
# MAGIC | C. Nothing to load | 1 `SKIPPED` execution, state unchanged |
# MAGIC | D. Failing load | 3 `FAILED` attempts (1 + 2 retries), 2 WARNING + 1 CRITICAL errors, state `FAILED`, 1 notification |
# MAGIC | E. Recovery after failure | `SUCCEEDED`, `consecutive_failures` reset to 0 |
# MAGIC
# MAGIC Set `keep_test_data = true` to keep the test rows for inspection.

# COMMAND ----------

dbutils.widgets.dropdown("keep_test_data", "false", ["false", "true"])
KEEP = dbutils.widgets.get("keep_test_data") == "true"

import os
import sys
from datetime import date, datetime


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
# Drop modules cached by an earlier run so a Git pull is always picked up without restarting Python
for _m in [m for m in sys.modules if m == "retail_insights" or m.startswith("retail_insights.")]:
    del sys.modules[_m]

from retail_insights.framework import (  # noqa: E402
    FrameworkConfig, ObjectConfig, RunContext, get_state, load_object_configs, run_object_load,
)

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=f"smoke-test-{datetime.now():%Y%m%d%H%M%S}")
TEST_ID = 999
print("run_id:", ctx.run_id)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register a temporary test object

# COMMAND ----------

spark.sql(f"DELETE FROM {cfg.table('object_state')} WHERE object_id = {TEST_ID}")
spark.sql(f"DELETE FROM {cfg.table('object_config')} WHERE object_id = {TEST_ID}")
spark.sql(f"""
INSERT INTO {cfg.table('object_config')} (
  object_id, object_name, source_system, source_format, source_options, landing_subpath, file_name_regex,
  primary_keys, watermark_column, cdc_op_column, cdc_delete_value, bronze_table, silver_table, gold_table,
  gold_scd_type, load_order, is_active, max_retries, retry_delay_seconds, notify_on_failure,
  notification_recipients, dq_enabled, description, created_at, updated_at,
  delivery_mode, stage_table, change_ts_columns
) VALUES (
  {TEST_ID}, 'framework_smoke_test', 'retail_pos', 'csv', map('header','true'),
  'raw/retail_pos/framework_smoke_test', '^framework_smoke_test_(\\\\d{{8}})\\\\.csv$',
  array('id'), 'cdc_ts', 'cdc_op', 'D', 'bronze.framework_smoke_test', 'silver.framework_smoke_test',
  NULL, 'NONE', 99, false, 2, 1, true, array('data-team@example.com'), false,
  'Temporary object used by the framework smoke test', current_timestamp(), current_timestamp(),
  'INCREMENTAL', 'stage_smoke_test.framework_smoke_test', array('cdc_ts', 'updated_at'))
""")


# load_object_configs only returns active objects by default; the test object is inactive on purpose.
obj = next(o for o in load_object_configs(spark, cfg, ["framework_smoke_test"], only_active=False))
active = load_object_configs(spark, cfg)
print(f"Active objects in load order: {[o.object_name for o in active]}")
print(f"Test object: {obj.object_name} retries={obj.max_retries} delay={obj.retry_delay_seconds}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the scenarios

# COMMAND ----------

results = {}

# A. success on 2026-01-02
def load_ok(ex):
    ex.counts.read, ex.counts.inserted, ex.counts.updated, ex.counts.deleted, ex.counts.rejected = 120, 100, 15, 2, 3
    ex.watermark_after = datetime(2026, 1, 2, 22, 30)

results["A_success"] = run_object_load(spark, cfg, ctx, obj, layer="BRONZE", work=load_ok,
                                       load_type="incremental", load_date=date(2026, 1, 2))

# B. replay an older date: watermark must stay at 2026-01-02 22:30
def load_old(ex):
    ex.counts.read = ex.counts.inserted = 50
    ex.watermark_after = datetime(2026, 1, 1, 21, 0)

results["B_replay_old_date"] = run_object_load(spark, cfg, ctx, obj, layer="BRONZE", work=load_old,
                                               load_type="incremental", load_date=date(2026, 1, 1))
state_after_b = get_state(spark, cfg, TEST_ID)

# C. nothing to do
results["C_skip"] = run_object_load(spark, cfg, ctx, obj, layer="BRONZE",
                                    work=lambda ex: ex.skip("No new files after load_date 2026-01-02"),
                                    load_type="incremental")

# D. persistent failure -> retries exhausted
def load_fail(ex):
    raise RuntimeError("Simulated: source file is locked")

results["D_failure"] = run_object_load(spark, cfg, ctx, obj, layer="BRONZE", work=load_fail,
                                       load_type="incremental", load_date=date(2026, 1, 3))
state_after_d = get_state(spark, cfg, TEST_ID)

# E. recovery run succeeds
def load_recovered(ex):
    ex.counts.read = ex.counts.inserted = 80
    ex.watermark_after = datetime(2026, 1, 3, 23, 0)

results["E_recovery"] = run_object_load(spark, cfg, ctx, obj, layer="BRONZE", work=load_recovered,
                                        load_type="incremental", load_date=date(2026, 1, 3))
state_after_e = get_state(spark, cfg, TEST_ID)

for k, v in results.items():
    print(f"{k:<20} status={v.status:<10} attempts={v.attempts} message={v.message}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assertions

# COMMAND ----------

def q(sql: str):
    return spark.sql(sql).collect()


ex_rows = q(f"SELECT status, attempt, rows_inserted FROM {cfg.table('execution_log')} WHERE run_id = '{ctx.run_id}' ORDER BY start_ts")
err_rows = q(f"SELECT severity FROM {cfg.table('error_log')} WHERE run_id = '{ctx.run_id}'")
notif_rows = q(f"SELECT severity, status FROM {cfg.table('notification_log')} WHERE run_id = '{ctx.run_id}'")

checks = {
    "A succeeded": results["A_success"].status == "SUCCEEDED",
    "B replay did not move watermark back": str(state_after_b["last_watermark_value"]) == "2026-01-02 22:30:00",
    "C skipped": results["C_skip"].status == "SKIPPED",
    "D failed after 3 attempts": results["D_failure"].status == "FAILED" and results["D_failure"].attempts == 3,
    "D state FAILED with 1 consecutive failure": state_after_d["last_status"] == "FAILED" and state_after_d["consecutive_failures"] == 1,
    "D watermark unchanged by failure": str(state_after_d["last_watermark_value"]) == "2026-01-02 22:30:00",
    "E recovery resets failures + advances watermark": state_after_e["consecutive_failures"] == 0 and str(state_after_e["last_watermark_value"]) == "2026-01-03 23:00:00",
    "7 execution rows (A,B,C,D1,D2,D3,E)": len(ex_rows) == 7,
    "no execution left RUNNING": all(r.status != "RUNNING" for r in ex_rows),
    "2 WARNING + 1 CRITICAL errors": sorted(r.severity for r in err_rows) == ["CRITICAL", "WARNING", "WARNING"],
    "1 ERROR notification logged": [(r.severity, r.status) for r in notif_rows] == [("ERROR", "LOGGED")],
}
for name, ok in checks.items():
    print(("PASS " if ok else "FAIL ") + name)
assert all(checks.values()), "Smoke test failed - see FAIL lines above"
print("\nAll framework checks passed.")

# COMMAND ----------

display(spark.sql(f"""
    SELECT object_name, layer, load_date, attempt, status, rows_read, rows_inserted, rows_updated,
           rows_deleted, rows_rejected, watermark_after, duration_seconds, message
    FROM {cfg.table('execution_log')} WHERE run_id = '{ctx.run_id}' ORDER BY start_ts
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up the test object

# COMMAND ----------

if KEEP:
    print(f"Keeping test rows for run_id {ctx.run_id}")
else:
    for table, col in [("notification_log", "run_id"), ("error_log", "run_id"), ("execution_log", "run_id")]:
        spark.sql(f"DELETE FROM {cfg.table(table)} WHERE {col} = '{ctx.run_id}'")
    spark.sql(f"DELETE FROM {cfg.table('object_state')} WHERE object_id = {TEST_ID}")
    spark.sql(f"DELETE FROM {cfg.table('object_config')} WHERE object_id = {TEST_ID}")
    print("Test rows removed. Metadata tables hold only the 10 real objects.")
