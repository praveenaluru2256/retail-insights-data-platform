# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 4.3 – Load landing files into Stage
# MAGIC
# MAGIC For every active object, in `load_order`, into `stage_<system_of_record>.<object>`
# MAGIC (e.g. `stage_salesforce.customers`, `stage_oracle_xstore.orders`):
# MAGIC
# MAGIC 1. **File checks** (Phase 4.2) run first, so a bad file can never reach Stage.
# MAGIC 2. **Pending files** = valid files in `raw/` not yet loaded (no `SUCCEEDED` STAGE row in `execution_log`).
# MAGIC    An empty stage table is always rebuilt from every valid file.
# MAGIC 3. Each file is read **as delivered** (every business value STRING) and gets the 9 **LH columns first**.
# MAGIC 4. **One delivery mode per table** (`object_config.delivery_mode`): `INCREMENTAL` or `FULL_SNAPSHOT`.
# MAGIC 5. **Batches**: the run gets a 5-digit batch id (10001, 10002, … from `metadata.batch_log`) **only if it
# MAGIC    has new records**. New rows are **appended** under that `lh_batch_id`; rows of earlier batches are never
# MAGIC    replaced. A run with nothing new creates no batch id.
# MAGIC 6. One `execution_log` row per file (batch_id, rows, rows flagged deleted, watermark); `object_state` advances.
# MAGIC
# MAGIC `reload_all = true` is an explicit rebuild: each table is replaced by every valid file in `raw/` (new batch).

# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")
dbutils.widgets.dropdown("reload_all", "false", ["false", "true"])
dbutils.widgets.text("objects", "all")
RELOAD = dbutils.widgets.get("reload_all") == "true"
ONLY = {o.strip() for o in dbutils.widgets.get("objects").split(",") if o.strip() and o.strip() != "all"}

import os
import sys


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
    LH_STAGE_COLUMNS, FrameworkConfig, LazyBatch, RunContext, ensure_columns, load_object_configs,
    load_object_to_stage, log_rejected_files, stage_table_spec, validate_object_files,
)
from retail_insights.framework.schema_evolution import EXECUTION_LOG_V2_COLUMNS  # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))
ensure_columns(spark, cfg.table("execution_log"), EXECUTION_LOG_V2_COLUMNS)
batch = LazyBatch(spark, cfg, ctx)               # 5-digit batch id, allocated only if there are new records
LH_NAMES = {c.name for c in LH_STAGE_COLUMNS}
print(f"run_id={ctx.run_id}  reload_all={RELOAD}  objects={sorted(ONLY) or 'all'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load each object

# COMMAND ----------

results = []
for obj in load_object_configs(spark, cfg):
    if ONLY and obj.object_name not in ONLY:
        continue
    spec = stage_table_spec(cfg, obj)
    spark.sql(spec.create_ddl(obj))                       # no-op when the table exists (Phase 4.1)

    checked = validate_object_files(cfg, obj)              # 4.2 guard: bad files -> error/ + error_log
    if checked.rejected:
        log_rejected_files(spark, cfg, ctx, obj, checked)

    business = [c for c in spark.table(spec.table).columns if c not in LH_NAMES]
    res = load_object_to_stage(spark, cfg, ctx, obj, checked.valid, stage_table=spec.table,
                               business_columns=business, reload=RELOAD, get_batch_id=batch)
    results.append((obj.object_id, obj.object_name, spec.table, res.batch_id, len(checked.rejected),
                    res.files_pending, res.files_loaded, res.rows_loaded, res.rows_flagged_deleted,
                    res.status, res.message))
    print(f"{obj.object_name:<12} {res.status:<9} files={res.files_loaded}/{res.files_pending} "
          f"rows={res.rows_loaded} deletes={res.rows_flagged_deleted} {res.message or ''}")

display(spark.createDataFrame(results, "object_id INT, object_name STRING, stage_table STRING, batch_id INT, "
                                       "files_rejected INT, "
                                       "files_pending INT, files_loaded INT, rows_loaded BIGINT, "
                                       "rows_flagged_deleted BIGINT, status STRING, message STRING"))
print(f"NEW BATCH {batch.batch_id} created for run {ctx.run_id}" if batch.batch_id
      else "No new records in any object -> no batch id created; earlier batches untouched")
failed = [r[1] for r in results if r[9] == "FAILED"]
assert not failed, f"Stage load failed for: {failed} (see metadata.error_log)"

# COMMAND ----------

# MAGIC %md
# MAGIC ## What landed in Stage (example: `stage_salesforce.customers`)

# COMMAND ----------

display(spark.sql(f"""
    SELECT lh_batch_id, lh_delivery_mode, lh_delete_flag, count(*) AS row_count,
           min(lh_row_id) AS first_row_id, max(lh_row_id) AS last_row_id,
           min(lh_src_change_dts) AS min_change_dts, max(lh_src_change_dts) AS max_change_dts
    FROM {cfg.catalog}.stage_salesforce.customers
    GROUP BY ALL ORDER BY ALL"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {cfg.catalog}.stage_salesforce.customers ORDER BY lh_row_id LIMIT 20"))

# COMMAND ----------

display(spark.sql(f"""
    SELECT batch_id, object_name, load_type, load_date, source_file, status, rows_inserted,
           rows_deleted AS rows_flagged_deleted, watermark_after, duration_seconds
    FROM {cfg.table('execution_log')}
    WHERE run_id = :run_id AND layer = 'STAGE'
    ORDER BY object_name, load_date, load_type""", args={"run_id": ctx.run_id}))

# COMMAND ----------

display(spark.sql(f"""
    SELECT b.batch_id, b.run_id, b.created_at,
           count(e.execution_id) AS files_loaded, sum(e.rows_inserted) AS rows_loaded
    FROM {cfg.table('batch_log')} b
    LEFT JOIN {cfg.table('execution_log')} e
      ON e.batch_id = b.batch_id AND e.layer = 'STAGE' AND e.status = 'SUCCEEDED'
    GROUP BY ALL ORDER BY b.batch_id"""))
