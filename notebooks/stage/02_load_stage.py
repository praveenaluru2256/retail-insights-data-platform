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
# MAGIC 2. **Pending files** = valid files the stage table does not hold yet (no rows with that `LH_SOURCE_FILE_PATH`):
# MAGIC    new files in `raw/`, or files in `archive/` after a rebuild / reset (catch-up). An empty stage table is
# MAGIC    rebuilt from every valid file. `through_load_date` (optional) replays history up to that delivery date only.
# MAGIC 3. Each file is read **as delivered** (every business value STRING) and gets the 11 **LH columns first** (all column names UPPER CASE).
# MAGIC 4. **Every table is `INCREMENTAL`**: deliveries land in `load_type=incremental/` only; the first one is the baseline.
# MAGIC 5. **Batches**: the run gets a 5-digit batch id (10001, 10002, … from `metadata.batch_log`) **only if it
# MAGIC    has new records**. New rows are **appended** under that `LH_BATCH_ID`; rows of earlier batches are never
# MAGIC    replaced. A run with nothing new creates no batch id.
# MAGIC 6. One `execution_log` row per file (batch_id, rows, rows flagged deleted, watermark); `object_state` advances.
# MAGIC
# MAGIC 7. **Archive**: every loaded file moves `raw/` → `archive/` (same sub-path); a failed file stays in `raw/` and is
# MAGIC    retried on the next run (recovery). The matching `aws s3 mv` commands are printed for CloudShell.
# MAGIC
# MAGIC `reload_all = true` is an explicit rebuild: each table is replaced by every valid file in `raw/` and `archive/`.

# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")
dbutils.widgets.dropdown("reload_all", "false", ["false", "true"])
dbutils.widgets.text("objects", "all")
dbutils.widgets.dropdown("archive_loaded", "true", ["true", "false"])
dbutils.widgets.text("through_load_date", "")   # optional YYYY-MM-DD: replay history only up to this delivery date
RELOAD = dbutils.widgets.get("reload_all") == "true"
ARCHIVE = dbutils.widgets.get("archive_loaded") == "true"
THROUGH = dbutils.widgets.get("through_load_date").strip()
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

import yaml  # noqa: E402

from retail_insights.framework import (  # noqa: E402
    LH_STAGE_COLUMNS, FrameworkConfig, LazyBatch, RunContext, archive_loaded_files, discover_archived_files,
    ensure_columns, load_object_configs, load_object_to_stage, log_rejected_files, s3_move_commands,
    stage_table_spec, validate_object_files,
)
from retail_insights.framework.schema_evolution import EXECUTION_LOG_V2_COLUMNS  # noqa: E402

CONFIG_PATH = os.path.join(REPO_ROOT, "config", "environments", "dev.yaml")
cfg = FrameworkConfig.from_yaml(CONFIG_PATH)
with open(CONFIG_PATH) as fh:
    BUCKET = yaml.safe_load(fh)["aws"]["bucket"]
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))
ensure_columns(spark, cfg.table("execution_log"), EXECUTION_LOG_V2_COLUMNS)
batch = LazyBatch(spark, cfg, ctx)               # 5-digit batch id, allocated only if there are new records
LH_NAMES = {c.name for c in LH_STAGE_COLUMNS}
if THROUGH:
    import datetime as _dt
    _dt.date.fromisoformat(THROUGH)    # fail fast on a bad date
print(f"run_id={ctx.run_id}  reload_all={RELOAD}  archive_loaded={ARCHIVE}  objects={sorted(ONLY) or 'all'}  "
      f"through_load_date={THROUGH or '-'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load each object

# COMMAND ----------

results, s3_commands = [], []
for obj in load_object_configs(spark, cfg):
    if ONLY and obj.object_name not in ONLY:
        continue
    spec = stage_table_spec(cfg, obj)
    spark.sql(spec.create_ddl(obj))                       # no-op when the table exists (Phase 4.1)

    checked = validate_object_files(cfg, obj)              # 4.2 guard: bad files -> error/ + error_log
    if checked.rejected:
        log_rejected_files(spark, cfg, ctx, obj, checked)
        s3_commands += s3_move_commands(cfg, BUCKET, checked.moved)

    # New files wait in raw/; already-loaded files sit in archive/ and are only read for a rebuild.
    files = checked.valid + discover_archived_files(cfg, obj)
    if THROUGH:   # replay: deliveries after this date wait for the next run (keeps one batch per run)
        files = [f for f in files if (f.load_date_text or "") <= THROUGH]
    business = [c for c in spark.table(spec.table).columns if c not in LH_NAMES]
    res = load_object_to_stage(spark, cfg, ctx, obj, files, stage_table=spec.table,
                               business_columns=business, reload=RELOAD, get_batch_id=batch)

    # Loaded files raw/ -> archive/ (a failed file stays in raw/ and is retried next run)
    archived = archive_loaded_files(spark, cfg, obj, [f for f in files if f.area == "raw"]) if ARCHIVE else {}
    s3_commands += s3_move_commands(cfg, BUCKET, archived)
    results.append((obj.object_id, obj.object_name, spec.table, res.batch_id, len(checked.rejected),
                    res.files_pending, res.files_loaded, res.rows_loaded, res.rows_flagged_deleted,
                    len(archived), res.status, res.message))
    print(f"{obj.object_name:<12} {res.status:<9} files={res.files_loaded}/{res.files_pending} "
          f"rows={res.rows_loaded} deletes={res.rows_flagged_deleted} archived={len(archived)} {res.message or ''}")

if batch.release_if_unused():
    print("Nothing was loaded -> the batch id was released (the next run with new records gets it)")
display(spark.createDataFrame(results, "object_id INT, object_name STRING, stage_table STRING, batch_id INT, "
                                       "files_rejected INT, files_pending INT, files_loaded INT, rows_loaded BIGINT, "
                                       "rows_flagged_deleted BIGINT, files_archived INT, status STRING, message STRING"))
print(f"NEW BATCH {batch.batch_id} created for run {ctx.run_id}" if batch.batch_id
      else "No new records loaded -> no batch id created; earlier batches untouched")
failed = [r[1] for r in results if r[10] == "FAILED"]
if failed:
    print(f"FAILED objects: {failed} - their failed file stays in raw/ and is retried on the next run "
          f"(see metadata.error_log). S3 commands for the moves that did happen are below.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Keep S3 in step
# MAGIC
# MAGIC Free Edition cannot write to S3, so the same raw/ → archive/ (and raw/ → error/) moves are applied in S3 with
# MAGIC these commands in AWS CloudShell. They contain only bucket paths, no credentials.

# COMMAND ----------

print("\n".join(s3_commands) if s3_commands else "Nothing to move in S3 for this run.")
assert not failed, f"Stage load failed for: {failed} (see metadata.error_log)"

# COMMAND ----------

# MAGIC %md
# MAGIC ## What landed in Stage (example: `stage_salesforce.customers`)

# COMMAND ----------

display(spark.sql(f"""
    SELECT LH_BATCH_ID, LH_LOAD_DATE, LH_DELIVERY_MODE, LH_DELETE_FLAG, count(*) AS row_count,
           min(LH_ROW_ID) AS first_row_id, max(LH_ROW_ID) AS last_row_id,
           min(LH_SRC_CHANGE_DTS) AS min_change_dts, max(LH_SRC_CHANGE_DTS) AS max_change_dts
    FROM {cfg.catalog}.stage_salesforce.customers
    GROUP BY ALL ORDER BY ALL"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {cfg.catalog}.stage_salesforce.customers ORDER BY LH_ROW_ID LIMIT 20"))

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
