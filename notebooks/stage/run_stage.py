# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # run_stage – run the Stage models (all, or the ones you list)
# MAGIC
# MAGIC Like `dbt run --select stage`: once per run it prepares the metadata and moves files that belong to no table to
# MAGIC `error/`, then runs each table's model notebook in `load_order`. Every model calls the same reusable macro
# MAGIC `get_increment_stage('<table>')`; all models of the run share one `run_id`, so they share one 5-digit batch.
# MAGIC
# MAGIC ```
# MAGIC put_delivery_s3  ->  S3 raw/  +  volume raw/<system>/<object>.<ext>
# MAGIC run_stage        ->  models/stage_sap_ariba/suppliers  ...  models/stage_manhattan_wms/inventory
# MAGIC                       each: DDL file -> file checks -> DataFrame (LH columns, watermark filter) -> append -> archive/
# MAGIC ```
# MAGIC
# MAGIC Parameters: `objects` = `all` or a comma list (e.g. `customers,orders`); the rest are passed to every model
# MAGIC (see `_bootstrap`). Input is the landing volume only – this notebook never touches S3.

# COMMAND ----------

# MAGIC %run ./_bootstrap

# COMMAND ----------

dbutils.widgets.text("objects", "all")
ONLY = [o.strip() for o in dbutils.widgets.get("objects").split(",") if o.strip() and o.strip() != "all"]

from retail_insights.framework import load_object_configs  # noqa: E402
from retail_insights.framework.s3_bridge import volume_list  # noqa: E402
from retail_insights.macros import model_path, prepare_stage_metadata, reject_unrecognised_files  # noqa: E402

prepare_stage_metadata(spark, cfg, REPO_ROOT)               # once for the whole run
unknown = reject_unrecognised_files(spark, cfg, ctx, RUN_DATE)
if unknown:
    print(f"moved to error/ (no table for them): {unknown}")
waiting = sorted(volume_list(cfg.landing_root, "raw"))
print(f"{len(waiting)} file(s) waiting in {cfg.landing_root}/raw/" + "".join(f"\n   {k}" for k in waiting))

objects = load_object_configs(spark, cfg, ONLY or None)
missing = sorted(set(ONLY) - {o.object_name for o in objects})
assert not missing, f"Unknown or inactive object(s): {missing}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the models

# COMMAND ----------

params = {
    "run_id": ctx.run_id, "run_date": RUN_DATE.isoformat(), "through_load_date": THROUGH or "",
    "full_refresh": str(MODEL_ARGS["full_refresh"]).lower(), "archive_loaded": str(MODEL_ARGS["archive_loaded"]).lower(),
    "prepare": "false",                                      # done above
}
results = []
for obj in objects:
    path = model_path(obj)
    try:
        out = json.loads(dbutils.notebook.run(path, 3600, params))
    except Exception as exc:  # noqa: BLE001 - one failed model must not stop the others
        out = {"object_name": obj.object_name, "stage_table": cfg.qualify(obj.stage_table), "status": "FAILED",
               "message": str(exc)[:1000], "notes": []}
    results.append(out)
    print(f"{obj.object_name:<12} {out['status']:<9} batch={out.get('batch_id')}  "
          f"files={out.get('files_loaded', 0)}/{out.get('files_pending', 0)}  rows={out.get('rows_loaded', 0)}  "
          f"watermark={out.get('watermark_epoch_before')} -> {out.get('watermark_epoch_after')}")

display(results_dataframe(spark, results))
batches = sorted({r["batch_id"] for r in results if r.get("batch_id")})
print(f"NEW BATCH {batches[0]} for run {ctx.run_id}" if batches else "No new records -> no batch id created")
failed = [r["object_name"] for r in results if r["status"] == "FAILED"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batches and watermarks

# COMMAND ----------

from pyspark.sql import functions as F  # noqa: E402

log = spark.table(cfg.table("execution_log")).where((F.col("layer") == "STAGE") & (F.col("status") == "SUCCEEDED"))
display(spark.table(cfg.table("batch_log")).alias("b")
        .join(log.alias("e"), F.col("e.batch_id") == F.col("b.batch_id"), "left")
        .groupBy("b.batch_id", "b.run_id", "b.created_at")
        .agg(F.count("e.execution_id").alias("files_loaded"), F.sum("e.rows_inserted").alias("rows_loaded"))
        .orderBy("b.batch_id"))
display(spark.table(cfg.table("object_config")).alias("c")
        .join(spark.table(cfg.table("object_state")).alias("s"), "object_id")
        .select("c.object_name", "c.stage_table", F.col("c.watermark_column").alias("delta_column"),
                "s.last_watermark_epoch", F.timestamp_seconds("s.last_watermark_epoch").alias("last_watermark_ts"),
                "s.last_status")
        .orderBy("c.object_id"))
assert not failed, f"Stage model(s) failed: {failed} - their files stay in raw/ and are retried next run"
