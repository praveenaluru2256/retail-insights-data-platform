# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # get_increment_stage – incremental load: landing → Stage
# MAGIC
# MAGIC The one notebook (job task `get_increment_stage`) for the Stage layer. Every run:
# MAGIC
# MAGIC 0. **From S3**: copies new files of `s3://<bucket>/raw/` into the volume `raw/` (AWS key in the secret scope
# MAGIC    `aws`, set once with `notebooks/landing/setup_aws_secret`). Without the key it reads the volume only.
# MAGIC 1. **Prepare** (safe to re-run, only changes what is missing): metadata columns and `batch_log`, re-seed
# MAGIC    `metadata.object_config`, one schema per system of record (`stage_salesforce`, …) and one table per object:
# MAGIC    the 11 **LH columns first**, then the business columns (STRING, UPPER CASE) read from the landing files.
# MAGIC    Column standard: `updated_at` → `LASTMODIFIEDDATE`, `SYSTEMMODIFIEDDATE` just before it, `cdc_op` / `cdc_ts`
# MAGIC    removed, `object_config.excluded_columns` (e.g. customers `loyalty_tier`) never loaded.
# MAGIC 2. **File checks**: a file must be `<object>.<ext>` for an object of that system folder, in the configured format
# MAGIC    and not empty. Anything else (also unknown names like `payment.csv`) → `error/` + `metadata.error_log`.
# MAGIC 3. **Incremental load**: pending = every file in `raw/`, plus archived files a table does not hold yet
# MAGIC    (`LH_SOURCE_FILE_PATH`). The run gets a 5-digit batch id (10001, 10002, …) **only if it has new records**;
# MAGIC    rows are appended under that `LH_BATCH_ID`, earlier batches are never replaced.
# MAGIC    **Delta column filter**: from each file only rows with
# MAGIC    `epoch(LASTMODIFIEDDATE) > object_state.last_watermark_epoch` are loaded (`object_config.watermark_column`);
# MAGIC    the watermark then moves to the max loaded value (epoch seconds). Empty / rebuilt table → watermark 0.
# MAGIC 4. **Archive**: loaded files move to `archive/<system>/<YYYY>/<MM>/<DD>/`; a failed file stays in `raw/` and is
# MAGIC    retried next run. The same moves (and the `error/` moves) are then applied in S3.
# MAGIC
# MAGIC ```
# MAGIC raw/<system>/<object>.<ext>                         raw/salesforce/customers.csv, raw/oracle_xstore/orders.parquet
# MAGIC archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext>    loaded (processing date = run_date)
# MAGIC error/<system>/<YYYY>/<MM>/<DD>/<file>              rejected
# MAGIC ```
# MAGIC
# MAGIC Parameters: `run_date` (empty = today) is the processing date; `through_load_date` replays archived history only
# MAGIC up to that date; `objects` limits the run (comma list); `reload_all = true` rebuilds each table from every
# MAGIC archived file; `archive_loaded = false` leaves loaded files in `raw/`.

# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")
dbutils.widgets.text("run_date", "")            # processing date YYYY-MM-DD (empty = today); dates archive/ and error/
dbutils.widgets.text("through_load_date", "")   # optional YYYY-MM-DD: replay history only up to this delivery date
dbutils.widgets.text("objects", "all")
dbutils.widgets.dropdown("archive_loaded", "true", ["true", "false"])
dbutils.widgets.dropdown("reload_all", "false", ["false", "true"])
dbutils.widgets.dropdown("s3_sync", "true", ["true", "false"])   # S3 raw/ -> volume before, archive/error moves -> S3 after

import datetime as _dt

RUN_DATE = _dt.date.fromisoformat(dbutils.widgets.get("run_date").strip() or _dt.date.today().isoformat())
assert RUN_DATE <= _dt.date.today(), "run_date cannot be in the future"
THROUGH = dbutils.widgets.get("through_load_date").strip()
if THROUGH:
    _dt.date.fromisoformat(THROUGH)    # fail fast on a bad date
ONLY = {o.strip() for o in dbutils.widgets.get("objects").split(",") if o.strip() and o.strip() != "all"}
ARCHIVE = dbutils.widgets.get("archive_loaded") == "true"
RELOAD = dbutils.widgets.get("reload_all") == "true"
S3_SYNC = dbutils.widgets.get("s3_sync") == "true"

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
    ensure_batch_log, ensure_columns, load_object_configs, load_object_to_stage, log_rejected_files, run_sql_file,
    s3_move_commands, stage_table_spec, validate_object_files, validate_unrecognised_files,
)
from retail_insights.framework.schema_evolution import (  # noqa: E402
    EXECUTION_LOG_V2_COLUMNS, OBJECT_CONFIG_V2_COLUMNS, OBJECT_STATE_V2_COLUMNS, sync_column_comments,
)
from retail_insights.framework.s3_bridge import has_s3_secret, mirror_moves, pull_raw, s3_client  # noqa: E402
from retail_insights.framework.stage import excluded_columns_present, layout_needs_rebuild  # noqa: E402

CONFIG_PATH = os.path.join(REPO_ROOT, "config", "environments", "dev.yaml")
cfg = FrameworkConfig.from_yaml(CONFIG_PATH)
with open(CONFIG_PATH) as fh:
    AWS = yaml.safe_load(fh)["aws"]
BUCKET, SCOPE = AWS["bucket"], AWS.get("secret_scope", "aws")
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))
print(f"run_id={ctx.run_id}  run_date={RUN_DATE}  through_load_date={THROUGH or '-'}  objects={sorted(ONLY) or 'all'}  "
      f"archive_loaded={ARCHIVE}  reload_all={RELOAD}  s3_sync={S3_SYNC}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. From S3: new files of raw/ into the volume

# COMMAND ----------

s3 = None
if S3_SYNC and has_s3_secret(dbutils, SCOPE):
    s3 = s3_client(dbutils, SCOPE, AWS["region"])
    # First finish any moves a previous run made in the volume but not yet in S3 (so nothing is pulled twice)
    moves, copies = mirror_moves(s3, BUCKET, cfg.landing_root)
    if moves or copies:
        print(f"S3 catch-up: {len(moves)} moved, {len(copies)} copied from an earlier run")
    pulled = pull_raw(s3, BUCKET, cfg.landing_root)
    print(f"from s3://{BUCKET}/raw/: {len(pulled)} new file(s) copied into the volume")
    for k in pulled:
        print("  ", k)
elif S3_SYNC:
    print(f"S3 sync skipped: no AWS key in secret scope '{SCOPE}' (run notebooks/landing/setup_aws_secret once). "
          "Reading the volume only.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Prepare: metadata, config, stage schemas and tables

# COMMAND ----------

ensure_columns(spark, cfg.table("object_config"), OBJECT_CONFIG_V2_COLUMNS)
ensure_columns(spark, cfg.table("execution_log"), EXECUTION_LOG_V2_COLUMNS)
ensure_columns(spark, cfg.table("object_state"), OBJECT_STATE_V2_COLUMNS)       # last_watermark_epoch
sync_column_comments(spark, cfg.table("object_state"), OBJECT_STATE_V2_COLUMNS)
sync_column_comments(spark, cfg.table("object_config"), OBJECT_CONFIG_V2_COLUMNS)
sync_column_comments(spark, cfg.table("execution_log"), EXECUTION_LOG_V2_COLUMNS)
ensure_batch_log(spark, cfg)
run_sql_file(spark, os.path.join(REPO_ROOT, "sql", "metadata", "02_seed_object_config.sql"))

objects = [o for o in load_object_configs(spark, cfg) if not ONLY or o.object_name in ONLY]
schemas: dict[str, set[str]] = {}
for obj in objects:
    schemas.setdefault(obj.stage_table.split(".")[0], set()).add(obj.source_system)
for schema, systems in sorted(schemas.items()):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{schema} "
              f"COMMENT 'Stage: deliveries from {', '.join(sorted(systems))} - business columns as delivered (STRING) + LH columns'")

specs = {}
for obj in objects:
    spec = specs[obj.object_name] = stage_table_spec(cfg, obj)
    if spark.catalog.tableExists(spec.table):
        # Newly excluded columns (object_config.excluded_columns): drop in place, before the layout check, so the
        # table is not rebuilt. DROP COLUMN needs Delta column mapping; it is metadata-only (rows and batches stay).
        if dropped := excluded_columns_present(spark, spec.table, obj):
            spark.sql(f"ALTER TABLE {spec.table} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
                      f"'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')")
            spark.sql(f"ALTER TABLE {spec.table} DROP COLUMNS ({', '.join(f'`{c}`' for c in dropped)})")
            print(f"{spec.table}: dropped excluded column(s) {dropped}")
        if changed := layout_needs_rebuild(spark, spec.table, spec):
            # Non-additive change (rename / LH type): rebuild; the load below refills the empty table from the archive.
            print(f"{spec.table}: {'; '.join(changed)} -> recreating")
            spark.sql(f"DROP TABLE {spec.table}")
    spark.sql(spec.create_ddl(obj))
    if drift := ensure_columns(spark, spec.table, spec.business_column_specs()):   # new source column -> add it
        print(f"{spec.table}: added column(s) {drift}")
    sync_column_comments(spark, spec.table, LH_STAGE_COLUMNS)
print(f"prepared {len(specs)} stage tables in {len(schemas)} schemas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2–4. File checks, incremental load, archive

# COMMAND ----------

results, s3_commands = [], []
batch = LazyBatch(spark, cfg, ctx)               # 5-digit batch id, allocated only if there are new records
LH_NAMES = {c.name for c in LH_STAGE_COLUMNS}

# Files in raw/ that belong to no configured object (unknown name, sub-folder, unknown system) -> error/
unknown = validate_unrecognised_files(cfg, load_object_configs(spark, cfg), run_date=RUN_DATE)
if unknown.rejected:
    log_rejected_files(spark, cfg, ctx, None, unknown)
    s3_commands += s3_move_commands(cfg, BUCKET, unknown.moved)
    print(f"unrecognised files moved to error/: {sorted(unknown.moved)}")

for obj in objects:
    spec = specs[obj.object_name]
    checked = validate_object_files(cfg, obj, run_date=RUN_DATE)   # bad files -> error/<system>/YYYY/MM/DD/
    if checked.rejected:
        log_rejected_files(spark, cfg, ctx, obj, checked)
        s3_commands += s3_move_commands(cfg, BUCKET, checked.moved)

    # New files wait in raw/; already-loaded files sit in archive/ and are read only when a table lacks them.
    files = checked.valid + discover_archived_files(cfg, obj)
    if THROUGH:   # replay: deliveries after this date wait for the next run (keeps one batch per run)
        files = [f for f in files if (f.load_date_text or "") <= THROUGH]
    business = [c for c in spark.table(spec.table).columns if c not in LH_NAMES]
    res = load_object_to_stage(spark, cfg, ctx, obj, files, stage_table=spec.table,
                               business_columns=business, reload=RELOAD, get_batch_id=batch, run_date=RUN_DATE)

    archived = archive_loaded_files(cfg, res.archive_targets) if ARCHIVE else {}
    s3_commands += s3_move_commands(cfg, BUCKET, archived)
    results.append((obj.object_id, obj.object_name, spec.table, res.batch_id, len(checked.rejected),
                    res.files_pending, res.files_loaded, res.rows_loaded, res.rows_flagged_deleted,
                    res.watermark_before, res.watermark_after, len(archived), res.status, res.message))
    print(f"{obj.object_name:<12} {res.status:<9} files={res.files_loaded}/{res.files_pending} "
          f"rows={res.rows_loaded} deletes={res.rows_flagged_deleted} "
          f"watermark={res.watermark_before}->{res.watermark_after} archived={len(archived)} {res.message or ''}")

if batch.release_if_unused():
    print("Nothing was loaded -> the batch id was released (the next run with new records gets it)")
display(spark.createDataFrame(results, "object_id INT, object_name STRING, stage_table STRING, batch_id INT, "
                                       "files_rejected INT, files_pending INT, files_loaded INT, rows_loaded BIGINT, "
                                       "rows_flagged_deleted BIGINT, watermark_epoch_before BIGINT, watermark_epoch_after BIGINT, "
                                       "files_archived INT, status STRING, message STRING"))
print(f"NEW BATCH {batch.batch_id} created for run {ctx.run_id}" if batch.batch_id
      else "No new records loaded -> no batch id created; earlier batches untouched")
failed = [r[1] for r in results if r[12] == "FAILED"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Same moves in S3 (raw/ → archive/ and raw/ → error/)

# COMMAND ----------

if s3 is not None:
    moves, copies = mirror_moves(s3, BUCKET, cfg.landing_root)
    for raw, dest in moves:
        print(f"S3 moved   {raw} -> {dest}")
    for dest in copies:
        print(f"S3 copied  {dest}")
    print(f"S3: {len(moves)} moved, {len(copies)} copied")
else:
    print("S3 not updated (s3_sync off or no AWS key). Moves made in the volume:")
    print("\n".join(s3_commands) if s3_commands else "  none")
assert not failed, f"Stage load failed for: {failed} - the failed file stays in raw/ and is retried next run (see metadata.error_log)"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batches so far

# COMMAND ----------

display(spark.sql(f"""
    SELECT b.batch_id, b.run_id, b.created_at,
           count(e.execution_id) AS files_loaded, sum(e.rows_inserted) AS rows_loaded
    FROM {cfg.table('batch_log')} b
    LEFT JOIN {cfg.table('execution_log')} e
      ON e.batch_id = b.batch_id AND e.layer = 'STAGE' AND e.status = 'SUCCEEDED'
    GROUP BY ALL ORDER BY b.batch_id"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Watermark per table (delta column, epoch seconds)

# COMMAND ----------

display(spark.sql(f"""
    SELECT c.object_name, c.stage_table, c.watermark_column AS delta_column,
           s.last_watermark_epoch, timestamp_seconds(s.last_watermark_epoch) AS last_watermark_ts, s.last_status
    FROM {cfg.table('object_config')} c
    JOIN {cfg.table('object_state')} s USING (object_id)
    ORDER BY c.object_id"""))
