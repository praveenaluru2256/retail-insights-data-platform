# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 4.1 – Set up the Stage layer
# MAGIC
# MAGIC 1. Create one stage schema per **system of record**: `stage_salesforce`, `stage_workday`, `stage_oracle_xstore`, …
# MAGIC 2. Upgrade `metadata.object_config` with `delivery_mode`, `stage_table`, `change_ts_columns`, `excluded_columns` and re-seed.
# MAGIC 3. Create one stage table per active object: the 11 **LH columns first** (all column names UPPER CASE), then the
# MAGIC    **business columns (STRING)** in source order, with the stage column standard applied:
# MAGIC    `updated_at` → `LASTMODIFIEDDATE`, new `SYSTEMMODIFIEDDATE` just before it, `cdc_op` / `cdc_ts` removed
# MAGIC    (their values live in `LH_DELETE_FLAG` / `LH_SRC_CHANGE_DTS`).
# MAGIC
# MAGIC Business columns are read from the landing files themselves (CSV header, first JSON line, Parquet schema),
# MAGIC so the stage table always matches what the source sends. **Safe to re-run.**
# MAGIC
# MAGIC `recreate_stage_tables = true` drops and recreates the stage tables (only for a layout change;
# MAGIC stage holds just the current delivery, which can be reloaded from landing/archive).

# COMMAND ----------

dbutils.widgets.dropdown("recreate_stage_tables", "false", ["false", "true"])
dbutils.widgets.dropdown("drop_legacy_stage_schema", "false", ["false", "true"])
RECREATE = dbutils.widgets.get("recreate_stage_tables") == "true"
DROP_LEGACY = dbutils.widgets.get("drop_legacy_stage_schema") == "true"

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
    LH_STAGE_COLUMNS, FrameworkConfig, ensure_columns, load_object_configs, run_sql_file, stage_table_spec,
)
from retail_insights.framework import ensure_batch_log  # noqa: E402
from retail_insights.framework.schema_evolution import (  # noqa: E402
    EXECUTION_LOG_V2_COLUMNS, OBJECT_CONFIG_V2_COLUMNS, sync_column_comments,
)
from retail_insights.framework.stage import excluded_columns_present, layout_needs_rebuild  # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
print("repo root:", REPO_ROOT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1–2. Metadata upgrade and stage schemas (one per system of record)

# COMMAND ----------

added = ensure_columns(spark, cfg.table("object_config"), OBJECT_CONFIG_V2_COLUMNS)
print("object_config columns added:", added or "none (already up to date)")
added = ensure_columns(spark, cfg.table("execution_log"), EXECUTION_LOG_V2_COLUMNS)
print("execution_log columns added:", added or "none (already up to date)")
# Keep column descriptions of upgraded metadata tables identical to sql/metadata/01_create_metadata_tables.sql
sync_column_comments(spark, cfg.table("object_config"), OBJECT_CONFIG_V2_COLUMNS)
sync_column_comments(spark, cfg.table("execution_log"), EXECUTION_LOG_V2_COLUMNS)
ensure_batch_log(spark, cfg)

# Every delivery is incremental: object_state.last_full_load_date is no longer used -> drop it once.
# (DROP COLUMN needs Delta column mapping; enabling it changes nothing else in the table.)
_state = cfg.table("object_state")
if "last_full_load_date" in [f.name for f in spark.table(_state).schema.fields]:
    spark.sql(f"ALTER TABLE {_state} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
              f"'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')")
    spark.sql(f"ALTER TABLE {_state} DROP COLUMN last_full_load_date")
    print(f"{_state}: dropped unused column last_full_load_date")
print(f"batch log: {cfg.table('batch_log')} (5-digit LH_BATCH_ID per run)")
run_sql_file(spark, os.path.join(REPO_ROOT, "sql", "metadata", "02_seed_object_config.sql"))

objects = load_object_configs(spark, cfg)
schemas = {}
for obj in objects:
    schemas.setdefault(obj.stage_table.split(".")[0], set()).add(obj.source_system)
for schema, systems in sorted(schemas.items()):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{schema} "
              f"COMMENT 'Stage: deliveries from {', '.join(sorted(systems))} - business columns as delivered (STRING) + LH columns'")
    print(f"schema {cfg.catalog}.{schema:<22} <- {', '.join(sorted(systems))}")

if DROP_LEGACY:
    # The single 'stage' schema used before stage was split per system of record.
    # Stage holds only reloadable copies of landing files, so nothing is lost.
    spark.sql(f"DROP SCHEMA IF EXISTS {cfg.catalog}.stage CASCADE")
    print(f"dropped legacy schema {cfg.catalog}.stage")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create stage tables

# COMMAND ----------

summary = []
for obj in objects:
    spec = stage_table_spec(cfg, obj)
    if not RECREATE and spark.catalog.tableExists(spec.table) and \
            (dropped := excluded_columns_present(spark, spec.table, obj)):
        # Columns now in object_config.excluded_columns (e.g. customers.LOYALTY_TIER): drop them in place,
        # before the layout check, so the table is not rebuilt. DROP COLUMN needs Delta column mapping;
        # it is metadata-only, so loaded rows and their batches stay.
        spark.sql(f"ALTER TABLE {spec.table} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
                  f"'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')")
        spark.sql(f"ALTER TABLE {spec.table} DROP COLUMNS ({', '.join(f'`{c}`' for c in dropped)})")
        print(f"{spec.table}: dropped excluded column(s) {dropped} in place")
    if RECREATE:
        spark.sql(f"DROP TABLE IF EXISTS {spec.table}")
    elif spark.catalog.tableExists(spec.table) and (changed := layout_needs_rebuild(spark, spec.table, spec)):
        # Non-additive change (rename / drop / LH type): rebuild; 02_load_stage refills the empty table.
        print(f"{spec.table}: {'; '.join(changed)} -> recreating (reloaded by 02_load_stage)")
        spark.sql(f"DROP TABLE {spec.table}")
    spark.sql(spec.create_ddl(obj))
    # Existing table + new source column (schema drift) -> add it, never drop anything
    drift = ensure_columns(spark, spec.table, spec.business_column_specs())
    # Keep LH column descriptions in sync with the code (metadata only)
    sync_column_comments(spark, spec.table, LH_STAGE_COLUMNS)
    summary.append((obj.object_name, spec.table, len(spec.business_columns), len(LH_STAGE_COLUMNS),
                    ", ".join(drift) if drift else ""))
    print(f"{spec.table:<48} business={len(spec.business_columns):>2}  lh={len(LH_STAGE_COLUMNS)}"
          + (f"  added={drift}" if drift else ""))

display(spark.createDataFrame(summary, "object string, stage_table string, business_cols int, lh_cols int, columns_added string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate

# COMMAND ----------

display(spark.sql(f"""
    SELECT object_id, object_name, source_system, delivery_mode, stage_table, change_ts_columns
    FROM {cfg.table('object_config')} ORDER BY load_order, object_id
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT ordinal_position, column_name, data_type, comment
    FROM {cfg.catalog}.information_schema.columns
    WHERE table_schema = 'stage_salesforce' AND table_name = 'customers'
    ORDER BY ordinal_position
    LIMIT 14
"""))
