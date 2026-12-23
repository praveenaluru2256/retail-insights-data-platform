# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 – One-time setup: metadata tables and stage tables
# MAGIC
# MAGIC Runs the DDL scripts once (all are safe to re-run: `IF NOT EXISTS` / `MERGE`).
# MAGIC
# MAGIC | Step | Script |
# MAGIC |---|---|
# MAGIC | 1. Metadata tables | `sql/metadata/01_create_metadata_tables.sql` (+ columns added since, for older deployments) |
# MAGIC | 2. Register the 10 source objects | `sql/metadata/02_seed_object_config.sql` |
# MAGIC | 3. Stage tables | `sql/stage/<schema>/<table>.sql` (10 files, one per table) |
# MAGIC
# MAGIC Run it again only after changing a DDL script. Daily loads run the table notebooks in `notebooks/stage/<schema>/`.
# MAGIC
# MAGIC **Run from:** the Databricks Git folder. **Compute:** Serverless.

# COMMAND ----------

import glob
import os
import sys


def find_repo_root(start: str | None = None) -> str:
    """Walk up from the notebook folder until the repo root (contains src/retail_insights)."""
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

from retail_insights.framework import FrameworkConfig, ensure_batch_log, ensure_columns, run_sql_file  # noqa: E402
from retail_insights.framework.schema_evolution import (  # noqa: E402
    EXECUTION_LOG_V2_COLUMNS, OBJECT_CONFIG_V2_COLUMNS, OBJECT_STATE_V2_COLUMNS, sync_column_comments,
)

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
print(f"repo root : {REPO_ROOT}")
print(f"catalog   : {cfg.catalog}.{cfg.metadata_schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1–2. Metadata tables and object registration

# COMMAND ----------

run_sql_file(spark, os.path.join(REPO_ROOT, "sql", "metadata", "01_create_metadata_tables.sql"))
# Columns added after the first release (watermark epoch, batch id, ...) - added in place on older deployments
for table, cols in (("object_config", OBJECT_CONFIG_V2_COLUMNS), ("execution_log", EXECUTION_LOG_V2_COLUMNS),
                    ("object_state", OBJECT_STATE_V2_COLUMNS)):
    if added := ensure_columns(spark, cfg.table(table), cols):
        print(f"  {table}: added {added}")
    sync_column_comments(spark, cfg.table(table), cols)
ensure_batch_log(spark, cfg)
run_sql_file(spark, os.path.join(REPO_ROOT, "sql", "metadata", "02_seed_object_config.sql"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Stage tables (one DDL file per table)

# COMMAND ----------

for ddl in sorted(glob.glob(os.path.join(REPO_ROOT, "sql", "stage", "*", "*.sql"))):
    schema = os.path.basename(os.path.dirname(ddl))
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{schema}")
    run_sql_file(spark, ddl, verbose=False)
    print(f"  {os.path.relpath(ddl, REPO_ROOT)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate

# COMMAND ----------

display(spark.sql(f"""
    SELECT table_schema, table_name, comment
    FROM {cfg.catalog}.information_schema.tables
    WHERE table_schema = '{cfg.metadata_schema}' OR table_schema LIKE 'stage\\_%'
    ORDER BY table_schema, table_name
"""))

# COMMAND ----------

display(spark.sql(f"""
    SELECT c.object_id, c.object_name, c.stage_table, c.source_format, c.watermark_column,
           s.last_watermark_epoch, timestamp_seconds(s.last_watermark_epoch) AS last_watermark_ts, s.last_status
    FROM {cfg.table('object_config')} c
    JOIN {cfg.table('object_state')} s USING (object_id)
    ORDER BY c.load_order, c.object_id
"""))
