# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Stage model: `stage_manhattan_wms.inventory`
# MAGIC
# MAGIC Loads `retail_insights.stage_manhattan_wms.inventory` incrementally from the landing volume
# MAGIC (`raw/manhattan_wms/inventory.*`, written there by `notebooks/landing/put_delivery_s3`).
# MAGIC
# MAGIC | Part | Where |
# MAGIC |---|---|
# MAGIC | Table DDL | `sql/stage/stage_manhattan_wms/inventory.sql` |
# MAGIC | Config (keys, format, delta column, exclusions) | `metadata.object_config` where `object_name = 'inventory'` |
# MAGIC | Logic (reusable macro) | `get_increment_stage` in `src/retail_insights/macros/stage.py` |
# MAGIC
# MAGIC Run it alone, or all models together with `notebooks/stage/run_stage`.

# COMMAND ----------

# MAGIC %run ../../_bootstrap

# COMMAND ----------

result = run_model("inventory")

# COMMAND ----------

dbutils.notebook.exit(json.dumps(result, default=str))
