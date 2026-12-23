# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Stage model: `stage_sap_ariba.suppliers`
# MAGIC
# MAGIC Loads `retail_insights.stage_sap_ariba.suppliers` incrementally from the landing volume
# MAGIC (`raw/sap_ariba/suppliers.*`, written there by `notebooks/landing/put_delivery_s3`).
# MAGIC
# MAGIC | Part | Where |
# MAGIC |---|---|
# MAGIC | Table DDL | `sql/stage/stage_sap_ariba/suppliers.sql` |
# MAGIC | Config (keys, format, delta column, exclusions) | `metadata.object_config` where `object_name = 'suppliers'` |
# MAGIC | Logic (reusable macro) | `get_increment_stage` in `src/retail_insights/macros/stage.py` |
# MAGIC
# MAGIC Run it alone, or all models together with `notebooks/stage/run_stage`.

# COMMAND ----------

# MAGIC %run ../../_bootstrap

# COMMAND ----------

result = run_model("suppliers")

# COMMAND ----------

dbutils.notebook.exit(json.dumps(result, default=str))
