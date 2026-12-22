# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 4.2 – Find landing files and run the 9 file checks
# MAGIC
# MAGIC For every active object in `metadata.object_config`:
# MAGIC
# MAGIC 1. **Find** every file under `raw/retail_pos/<object>/load_type=…/load_date=…/`.
# MAGIC 2. **Check** each file against the 9 file-level rules (name, entity, real date, date = folder,
# MAGIC    load_date not in the future, load_type, format, not empty, load_type fits the table's delivery mode).
# MAGIC 3. **Bad files** move to `error/<same sub-path>` and every failed rule is written to
# MAGIC    `metadata.error_log` (`FILE_VALIDATION`, `FILE_CHECK_<n>`). One notification per object with rejects.
# MAGIC 4. **Good files** stay in `raw/` for the Stage load (Phase 4.3).
# MAGIC
# MAGIC `dry_run = true` (default) only reports. Set it to `false` to move files and write the logs.
# MAGIC Safe to re-run: a moved file is no longer in `raw/`, so it is not checked or logged twice.

# COMMAND ----------

dbutils.widgets.dropdown("dry_run", "true", ["true", "false"])
dbutils.widgets.text("run_id", "{{job.run_id}}")
DRY_RUN = dbutils.widgets.get("dry_run") == "true"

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
    FrameworkConfig, RunContext, load_object_configs, log_rejected_files, notify, s3_mirror_commands,
    validate_object_files,
)

CONFIG_PATH = os.path.join(REPO_ROOT, "config", "environments", "dev.yaml")
cfg = FrameworkConfig.from_yaml(CONFIG_PATH)
with open(CONFIG_PATH) as fh:
    BUCKET = yaml.safe_load(fh)["aws"]["bucket"]
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))
print(f"run_id={ctx.run_id}  dry_run={DRY_RUN}  landing_root={cfg.landing_root}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1–3. Check every object's files

# COMMAND ----------

summary, rejected_rows, s3_commands = [], [], []
for obj in load_object_configs(spark, cfg):
    res = validate_object_files(cfg, obj, move_rejected=not DRY_RUN)
    logged = 0
    if not DRY_RUN and res.rejected:
        logged = log_rejected_files(spark, cfg, ctx, obj, res)
        notify(spark, cfg, ctx, object_id=obj.object_id, severity="WARNING",
               recipients=obj.notification_recipients,
               subject=f"[{cfg.environment}] {obj.object_name}: {len(res.rejected)} file(s) moved to error/",
               message="; ".join(f"{f.file_name}: " + ", ".join(c.code for c in f.failures) for f in res.rejected))
        s3_commands += s3_mirror_commands(cfg, BUCKET, res)
    summary.append((obj.object_id, obj.object_name, len(res.valid) + len(res.rejected), len(res.valid),
                    len(res.rejected), logged))
    for f in res.rejected:
        rejected_rows.append((obj.object_name, f.rel_path, ", ".join(str(c.check) for c in f.failures),
                              " | ".join(c.message for c in f.failures),
                              "moved to error/" if f.rel_path in res.moved else "dry run - not moved"))

display(spark.createDataFrame(summary, "object_id INT, object_name STRING, files_found INT, valid INT, "
                                       "rejected INT, error_log_rows INT"))
print(f"TOTAL files={sum(r[2] for r in summary)} valid={sum(r[3] for r in summary)} "
      f"rejected={sum(r[4] for r in summary)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rejected files

# COMMAND ----------

if rejected_rows:
    display(spark.createDataFrame(rejected_rows, "object_name STRING, file STRING, failed_checks STRING, "
                                                 "reason STRING, action STRING"))
else:
    print("No rejected files in raw/.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Keep S3 in step
# MAGIC
# MAGIC Free Edition cannot write to S3, so the same moves are applied in S3 with these commands
# MAGIC (AWS CloudShell is free). They contain only bucket paths, no credentials.

# COMMAND ----------

print("\n".join(s3_commands) if s3_commands else "Nothing to move in S3 for this run.")

# COMMAND ----------

if not DRY_RUN:
    display(spark.sql(f"""
        SELECT object_name, error_code, source_file, error_message
        FROM {cfg.table('error_log')}
        WHERE run_id = :run_id AND error_type = 'FILE_VALIDATION'
        ORDER BY object_name, source_file, error_code""", args={"run_id": ctx.run_id}))
