# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # _bootstrap – shared setup for every Stage model (included with `%run`)
# MAGIC
# MAGIC Like a dbt project's shared config: parameters, imports and one helper, `run_model("<table>")`, which calls the
# MAGIC reusable macro `get_increment_stage` (`src/retail_insights/macros/stage.py`).
# MAGIC
# MAGIC | Parameter | Default | Meaning |
# MAGIC |---|---|---|
# MAGIC | `run_id` | job run id / new manual id | groups the run; every model of one run shares its 5-digit batch |
# MAGIC | `run_date` | today | processing date: dates `archive/` and `error/` folders and `LH_LOAD_DATE` |
# MAGIC | `through_load_date` | – | replay archived history only up to this date |
# MAGIC | `full_refresh` | false | drop the table, recreate it from its DDL file, reload from `archive/` (dbt `--full-refresh`) |
# MAGIC | `archive_loaded` | true | move loaded files `raw/` → `archive/` |
# MAGIC | `prepare` | true | check metadata columns + re-seed `object_config` (the runner does it once and passes false) |

# COMMAND ----------

dbutils.widgets.text("run_id", "{{job.run_id}}")
dbutils.widgets.text("run_date", "")
dbutils.widgets.text("through_load_date", "")
dbutils.widgets.dropdown("full_refresh", "false", ["false", "true"])
dbutils.widgets.dropdown("archive_loaded", "true", ["true", "false"])
dbutils.widgets.dropdown("prepare", "true", ["true", "false"])

import datetime as _dt
import json
import os
import sys


def _find_repo_root(start: str | None = None) -> str:
    path = os.path.abspath(start or os.getcwd())
    while path != os.path.dirname(path):
        if os.path.isdir(os.path.join(path, "src", "retail_insights")):
            return path
        path = os.path.dirname(path)
    raise FileNotFoundError("Repo root not found. Run this notebook from the Git folder.")


REPO_ROOT = _find_repo_root()
if os.path.join(REPO_ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(REPO_ROOT, "src"))
for _m in [m for m in sys.modules if m.split(".")[0] == "retail_insights"]:   # pick up a fresh Git pull
    del sys.modules[_m]

from retail_insights.framework import FrameworkConfig, RunContext  # noqa: E402
from retail_insights.macros import get_increment_stage, results_dataframe  # noqa: E402

cfg = FrameworkConfig.from_yaml(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml"))
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))
RUN_DATE = _dt.date.fromisoformat(dbutils.widgets.get("run_date").strip() or _dt.date.today().isoformat())
assert RUN_DATE <= _dt.date.today(), "run_date cannot be in the future"
THROUGH = dbutils.widgets.get("through_load_date").strip() or None
if THROUGH:
    _dt.date.fromisoformat(THROUGH)          # fail fast on a bad date
MODEL_ARGS = dict(
    cfg=cfg, ctx=ctx, repo_root=REPO_ROOT, run_date=RUN_DATE, through_load_date=THROUGH,
    full_refresh=dbutils.widgets.get("full_refresh") == "true",
    archive_loaded=dbutils.widgets.get("archive_loaded") == "true",
    prepare=dbutils.widgets.get("prepare") == "true",
)


def run_model(object_name: str) -> dict:
    """Run one Stage model: get_increment_stage for the table, show the result, fail the notebook on FAILED."""
    result = get_increment_stage(spark, object_name, **MODEL_ARGS).as_dict()
    display(results_dataframe(spark, [result]))
    print(f"{result['stage_table']}: {result['status']}  batch={result['batch_id']}  "
          f"files={result['files_loaded']}/{result['files_pending']}  rows={result['rows_loaded']}  "
          f"watermark={result['watermark_epoch_before']} -> {result['watermark_epoch_after']}  "
          f"{result['message'] or ''} {'; '.join(result['notes'])}")
    if result["status"] == "FAILED":
        raise RuntimeError(f"{object_name}: {result['message']} - the file stays in raw/ (see metadata.error_log)")
    return result


print(f"run_id={ctx.run_id}  run_date={RUN_DATE}  through_load_date={THROUGH or '-'}  "
      f"full_refresh={MODEL_ARGS['full_refresh']}  archive_loaded={MODEL_ARGS['archive_loaded']}  "
      f"prepare={MODEL_ARGS['prepare']}")
