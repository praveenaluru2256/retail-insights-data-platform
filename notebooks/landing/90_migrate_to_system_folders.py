# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # One-time migration: object folders → system-of-record folders (ADR-020)
# MAGIC
# MAGIC Moves the landing volume to the bucket's new layout:
# MAGIC
# MAGIC | Old | New |
# MAGIC |---|---|
# MAGIC | `archive/retail_pos/customers/load_type=incremental/load_date=2026-01-08/customers_20260108.csv` | `archive/salesforce/2026/01/08/customers.csv` |
# MAGIC | `error/retail_pos/payments/load_type=incremental/load_date=2026-01-03/payment_20260103.csv` | `error/adyen/2026/01/03/payment_20260103.csv` |
# MAGIC
# MAGIC The same moves are done in S3 with the printed commands (or the generated CloudShell script).
# MAGIC Set `confirm = YES` to move; anything else is a dry run. Safe to re-run.

# COMMAND ----------

dbutils.widgets.text("confirm", "no")
CONFIRMED = dbutils.widgets.get("confirm").strip().upper() == "YES"

import os
import shutil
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
for _m in [m for m in sys.modules if m == "retail_insights" or m.startswith("retail_insights.")]:
    del sys.modules[_m]

import yaml  # noqa: E402

from retail_insights.framework import FrameworkConfig, load_object_configs  # noqa: E402
from retail_insights.framework.migration import system_layout_path  # noqa: E402

CONFIG_PATH = os.path.join(REPO_ROOT, "config", "environments", "dev.yaml")
cfg = FrameworkConfig.from_yaml(CONFIG_PATH)
with open(CONFIG_PATH) as fh:
    BUCKET = yaml.safe_load(fh)["aws"]["bucket"]
ROOT = cfg.landing_root.rstrip("/")
# The system folder is lower(source_system); it is used directly (not landing_subpath) so this
# works whether or not 00_setup_stage_layer has already re-seeded object_config.
systems = {o.object_name: o.source_system.lower() for o in load_object_configs(spark, cfg)}
print("system folders:", systems)

# COMMAND ----------

moves, skipped = [], []
for area in ("raw", "archive", "error"):
    for dirpath, _, names in os.walk(f"{ROOT}/{area}/retail_pos"):
        for n in names:
            rel = os.path.relpath(os.path.join(dirpath, n), ROOT)
            new = system_layout_path(rel, systems)
            (moves.append((rel, new)) if new else skipped.append(rel))

for rel, new in moves:
    print(("MOVE " if CONFIRMED else "WOULD MOVE ") + f"{rel}  ->  {new}")
    if CONFIRMED:
        dest = f"{ROOT}/{new}"
        if os.path.exists(dest):
            raise FileExistsError(dest)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        shutil.move(f"{ROOT}/{rel}", dest)
if CONFIRMED:   # drop the now-empty retail_pos folders (deepest first)
    for area in ("raw", "archive", "error"):
        for dirpath, _, _ in sorted(os.walk(f"{ROOT}/{area}/retail_pos"), key=lambda x: -len(x[0])):
            if not os.listdir(dirpath):
                os.rmdir(dirpath)
print(f"\n{len(moves)} file(s) {'moved' if CONFIRMED else 'to move (dry run - set confirm = YES)'}; "
      f"not in the old layout: {skipped or 'none'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## S3 commands (AWS CloudShell)

# COMMAND ----------

for rel, new in moves:
    print(f"aws s3 mv s3://{BUCKET}/{rel} s3://{BUCKET}/{new}")
