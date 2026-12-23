# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # One-time migration: `load_type=full` → `load_type=incremental` (ADR-019)
# MAGIC
# MAGIC Every delivery is now incremental. The baseline files that used to sit in
# MAGIC `…/<object>/load_type=full/load_date=2025-12-31/` move to `…/<object>/load_type=incremental/load_date=2025-12-31/`
# MAGIC in every area of the volume (`raw/`, `archive/`, `error/`). Empty `load_type=full` folders are removed.
# MAGIC The matching `aws s3 mv` commands are printed for CloudShell.
# MAGIC
# MAGIC Set `confirm = YES` to move; anything else is a dry run. Safe to re-run (nothing left to move → no-op).

# COMMAND ----------

dbutils.widgets.text("confirm", "no")
dbutils.widgets.text("bucket", "praveen-retail-insights-raw-400399")
CONFIRMED = dbutils.widgets.get("confirm").strip().upper() == "YES"
BUCKET = dbutils.widgets.get("bucket").strip()
ROOT = "/Volumes/retail_insights/landing/raw_files"

import os
import shutil

moves = []
for area in ("raw", "archive", "error"):
    base = f"{ROOT}/{area}"
    for dirpath, _, files in os.walk(base):
        if "/load_type=full" not in dirpath:
            continue
        for name in files:
            src = os.path.join(dirpath, name)
            moves.append((src, src.replace("/load_type=full/", "/load_type=incremental/")))

for src, dst in moves:
    print(("MOVE " if CONFIRMED else "WOULD MOVE ") + src[len(ROOT) + 1:] + "  ->  " + dst[len(ROOT) + 1:])
    if CONFIRMED:
        if os.path.exists(dst):
            raise FileExistsError(f"Target already exists, not overwriting: {dst}")
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.move(src, dst)

if CONFIRMED:   # remove the now-empty load_type=full folders (deepest first)
    for area in ("raw", "archive", "error"):
        for dirpath, dirs, files in sorted(os.walk(f"{ROOT}/{area}"), key=lambda x: -len(x[0])):
            if "/load_type=full" in dirpath and not os.listdir(dirpath):
                os.rmdir(dirpath)

print(f"\n{len(moves)} file(s) {'moved' if CONFIRMED else 'to move (dry run - set confirm = YES)'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## S3 commands (run in AWS CloudShell)

# COMMAND ----------

for src, dst in moves:
    print(f"aws s3 mv s3://{BUCKET}/{src[len(ROOT) + 1:]} s3://{BUCKET}/{dst[len(ROOT) + 1:]}")
