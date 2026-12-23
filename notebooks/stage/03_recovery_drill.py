# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Phase 4.4 – Recovery drill (dev only)
# MAGIC
# MAGIC Proves that a failed load recovers cleanly, using a file that passes the file checks but cannot be read:
# MAGIC
# MAGIC | Step | `mode` | What happens |
# MAGIC |---|---|---|
# MAGIC | 1 | `break` | Copies `target_file` to `_drill_backup/` in the volume, then overwrites it in `raw/` with unreadable bytes (the S3 copy stays good) |
# MAGIC | 2 | – | Run `02_load_stage`: the object retries, fails, logs a CRITICAL error and a notification; its file **stays in `raw/`**; other objects load and archive normally |
# MAGIC | 3 | `restore` | Puts the good copy back from `_drill_backup/` (or re-run `s3_volume_sync.py push`, which re-copies it from S3) |
# MAGIC | 4 | – | Run `02_load_stage` again: only that file is pending; it loads under the next batch id and is archived |
# MAGIC
# MAGIC Set `confirm = YES` to change anything; otherwise the notebook only shows the file's current state.

# COMMAND ----------

dbutils.widgets.dropdown("mode", "status", ["status", "break", "restore"])
dbutils.widgets.text("target_file", "raw/oracle_xstore/orders.parquet")
dbutils.widgets.text("confirm", "no")

import os
import shutil

ROOT = "/Volumes/retail_insights/landing/raw_files"
MODE = dbutils.widgets.get("mode")
TARGET = dbutils.widgets.get("target_file").strip().lstrip("/")
CONFIRMED = dbutils.widgets.get("confirm").strip().upper() == "YES"
assert TARGET.startswith("raw/") and ".." not in TARGET.split("/"), "target_file must be a path under raw/"

raw_path = f"{ROOT}/{TARGET}"
backup_path = f"{ROOT}/_drill_backup/{TARGET}"


def state() -> str:
    if not os.path.exists(raw_path):
        return "not in raw/ (already archived, or not synced yet)"
    with open(raw_path, "rb") as fh:
        head = fh.read(4)
    readable = "readable" if head == b"PAR1" or not TARGET.endswith(".parquet") else "BROKEN"
    return f"in raw/ ({os.path.getsize(raw_path)} bytes, {readable}); backup: {os.path.exists(backup_path)}"


print(f"mode={MODE} confirm={CONFIRMED}\n{TARGET}: {state()}")

# COMMAND ----------

if MODE == "break" and CONFIRMED:
    assert os.path.exists(raw_path), "Sync the delivery first - the file must be waiting in raw/"
    os.makedirs(os.path.dirname(backup_path), exist_ok=True)
    shutil.copyfile(raw_path, backup_path)
    with open(raw_path, "wb") as fh:
        fh.write(b"THIS IS NOT A PARQUET FILE - recovery drill\n" * 200)
    print(f"Broken: {TARGET} -> run 02_load_stage; this object should FAIL and keep the file in raw/")
elif MODE == "restore" and CONFIRMED:
    assert os.path.exists(backup_path), "No backup - re-run s3_volume_sync.py push to re-copy the file from S3"
    shutil.copyfile(backup_path, raw_path)
    os.remove(backup_path)
    print(f"Restored good copy of {TARGET} -> run 02_load_stage again")
elif MODE != "status":
    print("Dry run: set confirm = YES to apply")
print(f"{TARGET}: {state()}")
