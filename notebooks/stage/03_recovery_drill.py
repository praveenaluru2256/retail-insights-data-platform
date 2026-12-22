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
# MAGIC | 1 | `break` | Overwrites `target_file` in `raw/` with unreadable bytes (the copy in S3 / the zip stays good) |
# MAGIC | 2 | – | Run `02_load_stage`: the object retries, fails, logs a CRITICAL error and a notification; its file **stays in `raw/`**; other objects load and archive normally |
# MAGIC | 3 | `restore` | Re-extracts the good copy of `target_file` from the delivery zip into `raw/` |
# MAGIC | 4 | – | Run `02_load_stage` again: only the failed file is pending; it loads under the next batch id and is archived |
# MAGIC
# MAGIC Set `confirm = YES` to change anything; otherwise the notebook only shows the file's current state.

# COMMAND ----------

dbutils.widgets.dropdown("mode", "status", ["status", "break", "restore"])
dbutils.widgets.text("target_file",
                     "raw/retail_pos/orders/load_type=incremental/load_date=2026-01-09/orders_20260109.parquet")
dbutils.widgets.text("zip_path", "/Volumes/retail_insights/landing/raw_files/_uploads/retail_pos_delivery_20260109.zip")
dbutils.widgets.text("confirm", "no")

import os
import zipfile

ROOT = "/Volumes/retail_insights/landing/raw_files"
MODE = dbutils.widgets.get("mode")
TARGET = dbutils.widgets.get("target_file").strip().lstrip("/")
ZIP_PATH = dbutils.widgets.get("zip_path").strip()
CONFIRMED = dbutils.widgets.get("confirm").strip().upper() == "YES"
assert TARGET.startswith("raw/") and ".." not in TARGET.split("/"), "target_file must be a path under raw/"

raw_path = f"{ROOT}/{TARGET}"
archive_path = f"{ROOT}/archive/{TARGET.split('/', 1)[1]}"


def state() -> str:
    for label, path in (("raw/", raw_path), ("archive/", archive_path)):
        if os.path.exists(path):
            with open(path, "rb") as fh:
                head = fh.read(4)
            readable = "readable parquet" if head == b"PAR1" or not TARGET.endswith(".parquet") else "BROKEN"
            return f"in {label} ({os.path.getsize(path)} bytes, {readable})"
    return "not found in raw/ or archive/"


print(f"mode={MODE} confirm={CONFIRMED}\n{TARGET}: {state()}")

# COMMAND ----------

if MODE == "break" and CONFIRMED:
    assert os.path.exists(raw_path), "Extract the delivery first - the file must be waiting in raw/"
    with open(raw_path, "wb") as fh:
        fh.write(b"THIS IS NOT A PARQUET FILE - recovery drill\n" * 200)
    print(f"Broken: {TARGET} -> run 02_load_stage; this object should FAIL and keep the file in raw/")
elif MODE == "restore" and CONFIRMED:
    with zipfile.ZipFile(ZIP_PATH) as zf, zf.open(TARGET) as src, open(raw_path, "wb") as dst:
        dst.write(src.read())
    print(f"Restored good copy of {TARGET} from {os.path.basename(ZIP_PATH)} -> run 02_load_stage again")
elif MODE != "status":
    print("Dry run: set confirm = YES to apply")
print(f"{TARGET}: {state()}")
