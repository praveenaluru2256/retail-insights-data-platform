# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 – Extract landing zip into the Unity Catalog volume
# MAGIC
# MAGIC **Why this exists.** Databricks Free Edition can't read the S3 bucket directly (no external locations).
# MAGIC The same files that were uploaded to S3 are uploaded once to the volume as a single zip, and this
# MAGIC notebook unpacks them into the S3-identical layout:
# MAGIC
# MAGIC ```
# MAGIC /Volumes/retail_insights/landing/raw_files/
# MAGIC ├── _uploads/retail_pos_landing.zip      <- uploaded through Catalog Explorer
# MAGIC ├── raw/retail_pos/<entity>/load_type=.../load_date=.../<entity>_YYYYMMDD.<ext>
# MAGIC ├── archive/                             <- loaded files (Phase 4.4)
# MAGIC └── error/                               <- files that failed the file checks (Phase 4.2)
# MAGIC ```
# MAGIC
# MAGIC **Safe to re-run:** files that already exist with the same size in `raw/`, `archive/` (loaded) or `error/` (rejected) are skipped.
# MAGIC **Daily deliveries:** set `zip_path` to the delivery zip, e.g. `_uploads/retail_pos_delivery_20260108.zip`
# MAGIC (built with `python -m data_generator.delivery --day 8`).
# MAGIC
# MAGIC **Run on:** Serverless compute.

# COMMAND ----------

dbutils.widgets.text("zip_path", "/Volumes/retail_insights/landing/raw_files/_uploads/retail_pos_landing.zip")
dbutils.widgets.text("target_root", "/Volumes/retail_insights/landing/raw_files")
dbutils.widgets.dropdown("overwrite", "false", ["false", "true"])

ZIP_PATH = dbutils.widgets.get("zip_path")
TARGET_ROOT = dbutils.widgets.get("target_root").rstrip("/")
OVERWRITE = dbutils.widgets.get("overwrite") == "true"

print(f"zip_path    = {ZIP_PATH}")
print(f"target_root = {TARGET_ROOT}")
print(f"overwrite   = {OVERWRITE}")

# COMMAND ----------

import os
import zipfile
from collections import Counter


def extract_landing_zip(zip_path: str, target_root: str, overwrite: bool = False) -> dict:
    """Unzip into target_root, keeping relative paths. Only raw/ paths are accepted."""
    if not os.path.exists(zip_path):
        raise FileNotFoundError(f"Zip not found: {zip_path}. Upload it to the volume's _uploads/ folder first.")

    stats = Counter()
    per_entity = Counter()
    with zipfile.ZipFile(zip_path) as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            name = info.filename.replace("\\", "/")
            # Guard against unexpected or unsafe paths (e.g. '../').
            if not name.startswith("raw/") or ".." in name.split("/"):
                stats["skipped_unsafe"] += 1
                continue
            dest = f"{target_root}/{name}"
            archived = f"{target_root}/archive/{name.split('/', 1)[1]}"
            if not overwrite and os.path.exists(dest) and os.path.getsize(dest) == info.file_size:
                stats["skipped_existing"] += 1
                continue
            if not overwrite and os.path.exists(archived) and os.path.getsize(archived) == info.file_size:
                stats["skipped_already_archived"] += 1   # loaded earlier - do not deliver it again
                continue
            rejected = f"{target_root}/error/{name.split('/', 1)[1]}"
            if not overwrite and os.path.exists(rejected) and os.path.getsize(rejected) == info.file_size:
                stats["skipped_already_rejected"] += 1   # failed the file checks earlier - keep it in error/
                continue
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with zf.open(info) as src, open(dest, "wb") as dst:
                dst.write(src.read())
            stats["extracted"] += 1
            per_entity[name.split("/")[2]] += 1

    for folder in ("archive", "error"):
        os.makedirs(f"{target_root}/{folder}", exist_ok=True)
    return {"stats": dict(stats), "files_per_entity": dict(sorted(per_entity.items()))}


result = extract_landing_zip(ZIP_PATH, TARGET_ROOT, OVERWRITE)
print(result["stats"])
for entity, n in result["files_per_entity"].items():
    print(f"  {entity:<12} {n:>3} files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate the landing layout

# COMMAND ----------

files = []
for dirpath, _, filenames in os.walk(f"{TARGET_ROOT}/raw"):
    for f in filenames:
        full = os.path.join(dirpath, f)
        rel = full[len(TARGET_ROOT) + 1:]
        parts = rel.split("/")
        files.append((parts[2], parts[3].split("=")[1], parts[4].split("=")[1], f, os.path.getsize(full)))

df = spark.createDataFrame(files, "entity string, load_type string, load_date string, file_name string, bytes long")
display(df.groupBy("entity", "load_type").count().orderBy("entity", "load_type"))
print(f"Total files under raw/: {df.count()}  (expected 70: 65 valid + 5 deliberately bad)")
