# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # put_delivery_s3 – generate one day's source files into S3 and the landing volume
# MAGIC
# MAGIC Simulates the source systems dropping their daily files (job task `put_delivery_s3`). The same files go to
# MAGIC both places, so the Stage models read the volume directly and never touch S3:
# MAGIC
# MAGIC ```
# MAGIC data_generator (day N)  ->  s3://<bucket>/raw/<system>/<object>_<YYYYMMDD>.<ext>        e.g. raw/salesforce/customers_20260113.csv
# MAGIC                         ->  /Volumes/retail_insights/landing/raw_files/raw/<system>/<object>_<YYYYMMDD>.<ext>
# MAGIC
# MAGIC File columns = the stage table's business columns (UPPER CASE, same order); no LH columns, no CDC columns,
# MAGIC deleted records are not delivered (handled in a later layer).
# MAGIC ```
# MAGIC
# MAGIC * `day` empty = the next day after the last delivery in `metadata.delivery_log` (first run: enter `9`;
# MAGIC   days 0–8 are the history already loaded). Day 0 = 2025-12-31, day 9 = 2026-01-09.
# MAGIC * A day is delivered once; files of an earlier delivery still waiting in `raw/` (S3 or volume) are never
# MAGIC   overwritten (`overwrite = true` replaces them).
# MAGIC * Needs the AWS key in the secret scope `aws` (one-time: `setup_aws_secret`).
# MAGIC
# MAGIC `stage_load` ends with `sync_s3_archive`, which applies the load's moves to S3 (volume `archive/` and `error/` →
# MAGIC same paths in S3). Every run of this notebook repeats that sync first as a safety net, so S3 stays a copy of the
# MAGIC volume and its `raw/` only holds deliveries that are not loaded yet.
# MAGIC
# MAGIC Then run the stage notebook of each table (`notebooks/stage/<schema>/<table>`) – each loads its new rows from the
# MAGIC volume and moves its file to `archive/` in the volume.

# MAGIC
# MAGIC <sub>© 2026 Praveen Aluru · All rights reserved · view only, see LICENSE</sub>
# COMMAND ----------

dbutils.widgets.text("day", "")                                   # empty = next day after the last delivery
dbutils.widgets.dropdown("overwrite", "false", ["false", "true"])
DAY_TEXT = dbutils.widgets.get("day").strip()
OVERWRITE = dbutils.widgets.get("overwrite") == "true"

import os
import sys
import tempfile
import zipfile
from pathlib import Path


def find_repo_root(start: str | None = None) -> str:
    path = os.path.abspath(start or os.getcwd())
    while path != os.path.dirname(path):
        if os.path.isdir(os.path.join(path, "src", "retail_insights")):
            return path
        path = os.path.dirname(path)
    raise FileNotFoundError("Repo root not found. Run this notebook from the Git folder.")


REPO_ROOT = find_repo_root()
for p in (REPO_ROOT, os.path.join(REPO_ROOT, "src")):        # data_generator (repo root) + framework (src)
    if p not in sys.path:
        sys.path.insert(0, p)
for _m in [m for m in sys.modules if m.split(".")[0] in ("retail_insights", "data_generator")]:
    del sys.modules[_m]

import yaml  # noqa: E402

from data_generator.delivery import build_delivery  # noqa: E402
from retail_insights.framework import FrameworkConfig  # noqa: E402
from retail_insights.framework.s3_bridge import (  # noqa: E402
    copy_to_volume, has_s3_secret, mirror_moves, s3_client, upload_files, waiting_in_s3, waiting_in_volume,
)

CONFIG_PATH = os.path.join(REPO_ROOT, "config", "environments", "dev.yaml")
cfg = FrameworkConfig.from_yaml(CONFIG_PATH)
with open(CONFIG_PATH) as fh:
    AWS = yaml.safe_load(fh)["aws"]
SCOPE, BUCKET = AWS.get("secret_scope", "aws"), AWS["bucket"]
assert has_s3_secret(dbutils, SCOPE), f"No AWS key in secret scope '{SCOPE}' - run notebooks/landing/setup_aws_secret once"

LOG = cfg.table("delivery_log")          # created by sql/metadata/01_create_metadata_tables.sql
assert spark.catalog.tableExists(LOG), f"{LOG} missing - run sql/metadata/01_create_metadata_tables.sql once in the SQL Editor"
last = spark.sql(f"SELECT max(day) FROM {LOG}").first()[0]
if DAY_TEXT:
    DAY = int(DAY_TEXT)
elif last is not None:
    DAY = int(last) + 1
else:
    raise ValueError("First run: set the widget day = 9 (days 0-8 are the history already loaded)")
if not OVERWRITE and spark.sql(f"SELECT count(*) FROM {LOG} WHERE day = {DAY}").first()[0]:
    raise ValueError(f"Day {DAY} was already delivered (next is {int(last) + 1}); set overwrite = true to deliver it again")
print(f"day={DAY}  bucket={BUCKET}  volume={cfg.landing_root}  overwrite={OVERWRITE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. S3 catch-up: apply the last load's archive/ and error/ moves

# COMMAND ----------

client = s3_client(dbutils, SCOPE, AWS["region"])
moves, copies = mirror_moves(client, BUCKET, cfg.landing_root)
for raw, dest in moves:
    print(f"S3 moved   {raw} -> {dest}")
for dest in copies:
    print(f"S3 copied  {dest}")
print(f"S3 in step with the volume: {len(moves)} moved, {len(copies)} copied")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Generate the day, upload to S3 raw/ and copy to the volume raw/

# COMMAND ----------

with tempfile.TemporaryDirectory() as tmp:
    zip_path, _, files = build_delivery(DAY, Path(tmp) / "out")
    with zipfile.ZipFile(zip_path) as zf:
        keys = sorted(n for n in zf.namelist() if not n.endswith("/"))      # raw/<system>/<object>_<YYYYMMDD>.<ext>
        zf.extractall(os.path.join(tmp, "files"))
    waiting = [f"s3://{BUCKET}/{k}" for k in waiting_in_s3(client, BUCKET, keys)] + \
              [f"volume {k}" for k in waiting_in_volume(cfg.landing_root, keys)]
    if waiting and not OVERWRITE:
        raise RuntimeError("Not delivered - files of an earlier delivery are still waiting in raw/: "
                           f"{waiting}. Run the stage notebooks first (or set overwrite = true).")
    upload_files(client, BUCKET, os.path.join(tmp, "files"), keys)                  # 1. S3 (system of record)
    in_volume = copy_to_volume(os.path.join(tmp, "files"), cfg.landing_root, keys)  # 2. landing volume

delivery_date = files["path"].str.split("/").str[1].iloc[0]           # deliveries/<YYYY-MM-DD>/raw/...
rows = int(files["rows"].sum()) if "rows" in files.columns else None
spark.sql(f"DELETE FROM {LOG} WHERE day = {DAY}")
spark.createDataFrame([(DAY, delivery_date, len(keys), rows, keys)],
                      "day INT, delivery_date STRING, files INT, rows BIGINT, s3_keys ARRAY<STRING>") \
    .selectExpr("day AS DAY", "CAST(delivery_date AS DATE) AS DELIVERY_DATE", "files AS FILES", "rows AS `ROWS`",
                "transform(s3_keys, k -> upper(k)) AS S3_KEYS", "current_timestamp() AS DELIVERED_AT") \
    .write.mode("append").saveAsTable(LOG)

for k, v in zip(keys, in_volume):
    print(f"s3://{BUCKET}/{k}\n    + {v}")
cols = [c for c in ("entity", "rows", "inserts", "updates", "deleted_records") if c in files.columns]
display(files[cols])
print(f"Day {DAY} ({delivery_date}): {len(keys)} file(s) in s3://{BUCKET}/raw/ and {cfg.landing_root}/raw/. "
      "Next: run the stage notebooks in notebooks/stage/<schema>/")
