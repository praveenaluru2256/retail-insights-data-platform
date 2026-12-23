# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # put_delivery_s3 – generate one day's source files straight into the S3 bucket
# MAGIC
# MAGIC Simulates the source systems dropping their daily files (job task `put_delivery_s3`):
# MAGIC
# MAGIC ```
# MAGIC data_generator (day N)  ->  s3://<bucket>/raw/<system>/<object>.<ext>     e.g. raw/salesforce/customers.csv
# MAGIC ```
# MAGIC
# MAGIC * `day` empty = the next day after the last delivery in `metadata.delivery_log` (first run: enter `9`;
# MAGIC   days 0–8 are the history already loaded). Day 0 = 2025-12-31, day 9 = 2026-01-09.
# MAGIC * A day is delivered once; files of an earlier delivery still waiting in S3 `raw/` are never overwritten
# MAGIC   (`overwrite = true` replaces them).
# MAGIC * Needs the AWS key in the secret scope `aws` (one-time: `setup_aws_secret`).
# MAGIC
# MAGIC Then run `notebooks/stage/get_increment_stage` – it copies the new files from S3 into the volume, loads them
# MAGIC and moves them to `archive/` in both places. No CloudShell.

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
from retail_insights.framework.s3_bridge import has_s3_secret, s3_client, upload_files, waiting_in_s3  # noqa: E402

CONFIG_PATH = os.path.join(REPO_ROOT, "config", "environments", "dev.yaml")
cfg = FrameworkConfig.from_yaml(CONFIG_PATH)
with open(CONFIG_PATH) as fh:
    AWS = yaml.safe_load(fh)["aws"]
SCOPE, BUCKET = AWS.get("secret_scope", "aws"), AWS["bucket"]
assert has_s3_secret(dbutils, SCOPE), f"No AWS key in secret scope '{SCOPE}' - run notebooks/landing/setup_aws_secret once"

LOG = cfg.table("delivery_log")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {LOG} (
    day INT NOT NULL COMMENT 'Generator day (0 = baseline 2025-12-31)',
    delivery_date DATE NOT NULL COMMENT 'Business date of the delivery',
    files INT COMMENT 'Files uploaded to S3 raw/',
    `rows` BIGINT COMMENT 'Rows in those files',
    s3_keys ARRAY<STRING> COMMENT 'Uploaded keys (raw/<system>/<object>.<ext>)',
    delivered_at TIMESTAMP NOT NULL)
  COMMENT 'Simulated source deliveries written to S3 by put_delivery_s3 (one row per day)'""")
last = spark.sql(f"SELECT max(day) FROM {LOG}").first()[0]
if DAY_TEXT:
    DAY = int(DAY_TEXT)
elif last is not None:
    DAY = int(last) + 1
else:
    raise ValueError("First run: set the widget day = 9 (days 0-8 are the history already loaded)")
if not OVERWRITE and spark.sql(f"SELECT count(*) FROM {LOG} WHERE day = {DAY}").first()[0]:
    raise ValueError(f"Day {DAY} was already delivered (next is {int(last) + 1}); set overwrite = true to deliver it again")
print(f"day={DAY}  bucket={BUCKET}  overwrite={OVERWRITE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate the day and upload to S3 raw/

# COMMAND ----------

client = s3_client(dbutils, SCOPE, AWS["region"])
with tempfile.TemporaryDirectory() as tmp:
    zip_path, _, files = build_delivery(DAY, Path(tmp) / "out")
    with zipfile.ZipFile(zip_path) as zf:
        keys = sorted(n for n in zf.namelist() if not n.endswith("/"))      # raw/<system>/<object>.<ext>
        zf.extractall(os.path.join(tmp, "files"))
    waiting = waiting_in_s3(client, BUCKET, keys)
    if waiting and not OVERWRITE:
        raise RuntimeError("Not uploaded - files of an earlier delivery are still waiting in S3 raw/: "
                           f"{waiting}. Run get_increment_stage first (or set overwrite = true).")
    upload_files(client, BUCKET, os.path.join(tmp, "files"), keys)

delivery_date = files["path"].str.split("/").str[1].iloc[0]           # deliveries/<YYYY-MM-DD>/raw/...
rows = int(files["rows"].sum()) if "rows" in files.columns else None
spark.sql(f"DELETE FROM {LOG} WHERE day = {DAY}")
spark.createDataFrame([(DAY, delivery_date, len(keys), rows, keys)],
                      "day INT, delivery_date STRING, files INT, rows BIGINT, s3_keys ARRAY<STRING>") \
    .selectExpr("day", "CAST(delivery_date AS DATE) AS delivery_date", "files", "rows AS `rows`", "s3_keys",
                "current_timestamp() AS delivered_at") \
    .write.mode("append").saveAsTable(LOG)

for k in keys:
    print(f"uploaded  s3://{BUCKET}/{k}")
cols = [c for c in ("entity", "rows", "inserts", "updates", "deletes") if c in files.columns]
display(files[cols])
print(f"Day {DAY} ({delivery_date}): {len(keys)} file(s) in s3://{BUCKET}/raw/. Next: run notebooks/stage/get_increment_stage")
