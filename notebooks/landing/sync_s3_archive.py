# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # sync_s3_archive – apply the stage load's archive / error moves to S3
# MAGIC
# MAGIC Last task of `stage_load` (runs after all 10 stage tasks, also when one of them failed). The stage notebooks
# MAGIC read and archive files in the landing **volume** only; this task brings S3 in step right away, so S3 `raw/`
# MAGIC holds only deliveries that are not loaded yet:
# MAGIC
# MAGIC ```
# MAGIC volume archive/<system>/YYYY/MM/DD/<file>  ->  S3: move raw/<system>/<file> to the same archive/ path
# MAGIC volume error/<system>/YYYY/MM/DD/<file>    ->  S3: move raw/<system>/<file> to the same error/ path
# MAGIC ```
# MAGIC
# MAGIC * A file is moved in S3 only when the same file (same size) waits in S3 `raw/`; otherwise the volume's copy is
# MAGIC   uploaded and S3 `raw/` is left alone (`s3_bridge.plan_mirror`). Nothing is deleted that is not copied first.
# MAGIC * Safe to run any number of times: files S3 already has are skipped. `put_delivery_s3` runs the same sync first,
# MAGIC   as a safety net.
# MAGIC * Prints the files still waiting in S3 `raw/` and fails if one of them is already loaded (in the volume
# MAGIC   `archive/`), so a stuck file is never silent.
# MAGIC * Needs the AWS key in the secret scope `aws` (one-time: `setup_aws_secret`).

# MAGIC
# MAGIC <sub>© 2026 Praveen Aluru · All rights reserved · view only, see LICENSE</sub>
# COMMAND ----------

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
for _m in [m for m in sys.modules if m.split(".")[0] == "retail_insights"]:   # pick up a fresh Git pull
    del sys.modules[_m]

import yaml  # noqa: E402

from retail_insights.framework import FrameworkConfig  # noqa: E402
from retail_insights.framework.s3_bridge import (  # noqa: E402
    has_s3_secret, mirror_moves, s3_client, s3_list, stuck_in_s3_raw, volume_list,
)

CONFIG_PATH = os.path.join(REPO_ROOT, "config", "environments", "dev.yaml")
cfg = FrameworkConfig.from_yaml(CONFIG_PATH)
with open(CONFIG_PATH) as fh:
    AWS = yaml.safe_load(fh)["aws"]
SCOPE, BUCKET = AWS.get("secret_scope", "aws"), AWS["bucket"]
assert has_s3_secret(dbutils, SCOPE), f"No AWS key in secret scope '{SCOPE}' - run notebooks/landing/setup_aws_secret once"

client = s3_client(dbutils, SCOPE, AWS["region"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Move the loaded / rejected files in S3

# COMMAND ----------

moves, copies = mirror_moves(client, BUCKET, cfg.landing_root)
for raw, dest in moves:
    print(f"S3 moved   {raw} -> {dest}")
for dest in copies:
    print(f"S3 copied  {dest}")
print(f"S3 in step with the volume: {len(moves)} moved, {len(copies)} copied")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What is still waiting in S3 raw/

# COMMAND ----------

waiting = s3_list(client, BUCKET, "raw/")
in_volume_raw = volume_list(cfg.landing_root, "raw")
stuck = stuck_in_s3_raw(waiting, in_volume_raw, volume_list(cfg.landing_root, "archive"))
for key in sorted(waiting):
    note = "waiting in the volume too (not loaded yet)" if key in in_volume_raw else "only in S3"
    print(f"S3 raw/    {key}  ({note})")
print(f"{len(waiting)} file(s) waiting in s3://{BUCKET}/raw/")
if stuck:
    raise RuntimeError("Loaded files still in S3 raw/ (same name in the volume archive/, different size - "
                       f"check them by hand): {stuck}")
