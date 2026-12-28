# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # setup_aws_secret – one-time: store the AWS key for S3 in a Databricks secret scope
# MAGIC
# MAGIC `put_delivery_s3` talks to the S3 bucket with an IAM access key that can only use
# MAGIC this bucket. Run this notebook **once** (and again only to replace the key):
# MAGIC
# MAGIC 1. Run the cell below. Two hidden boxes appear: paste the **Access key ID**, press Enter, then the
# MAGIC    **Secret access key**, press Enter. What you type is not shown and is not saved in the notebook.
# MAGIC 2. The key goes into the secret scope `aws` (keys `access_key_id`, `secret_access_key`).
# MAGIC 3. The notebook then lists the bucket to prove the key works.
# MAGIC
# MAGIC Never paste the key into a notebook cell, a widget, a file or Git.

# MAGIC
# MAGIC <sub>© 2026 Praveen Aluru · All rights reserved · view only, see LICENSE</sub>
# COMMAND ----------

import getpass

import yaml

SCOPE = "aws"
from databricks.sdk import WorkspaceClient  # noqa: E402

w = WorkspaceClient()
if SCOPE not in [s.name for s in w.secrets.list_scopes()]:
    w.secrets.create_scope(scope=SCOPE)
    print(f"created secret scope '{SCOPE}'")

access_key_id = getpass.getpass("AWS Access key ID (hidden): ").strip()
secret_access_key = getpass.getpass("AWS Secret access key (hidden): ").strip()
assert access_key_id and secret_access_key, "Both values are required - run the cell again"
w.secrets.put_secret(scope=SCOPE, key="access_key_id", string_value=access_key_id)
w.secrets.put_secret(scope=SCOPE, key="secret_access_key", string_value=secret_access_key)
del access_key_id, secret_access_key
print(f"stored keys in scope '{SCOPE}':", [s.key for s in w.secrets.list_secrets(scope=SCOPE)])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check: the key can see the bucket

# COMMAND ----------

import os  # noqa: E402
import sys  # noqa: E402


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
from retail_insights.framework.s3_bridge import s3_client, s3_list  # noqa: E402

with open(os.path.join(REPO_ROOT, "config", "environments", "dev.yaml")) as fh:
    aws_cfg = yaml.safe_load(fh)["aws"]
client = s3_client(dbutils, SCOPE, aws_cfg["region"])
for area in ("raw", "archive", "error"):
    print(f"s3://{aws_cfg['bucket']}/{area}/  {len(s3_list(client, aws_cfg['bucket'], area + '/'))} files")
print("OK - the key works. Next: notebooks/landing/put_delivery_s3")
