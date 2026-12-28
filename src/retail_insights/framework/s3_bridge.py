# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""S3 bucket <-> landing volume, from Databricks (boto3, AWS key read from a Databricks secret scope).

The S3 bucket is the system of record for the source files. Free Edition cannot read S3 through an external
location, so every delivery is written to both places and the pipeline's moves are applied back to S3:

    raw/<system>/<object>.<ext>          put_delivery_s3   upload_files() + copy_to_volume()   new deliveries
    archive/<system>/YYYY/MM/DD/<file>   volume -> S3      mirror_moves()                      loaded files
    error/<system>/YYYY/MM/DD/<file>     volume -> S3      mirror_moves()                      rejected files

mirror_moves() runs as the last task of stage_load (notebooks/landing/sync_s3_archive), right after the stage
notebooks archived the files in the volume, and again at the start of put_delivery_s3 as a safety net.

Credentials: an IAM access key limited to the bucket, stored once in the Databricks secret scope
(default ``aws``: keys ``access_key_id`` and ``secret_access_key``) by notebooks/landing/setup_aws_secret.
The key is read with dbutils.secrets.get at run time; it is never printed, logged or written to a file.
"""

from __future__ import annotations

import os
import re
import shutil
from typing import Any

ACCESS_KEY_ID = "access_key_id"
SECRET_ACCESS_KEY = "secret_access_key"
AREAS = ("raw", "archive", "error")
SUFFIX = re.compile(r"_\d{6}(_\d+)?(?=\.[^.]+$)")        # time suffix added on a name clash


# ---------------------------------------------------------------------------- planning (pure)
def raw_key_for(moved_key: str) -> str | None:
    """archive|error/<system>/YYYY/MM/DD/<file> -> raw/<system>/<file without time suffix>."""
    parts = moved_key.split("/")
    if len(parts) < 6 or parts[0] not in ("archive", "error"):
        return None
    system, name = parts[1], SUFFIX.sub("", parts[-1])
    return f"raw/{name}" if system == "_root" else f"raw/{system}/{name}"


def plan_mirror(volume_moved: dict[str, int], s3_all: dict[str, int]) -> tuple[list[tuple[str, str]], list[str]]:
    """For volume archive/error files that S3 does not have yet:

    moves  = [(raw_key, moved_key)] where the same file (same size) still waits in S3 raw/ -> move it in S3
    copies = [moved_key] where it does not -> upload the volume's copy, S3 raw/ untouched
    """
    moves, copies, used = [], [], set()
    for key, size in sorted(volume_moved.items()):
        if key in s3_all:
            continue
        raw = raw_key_for(key)
        if raw and raw in s3_all and raw not in used and s3_all[raw] == size:
            moves.append((raw, key))
            used.add(raw)
        else:
            copies.append(key)
    return moves, copies


def stuck_in_s3_raw(s3_raw: dict[str, int], volume_raw: dict[str, int], volume_archive: dict[str, int]) -> list[str]:
    """S3 raw/ keys that are already loaded but were not moved: not waiting in the volume raw/, and a file of the same
    name sits in the volume archive/ (mirror_moves skipped them because the sizes differ)."""
    archived = {os.path.basename(SUFFIX.sub("", k)) for k in volume_archive}
    return sorted(k for k in s3_raw if k not in volume_raw and os.path.basename(k) in archived)


# ---------------------------------------------------------------------------- clients and listings
def has_s3_secret(dbutils: Any, scope: str) -> bool:
    """True when the secret scope holds both keys (nothing is read)."""
    try:
        keys = {s.key for s in dbutils.secrets.list(scope)}
    except Exception:  # noqa: BLE001 - scope missing or not readable
        return False
    return {ACCESS_KEY_ID, SECRET_ACCESS_KEY} <= keys


def s3_client(dbutils: Any, scope: str = "aws", region: str = "us-east-2"):
    import boto3

    return boto3.client("s3", region_name=region,
                        aws_access_key_id=dbutils.secrets.get(scope, ACCESS_KEY_ID),
                        aws_secret_access_key=dbutils.secrets.get(scope, SECRET_ACCESS_KEY))


def s3_list(client: Any, bucket: str, prefix: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            if not o["Key"].endswith("/"):
                out[o["Key"]] = int(o["Size"])
    return out


def volume_list(root: str, area: str) -> dict[str, int]:
    """Files under <root>/<area>/ -> {area/...: size} (folders whose name starts with _ are skipped)."""
    base, out = os.path.join(root.rstrip("/"), area), {}
    for dirpath, dirs, files in os.walk(base):
        dirs[:] = [d for d in dirs if not d.startswith("_")]
        for f in files:
            full = os.path.join(dirpath, f)
            out[os.path.relpath(full, root).replace(os.sep, "/")] = os.path.getsize(full)
    return out


# ---------------------------------------------------------------------------- actions
def mirror_moves(client: Any, bucket: str, root: str, dry_run: bool = False) -> tuple[list[tuple[str, str]], list[str]]:
    """Apply the pipeline's raw/ -> archive|error/ moves of the volume to S3."""
    moved = {**volume_list(root, "archive"), **volume_list(root, "error")}
    s3_all: dict[str, int] = {}
    for area in AREAS:
        s3_all.update(s3_list(client, bucket, f"{area}/"))
    moves, copies = plan_mirror(moved, s3_all)
    if not dry_run:
        for raw, dest in moves:
            client.copy_object(Bucket=bucket, Key=dest, CopySource={"Bucket": bucket, "Key": raw})
            client.delete_object(Bucket=bucket, Key=raw)
        for dest in copies:
            client.upload_file(os.path.join(root, dest), bucket, dest)
    return moves, copies


def waiting_in_s3(client: Any, bucket: str, keys: list[str]) -> list[str]:
    """Keys that already exist in S3 (e.g. an earlier delivery not loaded yet)."""
    existing = s3_list(client, bucket, "raw/")
    return [k for k in keys if k in existing]


def upload_files(client: Any, bucket: str, local_root: str, keys: list[str]) -> None:
    """Upload <local_root>/<key> to s3://<bucket>/<key> for every key."""
    for key in keys:
        client.upload_file(os.path.join(local_root, key), bucket, key)


def waiting_in_volume(root: str, keys: list[str]) -> list[str]:
    """Keys that already exist in the volume (an earlier delivery not loaded yet)."""
    return [k for k in keys if os.path.exists(os.path.join(root, k))]


def copy_to_volume(local_root: str, root: str, keys: list[str]) -> list[str]:
    """Copy <local_root>/<key> to <volume root>/<key> (raw/<system>/<object>.<ext>); returns the volume paths."""
    written = []
    for key in keys:
        dest = os.path.join(root.rstrip("/"), key)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        shutil.copyfile(os.path.join(local_root, key), dest)
        written.append(dest)
    return written
