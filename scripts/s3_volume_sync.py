#!/usr/bin/env python3
"""Keep the Databricks landing volume a file-for-file mirror of the S3 bucket (run in AWS CloudShell).

The S3 bucket is the source of the pipeline. Databricks Free Edition cannot read S3 through an external
location, so this script copies the bucket's layout into the Unity Catalog volume and applies the
pipeline's file moves back to S3:

    raw/<system>/<object>.<ext>                   incoming files            S3 -> volume   (push)
    archive/<system>/YYYY/MM/DD/<file>            loaded by get_increment_stage volume -> S3   (mirror: aws s3 mv)
    error/<system>/YYYY/MM/DD/<file>              rejected by file checks   volume -> S3   (mirror: aws s3 mv)

Commands
    status   counts per area in S3 and in the volume, and what push / mirror would do
    push     copy new or changed files from S3 raw/ to the volume raw/ (Databricks Files API)
    mirror   for every file the pipeline moved to archive/ or error/ in the volume, move the same file in S3
    sync     mirror, then push (the normal daily step: run it after a pipeline run and before the next one)

Usage (CloudShell, from the repo folder or with the file uploaded):
    python3 s3_volume_sync.py sync
    python3 s3_volume_sync.py push --dry-run

Credentials: the AWS side uses CloudShell's own login (aws CLI). The Databricks side needs a personal
access token, read from DATABRICKS_TOKEN or typed at a hidden prompt. It is never printed or stored.
Only the Python standard library and the aws CLI are used.
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import re
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_HOST = "https://dbc-7492f17b-ffbf.cloud.databricks.com"
DEFAULT_BUCKET = "praveen-retail-insights-raw-400399"
DEFAULT_VOLUME = "/Volumes/retail_insights/landing/raw_files"
AREAS = ("raw", "archive", "error")
SUFFIX = re.compile(r"_\d{6}(_\d+)?(?=\.[^.]+$)")        # time suffix added on a name clash


# ---------------------------------------------------------------------------- helpers (pure)
def raw_key_for(moved_key: str) -> str | None:
    """archive|error/<system>/YYYY/MM/DD/<file> -> raw/<system>/<file without time suffix>."""
    parts = moved_key.split("/")
    if len(parts) < 6 or parts[0] not in ("archive", "error"):
        return None
    system, name = parts[1], parts[-1]
    name = SUFFIX.sub("", name)
    return f"raw/{name}" if system == "_root" else f"raw/{system}/{name}"


def plan_push(s3_raw: dict[str, int], volume_raw: dict[str, int]) -> list[str]:
    """S3 raw keys to copy: missing in the volume or a different size."""
    return sorted(k for k, size in s3_raw.items() if volume_raw.get(k) != size)


def plan_mirror(volume_moved: dict[str, int], s3_all: dict[str, int]) -> tuple[list[tuple[str, str]], list[str]]:
    """For volume archive/error files that S3 does not have yet:

    moves  = [(raw_key, moved_key)] where the same file (same size) still waits in S3 raw/ -> aws s3 mv
    copies = [moved_key] where it does not (e.g. a newer delivery already replaced it in S3 raw/) ->
             copy the file from the volume to S3, leaving S3 raw/ untouched
    """
    moves, copies = [], []
    used: set[str] = set()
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


# ---------------------------------------------------------------------------- S3 (aws CLI)
def aws(*args: str, capture: bool = True) -> str:
    out = subprocess.run(["aws", *args], check=True, capture_output=capture, text=True)
    return out.stdout if capture else ""


def s3_list(bucket: str, prefix: str) -> dict[str, int]:
    raw = aws("s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix, "--output", "json")
    data = json.loads(raw) if raw.strip() else {}
    return {o["Key"]: o["Size"] for o in data.get("Contents", []) if not o["Key"].endswith("/")}


# ---------------------------------------------------------------------------- Databricks Files API
class Volume:
    def __init__(self, host: str, token: str, root: str):
        self.host, self.token, self.root = host.rstrip("/"), token, root.rstrip("/")

    def _req(self, method: str, api_path: str, data: bytes | None = None, query: dict | None = None):
        url = f"{self.host}{api_path}"
        if query:
            url += "?" + urllib.parse.urlencode(query)
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Authorization", f"Bearer {self.token}")
        if data is not None:
            req.add_header("Content-Type", "application/octet-stream")
        return urllib.request.urlopen(req, timeout=300)

    def list(self, area: str) -> dict[str, int]:
        """All files under <root>/<area>/ -> {relative key: size}."""
        found: dict[str, int] = {}
        stack = [f"{self.root}/{area}"]
        while stack:
            path, token = stack.pop(), None
            while True:
                q = {"page_token": token} if token else None
                try:
                    with self._req("GET", "/api/2.0/fs/directories" + urllib.parse.quote(path), query=q) as r:
                        body = json.loads(r.read() or b"{}")
                except urllib.error.HTTPError as e:
                    if e.code == 404:
                        break
                    raise
                for c in body.get("contents", []):
                    if c.get("is_directory"):
                        stack.append(c["path"].rstrip("/"))
                    else:
                        found[c["path"][len(self.root) + 1:]] = int(c.get("file_size", 0))
                token = body.get("next_page_token")
                if not token:
                    break
        return found

    def download(self, key: str, local_file: str) -> None:
        with self._req("GET", "/api/2.0/fs/files" + urllib.parse.quote(f"{self.root}/{key}")) as r, \
                open(local_file, "wb") as fh:
            while chunk := r.read(1 << 20):
                fh.write(chunk)

    def upload(self, key: str, local_file: str) -> None:
        parent = f"{self.root}/{key}".rsplit("/", 1)[0]
        self._req("PUT", "/api/2.0/fs/directories" + urllib.parse.quote(parent)).close()
        with open(local_file, "rb") as fh:
            self._req("PUT", "/api/2.0/fs/files" + urllib.parse.quote(f"{self.root}/{key}"),
                      data=fh.read(), query={"overwrite": "true"}).close()


# ---------------------------------------------------------------------------- commands
def do_mirror(vol: Volume, bucket: str, dry: bool) -> int:
    moved = {**vol.list("archive"), **vol.list("error")}
    s3_all = {}
    for area in AREAS:
        s3_all.update(s3_list(bucket, f"{area}/"))
    moves, copies = plan_mirror(moved, s3_all)
    for raw, dest in moves:
        print(f"{'WOULD MOVE' if dry else 'mv'}  s3://{bucket}/{raw} -> {dest}")
        if not dry:
            aws("s3", "mv", "--only-show-errors", f"s3://{bucket}/{raw}", f"s3://{bucket}/{dest}", capture=False)
    with tempfile.TemporaryDirectory() as tmp:
        for dest in copies:
            print(f"{'WOULD COPY' if dry else 'copy'}  {vol.root}/{dest} -> s3://{bucket}/{dest}  (not in S3 raw/ any more)")
            if not dry:
                local = os.path.join(tmp, "f")
                vol.download(dest, local)
                aws("s3", "cp", "--only-show-errors", local, f"s3://{bucket}/{dest}", capture=False)
    print(f"mirror: {len(moves)} moved and {len(copies)} copied to S3" + (" (dry run)" if dry else ""))
    return len(moves) + len(copies)


def do_push(vol: Volume, bucket: str, dry: bool) -> int:
    todo = plan_push(s3_list(bucket, "raw/"), vol.list("raw"))
    with tempfile.TemporaryDirectory() as tmp:
        for key in todo:
            print(f"{'WOULD COPY' if dry else 'copy'}  s3://{bucket}/{key} -> {vol.root}/{key}")
            if not dry:
                local = os.path.join(tmp, "f")
                aws("s3", "cp", "--only-show-errors", f"s3://{bucket}/{key}", local, capture=False)
                vol.upload(key, local)
    print(f"push: {len(todo)} file(s) {'to copy' if dry else 'copied'} to the volume")
    return len(todo)


def do_status(vol: Volume, bucket: str) -> None:
    for area in AREAS:
        print(f"{area:<8} S3={len(s3_list(bucket, area + '/')):>4}  volume={len(vol.list(area)):>4}")
    do_mirror(vol, bucket, dry=True)
    do_push(vol, bucket, dry=True)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("command", choices=["status", "push", "mirror", "sync"])
    ap.add_argument("--bucket", default=DEFAULT_BUCKET)
    ap.add_argument("--host", default=os.environ.get("DATABRICKS_HOST", DEFAULT_HOST))
    ap.add_argument("--volume", default=DEFAULT_VOLUME)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    token = os.environ.get("DATABRICKS_TOKEN") or getpass.getpass("Databricks personal access token (hidden): ")
    if not token:
        sys.exit("No token given")
    vol = Volume(args.host, token.strip(), args.volume)
    if args.command == "status":
        do_status(vol, args.bucket)
    elif args.command == "push":
        do_push(vol, args.bucket, args.dry_run)
    elif args.command == "mirror":
        do_mirror(vol, args.bucket, args.dry_run)
    else:
        do_mirror(vol, args.bucket, args.dry_run)
        do_push(vol, args.bucket, args.dry_run)


if __name__ == "__main__":
    main()
