"""Build a single day's delivery (new incremental files), consistent with the history.

The generator simulates day after day from one seed, so generating N incremental days reproduces
days 1..N-1 byte for byte and adds day N. This module keeps only day N's valid files.

Straight into the S3 bucket (run in AWS CloudShell, which is already signed in to AWS):

    python3 -m data_generator.delivery --day 9 --to-s3
    -> s3://<bucket>/raw/<system>/<object>.<ext>      e.g. raw/salesforce/customers.csv
       (bucket = aws.bucket in config/environments/dev.yaml, or --bucket)

Or as a zip (to carry the files somewhere by hand):

    python -m data_generator.delivery --day 8 --output-dir ./deliveries
    -> deliveries/retail_pos_delivery_20260108.zip     raw/<system>/<object>.<ext>
    -> deliveries/retail_pos_delivery_20260108.csv     expected rows / inserts / updates / deletes per file

Databricks gets the files from S3 through scripts/s3_volume_sync.py (sync) - never from the zip.
Day 0 = the baseline delivery (2025-12-31); day 9 = 2026-01-09.
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import tempfile
import zipfile
from datetime import timedelta
from pathlib import Path

import pandas as pd

from .generate import generate
from .settings import GeneratorSettings


def build_delivery(day: int, output_dir: Path, seed: int = 42) -> tuple[Path, Path, pd.DataFrame]:
    if day < 0:
        raise ValueError("day must be >= 0 (0 = baseline, 1 = the day after history_end)")
    settings = GeneratorSettings(seed=seed, incremental_days=max(day, 1))
    load_date = settings.history_end + timedelta(days=day)
    stamp = load_date.strftime("%Y%m%d")
    output_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        generate(settings, root)
        manifest = pd.read_csv(root / "_metadata" / "files.csv")
        bad = pd.read_csv(root / "_metadata" / "bad_files.csv")
        prefix = f"deliveries/{load_date.isoformat()}/"
        day_files = manifest[manifest["path"].str.startswith(prefix)
                             & ~manifest["path"].isin(bad["path"])].reset_index(drop=True)
        if day_files.empty:
            raise RuntimeError(f"No files generated for {load_date}")

        zip_path = output_dir / f"retail_pos_delivery_{stamp}.zip"
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for rel in day_files["path"]:
                zf.write(root / rel, rel[len(prefix):])          # raw/<system>/<object>.<ext>
        csv_path = output_dir / f"retail_pos_delivery_{stamp}.csv"
        day_files.to_csv(csv_path, index=False)
    return zip_path, csv_path, day_files


def default_bucket() -> str | None:
    """aws.bucket from config/environments/dev.yaml (None if the file or key is missing)."""
    cfg = Path(__file__).resolve().parents[1] / "config" / "environments" / "dev.yaml"
    if not cfg.is_file():
        return None
    import yaml

    return (yaml.safe_load(cfg.read_text()) or {}).get("aws", {}).get("bucket")


def upload_to_s3(zip_path: Path, bucket: str, dry_run: bool = False, overwrite: bool = False) -> list[str]:
    """Copy the delivery's files to s3://<bucket>/raw/<system>/<object>.<ext> with the AWS CLI.

    A file still waiting in raw/ (an earlier delivery not loaded yet) is never overwritten unless
    overwrite=True: load it first (get_increment_stage + s3_volume_sync.py mirror), then deliver the next day.
    """
    with zipfile.ZipFile(zip_path) as zf:
        keys = sorted(n for n in zf.namelist() if not n.endswith("/"))
        waiting = []
        for key in keys:
            found = subprocess.run(["aws", "s3api", "head-object", "--bucket", bucket, "--key", key],
                                   capture_output=True, text=True)
            if found.returncode == 0:
                waiting.append(key)
        if waiting and not overwrite:
            raise SystemExit("Not uploaded - these files from an earlier delivery are still waiting in raw/:\n  "
                             + "\n  ".join(waiting)
                             + "\nLoad them first (s3_volume_sync.py sync -> get_increment_stage -> s3_volume_sync.py "
                               "mirror), or pass --overwrite to replace them.")
        with tempfile.TemporaryDirectory() as tmp:
            zf.extractall(tmp)
            for key in keys:
                target = f"s3://{bucket}/{key}"
                print(f"{'WOULD UPLOAD' if dry_run else 'upload'}  {key} -> {target}")
                if not dry_run:
                    subprocess.run(["aws", "s3", "cp", "--only-show-errors", str(Path(tmp) / key), target], check=True)
    return keys


def materialise_landing(generator_output: Path, landing_root: Path, include_bad: bool = True) -> Path:
    """Lay the generated deliveries out as already-processed history (tests, DDL generation):

        deliveries/<YYYY-MM-DD>/raw/<system>/<file>  ->  archive/<system>/YYYY/MM/DD/<file>   (valid files)
                                                     ->  error/<system>/YYYY/MM/DD/<file>     (bad files)
    """
    bad = set(pd.read_csv(generator_output / "_metadata" / "bad_files.csv")["path"])
    for f in sorted((generator_output / "deliveries").rglob("*")):
        if not f.is_file():
            continue
        rel = f.relative_to(generator_output).as_posix()            # deliveries/2026-01-02/raw/salesforce/x.csv
        _, day, _, system, name = rel.split("/")
        area = "error" if rel in bad else "archive"
        if area == "error" and not include_bad:
            continue
        dest = landing_root / area / system / day.replace("-", "/") / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(f, dest)
    return landing_root


def main() -> None:
    ap = argparse.ArgumentParser(description="Build one day's incremental delivery (zip, or straight into S3 raw/)")
    ap.add_argument("--day", type=int, required=True, help="Delivery day (0 = baseline 2025-12-31, 9 = 2026-01-09)")
    ap.add_argument("--output-dir", type=Path, default=Path("deliveries"))
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--to-s3", action="store_true", help="upload the files to s3://<bucket>/raw/<system>/ (AWS CLI)")
    ap.add_argument("--bucket", default=None, help="S3 bucket (default: aws.bucket in config/environments/dev.yaml)")
    ap.add_argument("--dry-run", action="store_true", help="with --to-s3: show what would be uploaded")
    ap.add_argument("--overwrite", action="store_true", help="with --to-s3: replace files still waiting in raw/")
    args = ap.parse_args()

    if args.to_s3:
        bucket = args.bucket or default_bucket()
        if not bucket:
            raise SystemExit("No bucket: pass --bucket or set aws.bucket in config/environments/dev.yaml")
        with tempfile.TemporaryDirectory() as tmp:
            zip_path, _, files = build_delivery(args.day, Path(tmp), args.seed)
            keys = upload_to_s3(zip_path, bucket, args.dry_run, args.overwrite)
        print(f"{len(keys)} file(s) {'would be uploaded' if args.dry_run else 'uploaded'} to s3://{bucket}/raw/")
    else:
        zip_path, csv_path, files = build_delivery(args.day, args.output_dir, args.seed)
        print(f"wrote {zip_path} ({len(files)} files) and {csv_path}")
    cols = [c for c in ("entity", "rows", "inserts", "updates", "deletes") if c in files.columns]
    print(files[cols].to_string(index=False))
    if args.to_s3 and not args.dry_run:
        print("Next: python3 s3_volume_sync.py sync  ->  Databricks get_increment_stage  ->  python3 s3_volume_sync.py mirror")


if __name__ == "__main__":
    main()
