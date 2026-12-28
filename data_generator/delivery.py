# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Build a single day's delivery (new incremental files), consistent with the history.

The generator simulates day after day from one seed, so generating N incremental days reproduces
days 1..N-1 byte for byte and adds day N. This module keeps only day N's valid files.

Files are delivered in the source layout (data_generator/source_layout.py): the stage table's business columns,
UPPER CASE, no LH / CDC columns, deleted records flagged IS_DELETED = true, named <object>_<YYYYMMDD>.<ext>.

In Databricks, notebooks/landing/put_delivery_s3 calls build_delivery() and uploads the files to
s3://<bucket>/raw/<system>/<object>_<YYYYMMDD>.<ext> and the landing volume. Locally it builds the day as a zip:

    python -m data_generator.delivery --day 8 --output-dir ./deliveries
    -> deliveries/retail_pos_delivery_20260108.zip     raw/<system>/<object>_20260108.<ext>
    -> deliveries/retail_pos_delivery_20260108.csv     rows / inserts / updates per file

Day 0 = the baseline delivery (2025-12-31); day 9 = 2026-01-09.
"""

from __future__ import annotations

import argparse
import shutil
import tempfile
import zipfile
from datetime import timedelta
from pathlib import Path

import pandas as pd

from .generate import generate
from .settings import GeneratorSettings
from .source_layout import convert_file, dated_name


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
        paths, rows, deleted_rows = [], [], []
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for f in day_files.itertuples():
                name = f"raw/{f.system}/{dated_name(f.entity, f.format, stamp)}"   # raw/<system>/<object>_<YYYYMMDD>.<ext>
                out = root / "source" / name
                n, deleted = convert_file(root / f.path, out, f.format)        # = stage business columns
                zf.write(out, name)
                paths.append(f"{prefix}{name}")
                rows.append(n)
                deleted_rows.append(deleted)
        day_files = day_files.assign(path=paths, rows=rows, deleted_records=deleted_rows).drop(columns=["deletes", "bytes"])
        csv_path = output_dir / f"retail_pos_delivery_{stamp}.csv"
        day_files.to_csv(csv_path, index=False)
    return zip_path, csv_path, day_files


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
    ap = argparse.ArgumentParser(description="Build one day's incremental delivery zip")
    ap.add_argument("--day", type=int, required=True, help="Delivery day (0 = baseline 2025-12-31, 9 = 2026-01-09)")
    ap.add_argument("--output-dir", type=Path, default=Path("deliveries"))
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    zip_path, csv_path, files = build_delivery(args.day, args.output_dir, args.seed)
    print(f"wrote {zip_path} ({len(files)} files) and {csv_path}")
    cols = [c for c in ("entity", "rows", "inserts", "updates", "deletes") if c in files.columns]
    print(files[cols].to_string(index=False))

if __name__ == "__main__":
    main()
