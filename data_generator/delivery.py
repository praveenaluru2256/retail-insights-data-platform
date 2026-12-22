"""Build a single day's delivery (new incremental files) as a zip, consistent with the history.

The generator simulates day after day from one seed, so generating N incremental days reproduces
days 1..N-1 byte for byte and adds day N. This module keeps only day N's files:

    python -m data_generator.delivery --day 8 --output-dir ./deliveries
    -> deliveries/retail_pos_delivery_20260108.zip     raw/retail_pos/<entity>/load_type=incremental/load_date=2026-01-08/...
    -> deliveries/retail_pos_delivery_20260108.csv     expected rows / inserts / updates / deletes per file

Upload the zip to S3 (CloudShell) and to the landing volume's _uploads/ folder, then run
notebooks/landing/01_extract_landing_zip.py with zip_path pointing at it.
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


def build_delivery(day: int, output_dir: Path, seed: int = 42) -> tuple[Path, Path, pd.DataFrame]:
    if day < 1:
        raise ValueError("day must be >= 1 (day 1 = the day after history_end)")
    settings = GeneratorSettings(seed=seed, incremental_days=day)
    load_date = settings.history_end + timedelta(days=day)
    stamp = load_date.strftime("%Y%m%d")
    output_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        generate(settings, root)
        manifest = pd.read_csv(root / "_metadata" / "files.csv")
        bad = pd.read_csv(root / "_metadata" / "bad_files.csv")
        day_files = manifest[manifest["path"].str.contains(f"load_date={load_date.isoformat()}/")
                             & ~manifest["path"].isin(bad["path"])].reset_index(drop=True)
        if day_files.empty:
            raise RuntimeError(f"No files generated for load_date={load_date}")

        zip_path = output_dir / f"retail_pos_delivery_{stamp}.zip"
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for rel in day_files["path"]:
                zf.write(root / rel, rel)
        csv_path = output_dir / f"retail_pos_delivery_{stamp}.csv"
        day_files.to_csv(csv_path, index=False)
    return zip_path, csv_path, day_files


def main() -> None:
    ap = argparse.ArgumentParser(description="Build one day's incremental delivery zip")
    ap.add_argument("--day", type=int, required=True, help="Incremental day number (8 = 2026-01-08)")
    ap.add_argument("--output-dir", type=Path, default=Path("deliveries"))
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    zip_path, csv_path, files = build_delivery(args.day, args.output_dir, args.seed)
    print(f"wrote {zip_path} ({len(files)} files) and {csv_path}")
    cols = [c for c in ("entity", "rows", "inserts", "updates", "deletes") if c in files.columns]
    print(files[cols].to_string(index=False))


if __name__ == "__main__":
    main()
