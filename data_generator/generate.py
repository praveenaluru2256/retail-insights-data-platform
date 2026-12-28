# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Generate the Retail Insights source dataset.

Usage (from the repository root):
    python -m data_generator.generate --output-dir ./data --zip

Output:
    <output-dir>/deliveries/2025-12-31/raw/<system>/<entity>.<ext>   baseline delivery (all rows)
    <output-dir>/deliveries/2026-01-0N/raw/<system>/<entity>.<ext>   daily incremental (CDC) deliveries
    Each deliveries/<date>/raw/ folder matches the bucket's raw/ layout, e.g.
    raw/salesforce/customers.csv, raw/oracle_xstore/orders.parquet.
    <output-dir>/_metadata/files.csv           one row per generated file (rows, op counts, bytes)
    <output-dir>/_metadata/row_issues.csv      dirty rows injected on purpose (for Silver DQ)
    <output-dir>/_metadata/bad_files.csv       files that the file checks must route to error/
    <output-dir>/retail_pos_deliveries.zip     deliveries/ folder zipped (with --zip)
"""

from __future__ import annotations

import argparse
import logging
import shutil
import zipfile
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from . import entities as ent
from .cdc import IncrementalSimulator
from .quality import inject_row_issues, write_bad_files
from .settings import CDC_OP_COLUMN, GeneratorSettings
from .writer import landing_path, write_frame

log = logging.getLogger("data_generator")

ENTITY_ORDER = ["suppliers", "products", "stores", "customers", "promotions",
                "orders", "order_items", "payments", "returns", "inventory"]


def build_history(rng: np.random.Generator, s: GeneratorSettings) -> tuple[dict[str, pd.DataFrame], np.ndarray]:
    log.info("Generating master data")
    suppliers = ent.gen_suppliers(rng, s)
    products = ent.gen_products(rng, s, suppliers)
    stores = ent.gen_stores(rng, s)
    customers = ent.gen_customers(rng, s)
    promotions = ent.gen_promotions(rng, s)
    log.info("Generating %s historical orders", f"{s.n_history_orders:,}")
    orders, items, payments, product_p = ent.gen_history_transactions(rng, s, customers, stores, products, promotions)
    returns = ent.gen_history_returns(rng, s, orders, items)
    inventory = ent.gen_inventory(rng, s, stores, products)
    state = dict(suppliers=suppliers, products=products, stores=stores, customers=customers,
                 promotions=promotions, orders=orders, order_items=items, payments=payments,
                 returns=returns, inventory=inventory)
    return state, product_p


def _record(files: list[dict], root: Path, path: Path, entity: str, load_type: str, df: pd.DataFrame) -> None:
    ops = df[CDC_OP_COLUMN].value_counts().to_dict() if CDC_OP_COLUMN in df else {}
    files.append({
        "path": str(path.relative_to(root)).replace("\\", "/"), "entity": entity, "load_type": load_type,
        "load_date": path.parents[2].name, "system": path.parent.name, "format": path.suffix[1:], "rows": len(df),
        "inserts": ops.get("I", 0), "updates": ops.get("U", 0), "deletes": ops.get("D", 0),
        "bytes": path.stat().st_size,
    })


def generate(s: GeneratorSettings, out: Path) -> dict[str, pd.DataFrame]:
    rng = np.random.default_rng(s.seed)
    if (out / "deliveries").exists():
        shutil.rmtree(out / "deliveries")
    (out / "_metadata").mkdir(parents=True, exist_ok=True)

    files: list[dict] = []
    issues: list[dict] = []
    incremental_paths: dict[tuple[str, str], Path] = {}

    # ---- 1. Baseline delivery (all rows as of history_end, no CDC columns) - the first incremental file
    state, product_p = build_history(rng, s)
    for entity in ENTITY_ORDER:
        df = state[entity]
        if s.inject_row_issues:
            df, found = inject_row_issues(entity, df, rng, "incremental", f"{s.history_end:%Y-%m-%d}", baseline=True)
            issues += [i.as_dict() for i in found]
        path = write_frame(df, landing_path(out, entity, "incremental", s.history_end, s.formats[entity]),
                           s.formats[entity])
        _record(files, out, path, entity, "incremental", df)
    log.info("Wrote baseline delivery for %d entities", len(ENTITY_ORDER))

    # ---- 2. Daily incremental CDC files
    sim = IncrementalSimulator(rng, s, state, product_p)
    for i in range(s.incremental_days):
        day = s.history_end + timedelta(days=i + 1)
        changes = sim.simulate_day(day, i)
        for entity in ENTITY_ORDER:
            df = changes.get(entity, pd.DataFrame())
            if df.empty:
                continue  # source sends no file when nothing changed
            if s.inject_row_issues and i == 2:
                df, found = inject_row_issues(entity, df, rng, "incremental", f"{day:%Y-%m-%d}")
                issues += [x.as_dict() for x in found]
            path = write_frame(df, landing_path(out, entity, "incremental", day, s.formats[entity]), s.formats[entity])
            incremental_paths[(entity, f"{day:%Y-%m-%d}")] = path
            _record(files, out, path, entity, "incremental", df)
        log.info("Wrote incremental files for %s", day)

    # ---- 3. File-level failures that Bronze must route to error/
    bad = write_bad_files(out, incremental_paths) if s.inject_bad_files else []

    pd.DataFrame(files).to_csv(out / "_metadata" / "files.csv", index=False)
    pd.DataFrame(issues).to_csv(out / "_metadata" / "row_issues.csv", index=False)
    pd.DataFrame(bad, columns=["path", "failed_check", "reason"]).to_csv(out / "_metadata" / "bad_files.csv", index=False)
    return sim.state


def make_zip(out: Path) -> Path:
    zip_path = out / "retail_pos_deliveries.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for p in sorted((out / "deliveries").rglob("*")):
            if p.is_file():
                zf.write(p, p.relative_to(out).as_posix())
    return zip_path


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Generate Retail Insights source data")
    parser.add_argument("--output-dir", default="data", type=Path)
    parser.add_argument("--seed", default=42, type=int)
    parser.add_argument("--incremental-days", default=7, type=int)
    parser.add_argument("--no-row-issues", action="store_true", help="do not inject dirty rows")
    parser.add_argument("--no-bad-files", action="store_true", help="do not create file-level failures")
    parser.add_argument("--zip", action="store_true", help="also create retail_pos_deliveries.zip")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    s = GeneratorSettings(seed=args.seed, incremental_days=args.incremental_days,
                          inject_row_issues=not args.no_row_issues, inject_bad_files=not args.no_bad_files)
    generate(s, args.output_dir)
    if args.zip:
        log.info("Created %s", make_zip(args.output_dir))
    log.info("Done. See %s/_metadata/ for the file inventory and injected issues.", args.output_dir)


if __name__ == "__main__":
    main()
