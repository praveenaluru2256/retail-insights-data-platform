"""Tests for the source data generator (small volumes, fast)."""

from __future__ import annotations

import re
from dataclasses import replace
from pathlib import Path

import pandas as pd
import pytest

from data_generator.generate import generate
from data_generator.settings import ENTITY_KEYS, GeneratorSettings

SMALL = GeneratorSettings(
    n_customers=200, n_products=60, n_stores=6, n_suppliers=10, n_promotions=8,
    n_history_orders=800, incremental_days=7,
)
NAME = re.compile(r"^(?P<entity>[a-z_]+)_(?P<d>\d{8})\.(csv|json|parquet)$")


def read(path: Path) -> pd.DataFrame:
    if path.suffix == ".csv":
        return pd.read_csv(path, dtype=str)
    if path.suffix == ".json":
        return pd.read_json(path, lines=True, dtype=False)
    return pd.read_parquet(path)


@pytest.fixture(scope="module")
def out(tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("gen")
    generate(SMALL, root)
    return root


def test_every_entity_has_a_baseline_delivery_in_the_incremental_folder(out):
    for entity in ENTITY_KEYS:
        files = list((out / "raw/retail_pos" / entity / "load_type=incremental" / "load_date=2025-12-31").glob("*"))
        assert len(files) == 1, entity
        assert read(files[0]).shape[0] > 0
    assert not list((out / "raw").rglob("load_type=full"))          # no full folders any more


def test_valid_files_follow_naming_convention(out):
    bad = set(pd.read_csv(out / "_metadata/bad_files.csv")["path"])
    for p in (out / "raw").rglob("*.*"):
        rel = p.relative_to(out).as_posix()
        if rel in bad:
            continue
        m = NAME.match(p.name)
        assert m, rel
        assert m["entity"] == p.parts[-4], rel
        assert m["d"] == p.parent.name.split("=")[1].replace("-", ""), rel


def test_bad_files_are_created_and_documented(out):
    bad = pd.read_csv(out / "_metadata/bad_files.csv")
    assert set(bad["failed_check"]) == {2, 3, 4, 7, 8}
    for rel in bad["path"]:
        assert (out / rel).exists()


def test_incremental_files_have_valid_cdc_ops(out):
    for p in (out / "raw").rglob("load_type=incremental/*/*"):
        if not NAME.match(p.name) or p.stat().st_size == 0 or p.suffix != f".{SMALL.formats[p.parts[-4]]}":
            continue
        df = read(p)
        if "load_date=2025-12-31" in p.as_posix():                   # baseline: every row, no CDC columns
            assert "cdc_op" not in df.columns, p
            continue
        assert set(df["cdc_op"]) <= {"I", "U", "D"}, p


def test_orders_reference_existing_customers_and_stores(out):
    base = out / "raw/retail_pos"
    baseline = "load_type=incremental/load_date=2025-12-31"
    orders = read(next((base / "orders" / baseline).rglob("*.parquet")))
    customers = read(next((base / "customers" / baseline).rglob("*.csv")))
    stores = read(next((base / "stores" / baseline).rglob("*.csv")))
    assert orders["customer_id"].dropna().isin(customers["customer_id"]).all()
    assert orders["store_id"].isin(stores["store_id"]).all()


def test_generation_is_deterministic(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    small = replace(SMALL, n_history_orders=200, incremental_days=2)
    generate(small, a)
    generate(small, b)
    fa = pd.read_csv(a / "_metadata/files.csv")
    fb = pd.read_csv(b / "_metadata/files.csv")
    pd.testing.assert_frame_equal(fa.drop(columns="bytes"), fb.drop(columns="bytes"))
