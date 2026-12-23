"""Tests for the source data generator (small volumes, fast)."""

from __future__ import annotations

import re
from dataclasses import replace
from pathlib import Path

import pandas as pd
import pytest

from data_generator.generate import generate
from data_generator.settings import ENTITY_KEYS, ENTITY_SYSTEMS, GeneratorSettings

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


def test_every_entity_has_a_baseline_delivery(out):
    """deliveries/2025-12-31/raw/<system>/<entity>.<ext> - the first delivery holds every row."""
    for entity in ENTITY_KEYS:
        f = out / "deliveries" / "2025-12-31" / "raw" / ENTITY_SYSTEMS[entity] / f"{entity}.{SMALL.formats[entity]}"
        assert f.exists(), entity
        assert read(f).shape[0] > 0


def test_valid_files_follow_naming_convention(out):
    """Every valid file is deliveries/<date>/raw/<its system>/<entity>.<configured ext>."""
    bad = set(pd.read_csv(out / "_metadata/bad_files.csv")["path"])
    files = [p for p in (out / "deliveries").rglob("*") if p.is_file()]
    assert files
    for p in files:
        rel = p.relative_to(out).as_posix()
        if rel in bad:
            continue
        _, day, raw, system, name = rel.split("/")
        entity, ext = name.split(".")
        assert raw == "raw" and re.fullmatch(r"\d{4}-\d{2}-\d{2}", day), rel
        assert ENTITY_SYSTEMS[entity] == system and SMALL.formats[entity] == ext, rel


def test_bad_files_are_created_and_documented(out):
    bad = pd.read_csv(out / "_metadata/bad_files.csv")
    assert set(bad["failed_check"]) == {1, 2, 3}
    assert {Path(p).name for p in bad["path"]} == {"payment.csv", "returns_20260105.json", "orders.csv",
                                                    "stores.csv", "customers_20260231.csv"}
    for rel in bad["path"]:
        assert (out / rel).exists()


def test_incremental_files_have_valid_cdc_ops(out):
    bad = set(pd.read_csv(out / "_metadata/bad_files.csv")["path"])
    for p in (out / "deliveries").rglob("*.*"):
        if p.relative_to(out).as_posix() in bad:
            continue
        df = read(p)
        if "/2025-12-31/" in p.as_posix():                        # baseline: every row, no CDC columns
            assert "cdc_op" not in df.columns, p
            continue
        assert set(df["cdc_op"]) <= {"I", "U", "D"}, p


def test_orders_reference_existing_customers_and_stores(out):
    base = out / "deliveries" / "2025-12-31" / "raw"
    orders = read(base / "oracle_xstore" / "orders.parquet")
    customers = read(base / "salesforce" / "customers.csv")
    stores = read(base / "workday" / "stores.csv")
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
