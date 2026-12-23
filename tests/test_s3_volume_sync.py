"""Pure planning logic of scripts/s3_volume_sync.py (no AWS / Databricks calls)."""

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("s3_volume_sync", ROOT / "scripts" / "s3_volume_sync.py")
sync = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sync)


def test_raw_key_for_moved_files():
    assert sync.raw_key_for("archive/salesforce/2026/01/08/customers.csv") == "raw/salesforce/customers.csv"
    assert sync.raw_key_for("archive/salesforce/2026/01/08/customers_143005.csv") == "raw/salesforce/customers.csv"
    assert sync.raw_key_for("archive/salesforce/2026/01/08/customers_143005_2.csv") == "raw/salesforce/customers.csv"
    assert sync.raw_key_for("error/adyen/2026/01/03/payment.csv") == "raw/adyen/payment.csv"
    assert sync.raw_key_for("error/_root/2026/01/03/customers.csv") == "raw/customers.csv"
    assert sync.raw_key_for("raw/salesforce/customers.csv") is None


def test_plan_push_copies_new_or_changed_files_only():
    s3 = {"raw/salesforce/customers.csv": 100, "raw/adyen/payments.csv": 50, "raw/workday/stores.csv": 7}
    vol = {"raw/salesforce/customers.csv": 100, "raw/adyen/payments.csv": 49}
    assert sync.plan_push(s3, vol) == ["raw/adyen/payments.csv", "raw/workday/stores.csv"]


def test_plan_mirror_moves_when_s3_raw_matches_else_copies_from_volume():
    vol = {"archive/salesforce/2026/01/08/customers.csv": 100,          # same file still in S3 raw -> move
           "archive/adyen/2026/01/08/payments.csv": 50,                 # S3 raw has a newer delivery -> copy
           "archive/workday/2026/01/07/stores.csv": 7}                  # already in S3 -> nothing
    s3 = {"raw/salesforce/customers.csv": 100, "raw/adyen/payments.csv": 61,
          "archive/workday/2026/01/07/stores.csv": 7}
    moves, copies = sync.plan_mirror(vol, s3)
    assert moves == [("raw/salesforce/customers.csv", "archive/salesforce/2026/01/08/customers.csv")]
    assert copies == ["archive/adyen/2026/01/08/payments.csv"]


def test_one_raw_file_is_moved_only_once():
    vol = {"archive/salesforce/2026/01/08/customers.csv": 100,
           "archive/salesforce/2026/01/08/customers_101500.csv": 100}
    moves, copies = sync.plan_mirror(vol, {"raw/salesforce/customers.csv": 100})
    assert len(moves) == 1 and len(copies) == 1
