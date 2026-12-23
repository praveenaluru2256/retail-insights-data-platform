"""Landing layout raw/<system>/<object>.<ext>, file checks, archive/ and error/ routing (no Spark needed)."""

from datetime import date, datetime
from pathlib import Path

import pytest

from retail_insights.framework.config import FrameworkConfig, ObjectConfig
from retail_insights.framework.landing import (
    dated_rel_path, discover_archived_files, discover_files, discover_unrecognised_files, move_to_archive,
    s3_move_commands, system_folder, validate_file, validate_object_files, validate_unrecognised_files,
)
from retail_insights.framework.migration import system_layout_path
from retail_insights.framework.stage_load import archive_loaded_files, pending_files

RUN = date(2026, 1, 8)
SYSTEMS = {"customers": "salesforce", "orders": "oracle_xstore", "returns": "oracle_xstore",
           "payments": "adyen", "stores": "workday"}
FORMATS = {"customers": "csv", "orders": "parquet", "returns": "json", "payments": "csv", "stores": "csv"}


def make_obj(name: str, fmt: str | None = None, oid: int = 1) -> ObjectConfig:
    return ObjectConfig.from_row({
        "object_id": oid, "object_name": name, "source_system": SYSTEMS[name].upper(),
        "source_format": fmt or FORMATS[name], "landing_subpath": f"raw/{SYSTEMS[name]}",
        "file_name_regex": None, "primary_keys": ["id"], "watermark_column": None,
        "bronze_table": f"bronze.{name}", "silver_table": f"silver.{name}", "scd_type": 1, "load_order": 10,
        "is_active": True, "max_retries": 0, "retry_delay_seconds": 0, "notify_on_failure": False,
        "dq_enabled": False, "notification_recipients": [],
    })


ALL = [make_obj(n, oid=i) for i, n in enumerate(SYSTEMS, start=1)]


def write(root: Path, rel: str, content: str = "id\n1\n") -> Path:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content)
    return p


@pytest.fixture()
def cfg(tmp_path: Path) -> FrameworkConfig:
    return FrameworkConfig(environment="test", catalog="c", landing_root=str(tmp_path))


def test_system_folder_from_landing_subpath():
    assert system_folder(make_obj("customers")) == "salesforce"
    assert system_folder(make_obj("orders")) == "oracle_xstore"


# ---------------------------------------------------------------------------- checks
@pytest.mark.parametrize("name, file_name, content, expected", [
    ("customers", "customers.csv", "id\n1\n", []),                       # valid
    ("orders", "orders.parquet", "x", []),
    ("orders", "orders.csv", "id\n1\n", [2]),                            # wrong format (generator bad file)
    ("orders", "orders.CSV", "id\n1\n", [2]),
    ("stores", "stores.csv", "", [3]),                                   # empty (generator bad file)
    ("customers", "customers.csv.bak", "x", [1, 2]),                     # extra part in the name
])
def test_each_check(cfg, name, file_name, content, expected):
    obj = make_obj(name)
    write(Path(cfg.landing_root), f"raw/{SYSTEMS[name]}/{file_name}", content)
    [f] = discover_files(cfg, obj)
    assert [c.check for c in validate_file(obj, f)] == expected


def test_discovery_finds_only_this_objects_files_in_its_system_folder(cfg):
    root = Path(cfg.landing_root)
    for rel in ("raw/oracle_xstore/orders.parquet", "raw/oracle_xstore/returns.json",
                "raw/oracle_xstore/orders.csv", "raw/salesforce/customers.csv"):
        write(root, rel)
    assert [f.rel_path for f in discover_files(cfg, make_obj("orders"))] == \
        ["raw/oracle_xstore/orders.csv", "raw/oracle_xstore/orders.parquet"]
    [f] = discover_files(cfg, make_obj("customers"))
    assert (f.system_folder, f.object_name, f.area, f.load_date_text) == ("salesforce", "customers", "raw", None)


def test_unrecognised_files_are_found_and_explained(cfg):
    root = Path(cfg.landing_root)
    for rel in ("raw/adyen/payment.csv",                         # singular name (generator bad file)
                "raw/oracle_xstore/returns_20260105.json",       # date in the name (generator bad file)
                "raw/salesforce/customers_20260231.csv",         # date in the name (generator bad file)
                "raw/salesforce/old/customers.csv",              # sub-folder
                "raw/sap/products.json",                         # unknown system folder
                "raw/customers.csv",                             # no system folder
                "raw/salesforce/customers.csv"):                 # valid - not unrecognised
        write(root, rel)
    found = discover_unrecognised_files(cfg, ALL)
    assert [f.rel_path for f in found] == [
        "raw/adyen/payment.csv", "raw/customers.csv", "raw/oracle_xstore/returns_20260105.json",
        "raw/salesforce/customers_20260231.csv", "raw/salesforce/old/customers.csv", "raw/sap/products.json"]
    res = validate_unrecognised_files(cfg, ALL, run_date=RUN)
    msg = {f.rel_path: f.failures[0].message for f in res.rejected}
    assert "expected one of: payments.csv" in msg["raw/adyen/payment.csv"]
    assert "no objects configured" in msg["raw/sap/products.json"]
    assert {Path(p).relative_to(root).as_posix() for p in res.moved.values()} == {
        "error/adyen/2026/01/08/payment.csv", "error/_root/2026/01/08/customers.csv",
        "error/oracle_xstore/2026/01/08/returns_20260105.json", "error/salesforce/2026/01/08/customers_20260231.csv",
        "error/salesforce/2026/01/08/customers.csv", "error/sap/2026/01/08/products.json"}
    assert (root / "raw/salesforce/customers.csv").exists()            # valid file untouched


# ---------------------------------------------------------------------------- error/ and archive/
def test_rejected_files_move_to_dated_error_folder(cfg):
    root = Path(cfg.landing_root)
    write(root, "raw/oracle_xstore/orders.csv")
    write(root, "raw/oracle_xstore/orders.parquet", "x")
    res = validate_object_files(cfg, make_obj("orders"), run_date=RUN)
    assert [f.file_name for f in res.valid] == ["orders.parquet"]
    assert [Path(p).relative_to(root).as_posix() for p in res.moved.values()] == ["error/oracle_xstore/2026/01/08/orders.csv"]
    assert not (root / "raw/oracle_xstore/orders.csv").exists()


def test_dry_run_moves_nothing(cfg):
    root = Path(cfg.landing_root)
    write(root, "raw/workday/stores.csv", "")
    res = validate_object_files(cfg, make_obj("stores"), move_rejected=False)
    assert len(res.rejected) == 1 and res.moved == {} and (root / "raw/workday/stores.csv").exists()


def test_dated_path_never_overwrites(cfg):
    root = Path(cfg.landing_root)
    now = datetime(2026, 1, 8, 14, 30, 5)
    first = dated_rel_path(cfg, "archive", "salesforce", "customers.csv", RUN, now=now)
    assert first == "archive/salesforce/2026/01/08/customers.csv"
    write(root, first)
    assert dated_rel_path(cfg, "archive", "salesforce", "customers.csv", RUN, now=now) == \
        "archive/salesforce/2026/01/08/customers_143005.csv"
    assert dated_rel_path(cfg, "archive", "salesforce", "customers.csv", RUN, now=now,
                          taken={"archive/salesforce/2026/01/08/customers_143005.csv"}) == \
        "archive/salesforce/2026/01/08/customers_143005_2.csv"


def test_archive_and_rediscover(cfg):
    root = Path(cfg.landing_root)
    write(root, "raw/salesforce/customers.csv")
    [f] = discover_files(cfg, make_obj("customers"))
    move_to_archive(cfg, f, "archive/salesforce/2026/01/08/customers.csv")
    write(root, "archive/salesforce/2026/01/09/customers_101500.csv")
    write(root, "archive/salesforce/2026/01/09/notes.txt")                    # not this object
    assert discover_files(cfg, make_obj("customers")) == []
    got = [(a.rel_path, a.load_date_text, a.area) for a in discover_archived_files(cfg, make_obj("customers"))]
    assert got == [("archive/salesforce/2026/01/08/customers.csv", "2026-01-08", "archive"),
                   ("archive/salesforce/2026/01/09/customers_101500.csv", "2026-01-09", "archive")]


def test_archive_loaded_files_moves_to_planned_paths(cfg):
    root = Path(cfg.landing_root)
    write(root, "raw/salesforce/customers.csv")
    moved = archive_loaded_files(cfg, {"raw/salesforce/customers.csv": "archive/salesforce/2026/01/08/customers.csv"})
    assert Path(moved["raw/salesforce/customers.csv"]).relative_to(root).as_posix() == \
        "archive/salesforce/2026/01/08/customers.csv"
    assert not (root / "raw/salesforce/customers.csv").exists()


# ---------------------------------------------------------------------------- pending files
def test_pending_files_raw_always_archived_only_when_missing_from_table(cfg):
    root = Path(cfg.landing_root)
    d1 = "archive/oracle_xstore/2026/01/07/orders.parquet"
    d2 = "archive/oracle_xstore/2026/01/08/orders.parquet"
    write(root, d1, "x")
    write(root, d2, "x")
    write(root, "raw/oracle_xstore/orders.parquet", "x")
    obj = make_obj("orders")
    files = discover_files(cfg, obj) + discover_archived_files(cfg, obj)
    assert [f.rel_path for f in pending_files(files, {d1, d2})] == ["raw/oracle_xstore/orders.parquet"]
    assert [f.rel_path for f in pending_files(files, {d1})] == [d2, "raw/oracle_xstore/orders.parquet"]  # catch-up
    assert [f.rel_path for f in pending_files(files, set(), reload=True)] == \
        [d1, d2, "raw/oracle_xstore/orders.parquet"]                     # rebuild: oldest first, raw last


# ---------------------------------------------------------------------------- S3 + migration
def test_s3_move_commands(cfg):
    root = cfg.landing_root.rstrip("/")
    moved = {"raw/salesforce/customers.csv": f"{root}/archive/salesforce/2026/01/08/customers.csv"}
    assert s3_move_commands(cfg, "bkt", moved) == [
        "aws s3 mv s3://bkt/raw/salesforce/customers.csv s3://bkt/archive/salesforce/2026/01/08/customers.csv"]


@pytest.mark.parametrize("old, new", [
    ("archive/retail_pos/customers/load_type=incremental/load_date=2026-01-08/customers_20260108.csv",
     "archive/salesforce/2026/01/08/customers.csv"),
    ("archive/retail_pos/orders/load_type=incremental/load_date=2025-12-31/orders_20251231.parquet",
     "archive/oracle_xstore/2025/12/31/orders.parquet"),
    ("error/retail_pos/payments/load_type=incremental/load_date=2026-01-03/payment_20260103.csv",
     "error/adyen/2026/01/03/payment_20260103.csv"),                      # rejected files keep their name
    ("archive/salesforce/2026/01/08/customers.csv", None),                # already new layout
    ("archive/retail_pos/unknown/load_type=incremental/load_date=2026-01-08/unknown_20260108.csv", None),
])
def test_migration_mapping(old, new):
    assert system_layout_path(old, SYSTEMS) == new
