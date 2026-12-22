"""Phase 4.2 - file discovery, the 8 file checks and error/ routing (no Spark needed)."""

from datetime import date
from pathlib import Path

import pytest

from retail_insights.framework.config import FrameworkConfig, ObjectConfig
from retail_insights.framework.landing import (
    discover_files, error_path, s3_mirror_commands, validate_file, validate_object_files,
)

TODAY = date(2026, 1, 31)


def make_obj(name: str, fmt: str) -> ObjectConfig:
    return ObjectConfig.from_row({
        "object_id": 1, "object_name": name, "source_system": "TEST", "source_format": fmt,
        "landing_subpath": f"raw/retail_pos/{name}", "file_name_regex": None, "primary_keys": ["id"],
        "watermark_column": None, "bronze_table": f"bronze.{name}", "silver_table": f"silver.{name}",
        "scd_type": 1, "load_order": 10, "is_active": True, "max_retries": 0, "retry_delay_seconds": 0,
        "notify_on_failure": False, "dq_enabled": False, "notification_recipients": [],
    })


def write(root: Path, rel: str, content: str = "id\n1\n") -> Path:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content)
    return p


@pytest.fixture()
def cfg(tmp_path: Path) -> FrameworkConfig:
    return FrameworkConfig(environment="test", catalog="c", landing_root=str(tmp_path))


def checks(cfg: FrameworkConfig, obj: ObjectConfig, rel: str, content: str = "id\n1\n") -> list[int]:
    write(Path(cfg.landing_root), rel, content)
    [f] = [x for x in discover_files(cfg, obj) if x.rel_path == rel]
    return [c.check for c in validate_file(obj, f, TODAY)]


INC = "raw/retail_pos/{o}/load_type=incremental/load_date={d}/{f}"


@pytest.mark.parametrize("obj_name, fmt, rel, expected", [
    # valid
    ("orders", "csv", INC.format(o="orders", d="2026-01-02", f="orders_20260102.csv"), []),
    # 1 bad name
    ("orders", "csv", INC.format(o="orders", d="2026-01-02", f="orders-jan.csv"), [1]),
    # 2 entity mismatch (generator bad file: payment_20260103.csv under payments/)
    ("payments", "csv", INC.format(o="payments", d="2026-01-03", f="payment_20260103.csv"), [2]),
    # 3 impossible date (generator: customers_20260231.csv)
    ("customers", "csv", INC.format(o="customers", d="2026-01-02", f="customers_20260231.csv"), [3]),
    ("orders", "csv", INC.format(o="orders", d="2026-01-02", f="orders_2026011.csv"), [3]),
    # 4 file date != load_date (generator: returns_20260105.json under 2026-01-04)
    ("returns", "json", INC.format(o="returns", d="2026-01-04", f="returns_20260105.json"), [4]),
    # 5 future / invalid load_date
    ("orders", "csv", INC.format(o="orders", d="2026-02-15", f="orders_20260215.csv"), [5]),
    ("orders", "csv", INC.format(o="orders", d="2026-13-01", f="orders_20260101.csv"), [5]),
    # 6 bad load_type
    ("orders", "csv", "raw/retail_pos/orders/load_type=delta/load_date=2026-01-02/orders_20260102.csv", [6]),
    # 7 wrong format (generator: orders_20260102.csv where parquet is expected)
    ("orders", "parquet", INC.format(o="orders", d="2026-01-02", f="orders_20260102.csv"), [7]),
])
def test_each_check(cfg, obj_name, fmt, rel, expected):
    assert checks(cfg, make_obj(obj_name, fmt), rel) == expected


def test_check_9_incremental_file_for_full_snapshot_table(cfg):
    from dataclasses import replace
    obj = replace(make_obj("stores", "csv"), delivery_mode="FULL_SNAPSHOT")
    assert checks(cfg, obj, INC.format(o="stores", d="2026-01-03", f="stores_20260103.csv")) == [9]
    full = "raw/retail_pos/stores/load_type=full/load_date=2026-01-03/stores_20260103.csv"
    assert checks(cfg, obj, full) == []


def test_check_8_empty_file(cfg):
    obj = make_obj("stores", "csv")
    assert checks(cfg, obj, INC.format(o="stores", d="2026-01-06", f="stores_20260106.csv"), "") == [8]


def test_multiple_failures_are_all_reported(cfg):
    obj = make_obj("orders", "parquet")
    rel = "raw/retail_pos/orders/load_type=delta/load_date=2026-01-02/order_20260103.csv"
    assert checks(cfg, obj, rel, "") == [2, 4, 6, 7, 8]


def test_discovery_order_full_before_incremental(cfg):
    root = Path(cfg.landing_root)
    obj = make_obj("orders", "csv")
    write(root, INC.format(o="orders", d="2026-01-02", f="orders_20260102.csv"))
    write(root, "raw/retail_pos/orders/load_type=full/load_date=2026-01-01/orders_20260101.csv")
    write(root, INC.format(o="orders", d="2026-01-01", f="orders_20260101.csv"))
    got = [(f.load_date_text, f.load_type) for f in discover_files(cfg, obj)]
    assert got == [("2026-01-01", "full"), ("2026-01-01", "incremental"), ("2026-01-02", "incremental")]


def test_missing_object_folder_returns_nothing(cfg):
    assert discover_files(cfg, make_obj("suppliers", "csv")) == []


def test_rejected_files_move_to_error_with_same_subpath(cfg):
    root = Path(cfg.landing_root)
    obj = make_obj("payments", "csv")
    good = INC.format(o="payments", d="2026-01-03", f="payments_20260103.csv")
    bad = INC.format(o="payments", d="2026-01-03", f="payment_20260103.csv")
    write(root, good)
    write(root, bad)

    res = validate_object_files(cfg, obj, today=TODAY)
    assert [f.rel_path for f in res.valid] == [good]
    assert [f.rel_path for f in res.rejected] == [bad]
    expected = root / "error" / bad.removeprefix("raw/")
    assert expected.exists() and not (root / bad).exists()
    assert res.moved[bad] == str(expected)
    assert error_path(cfg, res.rejected[0]) == str(expected)
    assert s3_mirror_commands(cfg, "bkt", res) == [f"aws s3 mv s3://bkt/{bad} s3://bkt/error/{bad[4:]}"]

    # Re-run is idempotent: bad file is gone from raw/, nothing new rejected
    again = validate_object_files(cfg, obj, today=TODAY)
    assert again.rejected == [] and [f.rel_path for f in again.valid] == [good]


def test_dry_run_moves_nothing(cfg):
    root = Path(cfg.landing_root)
    obj = make_obj("stores", "csv")
    rel = INC.format(o="stores", d="2026-01-06", f="stores_20260106.csv")
    write(root, rel, "")
    res = validate_object_files(cfg, obj, move_rejected=False, today=TODAY)
    assert len(res.rejected) == 1 and res.moved == {} and (root / rel).exists()


# ---------------------------------------------------------------- Phase 4.4: archive
def test_archive_moves_file_keeping_subpath_and_identity(cfg):
    from retail_insights.framework.landing import discover_archived_files, move_to_archive
    root = Path(cfg.landing_root)
    obj = make_obj("orders", "csv")
    rel = INC.format(o="orders", d="2026-01-02", f="orders_20260102.csv")
    write(root, rel)
    [f] = discover_files(cfg, obj)
    assert f.area == "raw" and f.raw_rel_path == rel
    dest = move_to_archive(cfg, f)
    assert dest == str(root / "archive" / rel.removeprefix("raw/")) and not (root / rel).exists()
    assert discover_files(cfg, obj) == []
    [a] = discover_archived_files(cfg, obj)
    assert a.area == "archive" and a.raw_rel_path == rel          # same identity after archiving


def test_pending_files_skip_archived_unless_rebuild_and_prefer_raw_copy(cfg):
    from retail_insights.framework.landing import discover_archived_files, move_to_archive
    from retail_insights.framework.stage_load import pending_files
    root = Path(cfg.landing_root)
    obj = make_obj("orders", "csv")
    d1 = INC.format(o="orders", d="2026-01-01", f="orders_20260101.csv")
    d2 = INC.format(o="orders", d="2026-01-02", f="orders_20260102.csv")
    write(root, d1)
    write(root, d2)
    move_to_archive(cfg, discover_files(cfg, obj)[0])              # day 1 loaded + archived
    files = discover_files(cfg, obj) + discover_archived_files(cfg, obj)
    assert [f.raw_rel_path for f in pending_files(files, {d1})] == [d2]          # normal run: new file only
    rebuild = pending_files(files, set(), reload=True)                         # rebuild: both, in order
    assert [f.raw_rel_path for f in rebuild] == [d1, d2] and [f.area for f in rebuild] == ["archive", "raw"]
    write(root, d1, "id\n9\n")                                                  # re-delivered day 1 in raw/
    files = discover_files(cfg, obj) + discover_archived_files(cfg, obj)
    assert [f.area for f in pending_files(files, set(), reload=True)] == ["raw", "raw"]


def test_s3_move_commands_for_archive(cfg):
    from retail_insights.framework.landing import s3_move_commands
    root = cfg.landing_root.rstrip("/")
    moved = {"raw/retail_pos/orders/x.csv": f"{root}/archive/retail_pos/orders/x.csv"}
    assert s3_move_commands(cfg, "bkt", moved) == [
        "aws s3 mv s3://bkt/raw/retail_pos/orders/x.csv s3://bkt/archive/retail_pos/orders/x.csv"]


def test_pending_files_catch_up_archived_files_missing_from_the_table(cfg):
    """After a rebuild / reset the table is empty or partial: archived files it lacks are loaded again,
    in delivery order (replay keeps one batch per run)."""
    from retail_insights.framework.landing import discover_archived_files, move_to_archive
    from retail_insights.framework.stage_load import pending_files
    root = Path(cfg.landing_root)
    obj = make_obj("orders", "csv")
    d1 = INC.format(o="orders", d="2026-01-01", f="orders_20260101.csv")
    d2 = INC.format(o="orders", d="2026-01-02", f="orders_20260102.csv")
    write(root, d1)
    write(root, d2)
    for f in discover_files(cfg, obj):
        move_to_archive(cfg, f)                                   # both loaded earlier and archived
    archived = discover_archived_files(cfg, obj)
    assert [f.raw_rel_path for f in pending_files(archived, {d1})] == [d2]      # table holds day 1 only
    assert pending_files(archived, {d1, d2}) == []                              # nothing to catch up
