"""Phase 4.3 - reading files as delivered and building the LH columns (local Spark)."""

from pathlib import Path

import pandas as pd
import pytest

from retail_insights.framework.config import ObjectConfig
from retail_insights.framework.landing import LandingFile
from retail_insights.framework.stage import LH_STAGE_COLUMN_NAMES, stage_business_columns
from retail_insights.framework.stage_load import add_lh_columns, pending_files, read_as_delivered

pyspark = pytest.importorskip("pyspark")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("stage-load-tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def obj(fmt: str = "csv") -> ObjectConfig:
    return ObjectConfig.from_row({
        "object_id": 5, "object_name": "customers", "source_system": "SALESFORCE", "source_format": fmt,
        "landing_subpath": "raw/retail_pos/customers", "file_name_regex": None, "primary_keys": ["customer_id"],
        "bronze_table": "bronze.customers", "silver_table": "silver.customers", "load_order": 20,
        "is_active": True, "max_retries": 0, "retry_delay_seconds": 0, "notify_on_failure": False,
        "dq_enabled": False, "cdc_op_column": "cdc_op", "cdc_delete_value": "D",
    })


ROWS = pd.DataFrame({
    "customer_id": ["C001", "C002", "C003", "C004"],
    "email": ["a@x.com", "b, quoted@x.com", None, "d@x.com"],
    "zip": ["00501", "02134", "10001", "60601"],          # leading zeros must survive (STRING)
    "updated_at": ["2026-01-02T08:00:00", "2026-01-02T09:30:00", "not-a-date", "2026-01-02T11:00:00"],
    "cdc_op": ["I", "U", "D", "d"],
    "cdc_ts": ["2026-01-02T08:05:00", None, "2026-01-02T10:00:00", "2026-01-02T11:05:00"],
})
SOURCE = ["customer_id", "email", "zip", "updated_at", "cdc_op", "cdc_ts", "loyalty_tier"]
BUSINESS = stage_business_columns(SOURCE)   # standard applied: rename, SYSTEMMODIFIEDDATE, CDC columns dropped


@pytest.mark.parametrize("fmt", ["csv", "json", "parquet"])
def test_read_as_delivered_keeps_text_and_order(spark, tmp_path: Path, fmt):
    path = tmp_path / f"customers_20260102.{fmt}"
    if fmt == "csv":
        ROWS.to_csv(path, index=False)
    elif fmt == "json":
        ROWS.to_json(path, orient="records", lines=True)
    else:
        ROWS.to_parquet(path, index=False)
    df = read_as_delivered(spark, str(path), fmt)
    assert all(t == "string" for c, t in df.dtypes if c != "_src_row_num")
    rows = df.orderBy("_src_row_num").collect()
    assert [r["_src_row_num"] for r in rows] == [1, 2, 3, 4]
    assert [r["customer_id"] for r in rows] == ["C001", "C002", "C003", "C004"]
    assert rows[0]["zip"] == "00501" and rows[1]["email"] == "b, quoted@x.com"


def test_lh_columns_first_and_values(spark, tmp_path: Path):
    path = tmp_path / "customers_20260102.csv"
    ROWS.to_csv(path, index=False)
    raw = read_as_delivered(spark, str(path), "csv")
    rel = "raw/retail_pos/customers/load_type=incremental/load_date=2026-01-02/customers_20260102.csv"
    from datetime import datetime
    src = LandingFile(str(path), rel, "customers", "incremental", "2026-01-02", "customers_20260102.csv",
                      path.stat().st_size, datetime(2026, 1, 2))
    out = add_lh_columns(raw, obj(), batch_id=10001, delivery_mode="INCREMENTAL",
                         business_columns=BUSINESS, row_offset=10, source_file=src)
    assert out.columns == [*LH_STAGE_COLUMN_NAMES, *BUSINESS]
    assert all(c == c.upper() for c in out.columns)                  # every header UPPER CASE
    r = {x["CUSTOMER_ID"]: x for x in out.collect()}

    assert [r[k]["LH_ROW_ID"] for k in ("C001", "C002", "C003", "C004")] == [11, 12, 13, 14]
    assert {x["LH_BATCH_ID"] for x in r.values()} == {10001}
    assert r["C003"]["LH_SOURCE_ROW_NUM"] == 3
    assert {x["LH_SOURCE_SYSTEM"] for x in r.values()} == {"SALESFORCE"}
    assert {x["LH_SOURCE_FILE_NAME"] for x in r.values()} == {"customers"}
    assert {x["LH_DELIVERY_MODE"] for x in r.values()} == {"INCREMENTAL"}
    # change ts: cdc_ts first, then updated_at; unparseable -> fall through / NULL
    ts = {x[0]: x[1] for x in out.selectExpr("CUSTOMER_ID", "cast(LH_SRC_CHANGE_DTS AS STRING)").collect()}
    assert ts == {"C001": "2026-01-02 08:05:00", "C002": "2026-01-02 09:30:00",
                  "C003": "2026-01-02 10:00:00", "C004": "2026-01-02 11:05:00"}
    # delete flag: D (any case) -> true, else false
    assert [r[k]["LH_DELETE_FLAG"] for k in ("C001", "C002", "C003", "C004")] == [False, False, True, True]
    assert all(x["LH_LOADED_DTS"] is not None for x in r.values())
    assert r["C001"]["LOYALTY_TIER"] is None            # column not in this file -> NULL
    # file lineage
    assert {x["LH_SOURCE_FILE_PATH"] for x in r.values()} == {rel}
    assert {str(x["LH_LOAD_DATE"]) for x in r.values()} == {"2026-01-02"}
    assert {x["LH_LOAD_TYPE"] for x in r.values()} == {"INCREMENTAL"}
    # business column standard
    assert BUSINESS == ["CUSTOMER_ID", "EMAIL", "ZIP", "SYSTEMMODIFIEDDATE", "LASTMODIFIEDDATE", "LOYALTY_TIER"]
    assert r["C002"]["EMAIL"] == "b, quoted@x.com" and r["C001"]["ZIP"] == "00501"   # values unchanged
    assert not {"UPDATED_AT", "CDC_OP", "CDC_TS"} & {c.upper() for c in out.columns}
    assert r["C001"]["LASTMODIFIEDDATE"] == "2026-01-02T08:00:00"       # = source updated_at
    assert r["C001"]["SYSTEMMODIFIEDDATE"] == "2026-01-02T08:05:00"     # = source cdc_ts
    assert r["C002"]["SYSTEMMODIFIEDDATE"] == "2026-01-02T09:30:00"     # cdc_ts NULL -> updated_at


def test_full_file_without_cdc_columns(spark, tmp_path: Path):
    path = tmp_path / "customers_20251231.csv"
    ROWS.drop(columns=["cdc_op", "cdc_ts"]).to_csv(path, index=False)
    out = add_lh_columns(read_as_delivered(spark, str(path), "csv"), obj(), batch_id=10002,
                         delivery_mode="FULL_SNAPSHOT", business_columns=BUSINESS)
    rows = out.orderBy("LH_ROW_ID").collect()
    assert [x["LH_ROW_ID"] for x in rows] == [1, 2, 3, 4]
    assert not any(x["LH_DELETE_FLAG"] for x in rows)
    assert rows[2]["LH_SRC_CHANGE_DTS"] is None          # 'not-a-date' and no cdc_ts
    assert {x["LH_BATCH_ID"] for x in rows} == {10002}
    assert dict(out.dtypes)["LH_BATCH_ID"] == "int"
    assert {x["LH_DELIVERY_MODE"] for x in rows} == {"FULL_SNAPSHOT"}
    assert rows[0]["SYSTEMMODIFIEDDATE"] == rows[0]["LASTMODIFIEDDATE"] == "2026-01-02T08:00:00"  # no cdc_ts


def test_pending_files_skips_loaded_unless_reload():
    from datetime import datetime
    mk = lambda rel: LandingFile(rel, rel, "customers", "incremental", "2026-01-02", rel.rsplit("/", 1)[-1],
                                 10, datetime(2026, 1, 2))
    files = [mk("raw/a/customers_20260101.csv"), mk("raw/a/customers_20260102.csv")]
    assert [f.rel_path for f in pending_files(files, {"raw/a/customers_20260101.csv"})] == \
        ["raw/a/customers_20260102.csv"]
    assert len(pending_files(files, {"raw/a/customers_20260101.csv"}, reload=True)) == 2
