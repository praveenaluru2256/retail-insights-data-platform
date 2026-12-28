# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Bronze version selection (local Spark, no Delta): latest version per key, hashes, file-by-file order."""
import pytest

pytest.importorskip("pyspark")

BUSINESS = ["STORE_ID", "MANAGER_NAME", "IS_DELETED", "LASTMODIFIEDDATE"]
SCHEMA = ("LH_ROW_ID long, LH_BATCH_ID int, LH_SOURCE_SYSTEM string, LH_SOURCE_FILE_NAME string, "
          "LH_SRC_CHANGE_DTS timestamp, LH_DELETE_FLAG boolean, LH_SOURCE_FILE_PATH string, "
          "STORE_ID string, MANAGER_NAME string, IS_DELETED string, LASTMODIFIEDDATE string")


def stage_rows(spark, rows):
    return spark.createDataFrame(
        [(r, 10016, "WORKDAY", "stores", None, deleted, path, key, mgr, str(deleted).lower(), ts)
         for r, path, key, mgr, ts, deleted in rows], SCHEMA)


def versions(df):
    from retail_insights.macros.bronze import stage_versions
    return stage_versions(df, business_key=["STORE_ID"], business_columns=BUSINESS,
                          delta_column="LASTMODIFIEDDATE", bronze_batch_id=10099)


def test_latest_version_per_key(spark):
    df = stage_rows(spark, [
        (1, "f1", "S001", "Ann", "2026-01-01 10:00:00", False),
        (2, "f1", "S001", "Bob", "2026-01-02 10:00:00", False),
        (3, "f1", "S002", "Cat", "2026-01-01 09:00:00", False),
        (4, "f1", None, "NoKey", "2026-01-03 09:00:00", False),
    ])
    out = {r.STORE_ID: r for r in versions(df).collect()}
    assert set(out) == {"S001", "S002"}                       # a row without a key is skipped
    assert out["S001"].MANAGER_NAME == "Bob"                  # newest delta column wins
    assert out["S001"].LH_STAGE_ROW_ID == 2
    assert out["S001"].LH_DELTA_MS == 1767348000000           # 2026-01-02 10:00:00 UTC in epoch ms


def test_hashes_and_flags(spark):
    df = stage_rows(spark, [(1, "f1", "S001", "Ann", "2026-01-01 10:00:00", True)])
    r = versions(df).first()
    assert len(r.LH_KEY_HASH) == 32 and len(r.LH_ROW_HASH) == 32
    assert r.LH_IS_DELETED is True and r.LH_IS_ACTIVE is False
    assert r.LH_BATCH_ID == 10099 and r.LH_STAGE_BATCH_ID == 10016


def test_reload_batch_keeps_every_file_version_in_order(spark):
    """ADR-046: one batch with several files (stage RELOAD) is merged file by file, oldest file first."""
    from pyspark.sql import functions as F
    df = stage_rows(spark, [
        (1, "archive/workday/2026/01/01/stores_20260101.csv", "S001", "Ann", "2026-01-01 10:00:00", False),
        (2, "archive/workday/2026/01/02/stores_20260102.csv", "S001", "Bob", "2026-01-02 10:00:00", False),
    ])
    files = [r["f"] for r in df.groupBy(F.col("LH_SOURCE_FILE_PATH").alias("f"))
             .agg(F.min("LH_ROW_ID").alias("r")).orderBy("r").collect()]
    managers = [versions(df.where(F.col("LH_SOURCE_FILE_PATH") == f)).first().MANAGER_NAME for f in files]
    assert managers == ["Ann", "Bob"]                         # both versions reach bronze, in delivery order
