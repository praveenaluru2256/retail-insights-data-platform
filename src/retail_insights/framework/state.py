"""Watermark and progress management in metadata.object_state (one row per object).

Columns: object_id, object_name, watermark_column, watermark_epoch, watermark_ts, last_load_date,
last_loaded_run_id, last_success_at, consecutive_failures, updated_at.
The outcome of the last execution (SUCCESS / FAILED / ERROR / RELOAD) lives in object_config.last_execution_status.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from .config import FrameworkConfig

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


def get_state(spark: "SparkSession", cfg: FrameworkConfig, object_id: int) -> dict[str, Any]:
    """Return the state row for an object (an empty state if the object has never been loaded)."""
    rows = spark.sql(
        f"SELECT * FROM {cfg.table('object_state')} WHERE object_id = :object_id",
        args={"object_id": object_id},
    ).collect()
    if rows:
        return rows[0].asDict()
    return {
        "object_id": object_id, "object_name": None, "watermark_column": None, "watermark_epoch": None,
        "watermark_ts": None, "last_load_date": None, "last_loaded_run_id": None, "last_success_at": None,
        "consecutive_failures": 0,
    }


def _source(cfg: FrameworkConfig) -> str:
    """MERGE source: the object's id and name from object_config."""
    return (f"(SELECT object_id, object_name FROM {cfg.table('object_config')} "
            f"WHERE object_id = :object_id) AS s")


def mark_success(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    object_id: int,
    run_id: str,
    load_date: date | None,
    watermark_ts: datetime | None,
    watermark_epoch: int | None = None,
    watermark_column: str | None = None,
) -> None:
    """Record a successful load and move the watermark.

    With watermark_epoch (the stage delta-column watermark): watermark_epoch is SET to it, watermark_ts to the same
    moment as a timestamp, and watermark_column to the delta column it came from. The stage load computes it from
    the table it is filling (0 for an empty or reloaded table, then the max delta column loaded), so the state always
    matches what the stage table holds.

    Without watermark_epoch: watermark_ts only moves forward - GREATEST() keeps the higher value, so re-running an
    old load date can never move the watermark backwards.
    """
    if watermark_epoch is not None:
        wm_sql = ("t.watermark_epoch = CAST(:epoch AS BIGINT),\n"
                  "          t.watermark_ts = timestamp_seconds(CAST(:epoch AS BIGINT)),\n"
                  "          t.watermark_column = coalesce(:wm_column, t.watermark_column),")
        ins_epoch, ins_ts, ins_col = ("CAST(:epoch AS BIGINT)", "timestamp_seconds(CAST(:epoch AS BIGINT))",
                                      ":wm_column")
    else:
        wm_sql = "t.watermark_ts = greatest(t.watermark_ts, CAST(:watermark AS TIMESTAMP)),"
        ins_epoch, ins_ts, ins_col = "NULL", "CAST(:watermark AS TIMESTAMP)", "NULL"
    spark.sql(
        f"""
        MERGE INTO {cfg.table('object_state')} AS t
        USING {_source(cfg)}
        ON t.object_id = s.object_id
        WHEN MATCHED THEN UPDATE SET
          t.object_name = s.object_name,
          {wm_sql}
          t.last_load_date = greatest(t.last_load_date, CAST(:load_date AS DATE)),
          t.last_loaded_run_id = :run_id,
          t.last_success_at = current_timestamp(),
          t.consecutive_failures = 0,
          t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
          object_id, object_name, watermark_column, watermark_epoch, watermark_ts, last_load_date,
          last_loaded_run_id, last_success_at, consecutive_failures, updated_at)
        VALUES (
          s.object_id, s.object_name, {ins_col}, {ins_epoch}, {ins_ts}, CAST(:load_date AS DATE),
          :run_id, current_timestamp(), 0, current_timestamp())
        """,
        args={
            "object_id": object_id,
            "run_id": str(run_id),
            "load_date": load_date.isoformat() if load_date else None,
            "watermark": watermark_ts.isoformat(sep=" ") if watermark_ts else None,
            **({"epoch": int(watermark_epoch), "wm_column": watermark_column} if watermark_epoch is not None else {}),
        },
    )


def mark_failure(spark: "SparkSession", cfg: FrameworkConfig, object_id: int) -> None:
    """Record a failed load. The watermark is NOT moved, so the next run retries the same data."""
    spark.sql(
        f"""
        MERGE INTO {cfg.table('object_state')} AS t
        USING {_source(cfg)}
        ON t.object_id = s.object_id
        WHEN MATCHED THEN UPDATE SET
          t.consecutive_failures = t.consecutive_failures + 1,
          t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (object_id, object_name, consecutive_failures, updated_at)
        VALUES (s.object_id, s.object_name, 1, current_timestamp())
        """,
        args={"object_id": object_id},
    )
