"""Watermark and progress management in metadata.object_state."""

from __future__ import annotations

from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from .config import FrameworkConfig

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


def get_state(spark: "SparkSession", cfg: FrameworkConfig, object_id: int) -> dict[str, Any]:
    """Return the state row for an object (empty NEVER_RUN state if missing)."""
    rows = spark.sql(
        f"SELECT * FROM {cfg.table('object_state')} WHERE object_id = :object_id",
        args={"object_id": object_id},
    ).collect()
    if rows:
        return rows[0].asDict()
    return {
        "object_id": object_id, "last_processed_load_date": None,
        "last_watermark_value": None, "last_watermark_epoch": None, "last_watermark_column": None,
        "last_load_type": None, "last_run_id": None,
        "last_status": "NEVER_RUN", "last_success_at": None, "consecutive_failures": 0,
    }


def mark_success(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    object_id: int,
    run_id: str,
    load_type: str,
    load_date: date | None,
    watermark_value: datetime | None,
    watermark_epoch: int | None = None,
    watermark_column: str | None = None,
) -> None:
    """Advance watermarks after a successful load.

    Without watermark_epoch: watermarks only move forward - GREATEST() keeps the higher value, so
    re-running an old load_date can never move the watermark backwards.

    With watermark_epoch (stage delta-column watermark): last_watermark_epoch and last_watermark_value
    are SET to it, and last_watermark_column to the delta column it came from. The stage load computes it from the table it is filling (0 for an empty / rebuilt
    table, then the max delta column loaded), so state always matches what the stage table holds.
    """
    if watermark_epoch is not None:
        wm_sql = ("t.last_watermark_epoch = CAST(:epoch AS BIGINT),\n"
                  "          t.last_watermark_value = timestamp_seconds(CAST(:epoch AS BIGINT)),\n"
                  "          t.last_watermark_column = coalesce(:wm_column, t.last_watermark_column),")
        ins_cols, ins_vals = ", last_watermark_epoch, last_watermark_column", ", CAST(:epoch AS BIGINT), :wm_column"
        ins_wm = "timestamp_seconds(CAST(:epoch AS BIGINT))"
    else:
        wm_sql = "t.last_watermark_value = greatest(t.last_watermark_value, CAST(:watermark AS TIMESTAMP)),"
        ins_cols = ins_vals = ""
        ins_wm = "CAST(:watermark AS TIMESTAMP)"
    spark.sql(
        f"""
        MERGE INTO {cfg.table('object_state')} AS t
        USING (SELECT :object_id AS object_id) AS s
        ON t.object_id = s.object_id
        WHEN MATCHED THEN UPDATE SET
          t.last_processed_load_date = greatest(t.last_processed_load_date, CAST(:load_date AS DATE)),
          {wm_sql}
          t.last_load_type = :load_type,
          t.last_run_id = :run_id,
          t.last_status = 'SUCCEEDED',
          t.last_success_at = current_timestamp(),
          t.consecutive_failures = 0,
          t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
          object_id, last_processed_load_date, last_watermark_value,
          last_load_type, last_run_id, last_status, last_success_at, consecutive_failures, updated_at{ins_cols})
        VALUES (
          s.object_id,
          CAST(:load_date AS DATE), {ins_wm},
          :load_type, :run_id, 'SUCCEEDED', current_timestamp(), 0, current_timestamp(){ins_vals})
        """,
        args={
            "object_id": object_id,
            "run_id": run_id,
            "load_type": load_type,
            "load_date": load_date.isoformat() if load_date else None,
            "watermark": watermark_value.isoformat(sep=" ") if watermark_value else None,
            **({"epoch": int(watermark_epoch), "wm_column": watermark_column} if watermark_epoch is not None else {}),
        },
    )


def mark_failure(spark: "SparkSession", cfg: FrameworkConfig, object_id: int, run_id: str) -> None:
    """Record a failed load. Watermarks are NOT moved, so the next run retries the same data."""
    spark.sql(
        f"""
        MERGE INTO {cfg.table('object_state')} AS t
        USING (SELECT :object_id AS object_id) AS s
        ON t.object_id = s.object_id
        WHEN MATCHED THEN UPDATE SET
          t.last_run_id = :run_id,
          t.last_status = 'FAILED',
          t.consecutive_failures = t.consecutive_failures + 1,
          t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
          object_id, last_run_id, last_status, consecutive_failures, updated_at)
        VALUES (s.object_id, :run_id, 'FAILED', 1, current_timestamp())
        """,
        args={"object_id": object_id, "run_id": run_id},
    )
