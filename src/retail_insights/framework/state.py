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
        "object_id": object_id, "last_full_load_date": None, "last_processed_load_date": None,
        "last_watermark_value": None, "last_load_type": None, "last_run_id": None,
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
) -> None:
    """Advance watermarks after a successful load.

    Watermarks only move forward: GREATEST() keeps the higher value, so re-running an old
    load_date (recovery / replay) can never move the watermark backwards.
    """
    spark.sql(
        f"""
        MERGE INTO {cfg.table('object_state')} AS t
        USING (SELECT :object_id AS object_id) AS s
        ON t.object_id = s.object_id
        WHEN MATCHED THEN UPDATE SET
          t.last_full_load_date = CASE WHEN :load_type = 'full'
                                       THEN greatest(t.last_full_load_date, CAST(:load_date AS DATE))
                                       ELSE t.last_full_load_date END,
          t.last_processed_load_date = greatest(t.last_processed_load_date, CAST(:load_date AS DATE)),
          t.last_watermark_value = greatest(t.last_watermark_value, CAST(:watermark AS TIMESTAMP)),
          t.last_load_type = :load_type,
          t.last_run_id = :run_id,
          t.last_status = 'SUCCEEDED',
          t.last_success_at = current_timestamp(),
          t.consecutive_failures = 0,
          t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
          object_id, last_full_load_date, last_processed_load_date, last_watermark_value,
          last_load_type, last_run_id, last_status, last_success_at, consecutive_failures, updated_at)
        VALUES (
          s.object_id,
          CASE WHEN :load_type = 'full' THEN CAST(:load_date AS DATE) END,
          CAST(:load_date AS DATE), CAST(:watermark AS TIMESTAMP),
          :load_type, :run_id, 'SUCCEEDED', current_timestamp(), 0, current_timestamp())
        """,
        args={
            "object_id": object_id,
            "run_id": run_id,
            "load_type": load_type,
            "load_date": load_date.isoformat() if load_date else None,
            "watermark": watermark_value.isoformat(sep=" ") if watermark_value else None,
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
