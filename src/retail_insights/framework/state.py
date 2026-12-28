# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Watermark and progress management in metadata.object_state: one row per object and layer.

Columns: object_id, object_name, layer, delta_column, watermark, last_load_date, last_loaded_run_id,
last_success_at, consecutive_failures, updated_at. Key: (object_id, layer).
watermark = highest delta column value loaded into that layer, in epoch milliseconds (UTC), e.g. 1798388994000.
Each layer keeps its own watermark (STAGE: the source delta column; BRONZE and later: what they read from the layer
below). The outcome of the last execution (SUCCESS / FAILED / ERROR / RELOAD) is object_config.last_execution_status.
"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING, Any

from .naming import lower_keys, up
from .config import FrameworkConfig
from .execution import Layer
from .retry import with_conflict_retry
from .run_context import processing_date

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


def _layer(layer: str) -> str:
    layer = (layer or "").upper()
    if layer not in Layer.ALL:
        raise ValueError(f"layer must be one of {Layer.ALL}, not {layer!r}")
    return layer


def get_state(spark: "SparkSession", cfg: FrameworkConfig, object_id: int, layer: str) -> dict[str, Any]:
    """Return the object's state row for a layer (an empty state if it has never been loaded there)."""
    rows = spark.sql(
        f"SELECT * FROM {cfg.table('object_state')} WHERE object_id = :object_id AND layer = :layer",
        args={"object_id": object_id, "layer": _layer(layer)},
    ).collect()
    if rows:
        return lower_keys(rows[0].asDict())
    return {
        "object_id": object_id, "object_name": None, "layer": _layer(layer), "delta_column": None,
        "watermark": None, "last_load_date": None, "last_loaded_run_id": None, "last_success_at": None,
        "consecutive_failures": 0,
    }


def _source(cfg: FrameworkConfig) -> str:
    """MERGE source: the object's row for the layer in object_config (one row per object and layer)."""
    return (f"(SELECT object_id, object_name, layer FROM {cfg.table('object_config')} "
            f"WHERE object_id = :object_id AND layer = :layer) AS s")


def mark_success(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    object_id: int,
    layer: str,
    run_id: str,
    load_date: date | None,
    watermark: int | None = None,
    delta_column: str | None = None,
) -> None:
    """Record a successful load of the object into `layer` and set its watermark.

    watermark (epoch milliseconds) is SET as given, and delta_column to the column it came from. The load computes it
    from the table it is filling (0 for an empty or reloaded table, then the max delta column loaded), so the state
    always matches what the table holds. watermark None leaves it unchanged.
    load_date: STAGE passes the processing date of the delivery (its archive folder); the other layers pass None and
    get today's date in the platform time zone, so last_load_date is filled in every layer.
    """
    load_date = load_date or processing_date(None, cfg.timezone)
    with_conflict_retry(lambda: spark.sql(
        f"""
        MERGE INTO {cfg.table('object_state')} AS t
        USING {_source(cfg)}
        ON t.object_id = s.object_id AND t.layer = s.layer
        WHEN MATCHED THEN UPDATE SET
          t.object_name = s.object_name,
          t.watermark = coalesce(CAST(:watermark AS BIGINT), t.watermark),
          t.delta_column = coalesce(:delta_column, t.delta_column),
          t.last_load_date = greatest(t.last_load_date, CAST(:load_date AS DATE)),
          t.last_loaded_run_id = :run_id,
          t.last_success_at = current_timestamp(),
          t.consecutive_failures = 0,
          t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
          object_id, object_name, layer, delta_column, watermark, last_load_date,
          last_loaded_run_id, last_success_at, consecutive_failures, updated_at)
        VALUES (
          s.object_id, s.object_name, s.layer, :delta_column, CAST(:watermark AS BIGINT), CAST(:load_date AS DATE),
          :run_id, current_timestamp(), 0, current_timestamp())
        """,
        args={
            "object_id": object_id,
            "layer": _layer(layer),
            "run_id": str(run_id),
            "load_date": load_date.isoformat() if load_date else None,
            "watermark": int(watermark) if watermark is not None else None,
            "delta_column": up(delta_column),
        },
    ), what=f"object_state watermark of object {object_id} ({_layer(layer)})")


def mark_failure(spark: "SparkSession", cfg: FrameworkConfig, object_id: int, layer: str) -> None:
    """Record a failed load into `layer`. The watermark is NOT moved, so the next run retries the same data."""
    with_conflict_retry(lambda: spark.sql(
        f"""
        MERGE INTO {cfg.table('object_state')} AS t
        USING {_source(cfg)}
        ON t.object_id = s.object_id AND t.layer = s.layer
        WHEN MATCHED THEN UPDATE SET
          t.consecutive_failures = t.consecutive_failures + 1,
          t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (object_id, object_name, layer, consecutive_failures, updated_at)
        VALUES (s.object_id, s.object_name, s.layer, 1, current_timestamp())
        """,
        args={"object_id": object_id, "layer": _layer(layer)},
    ), what=f"object_state failure count of object {object_id} ({_layer(layer)})")
