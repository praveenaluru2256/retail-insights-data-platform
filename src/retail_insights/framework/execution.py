"""Execution logging: one metadata.execution_log row per object, layer and file / attempt (11 columns)."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import TYPE_CHECKING

from .config import FrameworkConfig, ObjectConfig
from .run_context import RunContext

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


class Layer:
    STAGE = "STAGE"
    BRONZE = "BRONZE"
    SILVER = "SILVER"
    GOLD = "GOLD"


class Status:
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


@dataclass
class RowCounts:
    read: int = 0
    inserted: int = 0
    updated: int = 0
    deleted: int = 0
    rejected: int = 0


@dataclass
class ExecutionLogger:
    """Context manager that writes a RUNNING row on entry and finalises it on exit.

    Usage:
        with ExecutionLogger(spark, cfg, ctx, obj, Layer.BRONZE, load_type="incremental",
                             load_date=d, source_file=path, attempt=1) as ex:
            ... do the work ...
            ex.counts.read = df.count()
            ex.counts.inserted = 120
            ex.watermark_after = max_ts

    * Normal exit          -> SUCCEEDED
    * ex.skip("reason")    -> SKIPPED (e.g. no new files)
    * Exception            -> FAILED with the error message, exception re-raised
    """

    spark: "SparkSession"
    cfg: FrameworkConfig
    ctx: RunContext
    obj: ObjectConfig
    layer: str
    load_type: str | None = None
    load_date: date | None = None
    source_file: str | None = None
    attempt: int = 1
    watermark_before: datetime | None = None
    watermark_after: datetime | None = None
    watermark_epoch_before: int | None = None   # stage delta-column watermark (epoch milliseconds) used as filter
    watermark_epoch_after: int | None = None    # max delta column loaded (epoch milliseconds)
    rows_filtered: int | None = None            # stage rows skipped because delta column <= watermark
    batch_used: bool = True                     # False: nothing written, so the row does not hold the batch id
    execution_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    counts: RowCounts = field(default_factory=RowCounts)
    status: str = Status.RUNNING
    message: str | None = None
    _t0: float = 0.0

    # ------------------------------------------------------------------ lifecycle
    # metadata.execution_log columns: object_id, object_name, execution_id, run_id, layer, status, start_ts, end_ts,
    # rows_inserted, rows_updated, rows_deleted. Everything else on this object (source file, batch, watermarks,
    # rows read / filtered, message) stays in memory for the caller; files are reconciled in dq_results.
    def __enter__(self) -> "ExecutionLogger":
        self._t0 = time.monotonic()
        self.spark.sql(
            f"""
            INSERT INTO {self.cfg.table('execution_log')}
              (object_id, object_name, execution_id, run_id, layer, status, start_ts)
            VALUES (:object_id, :object_name, :execution_id, :run_id, :layer, 'RUNNING', current_timestamp())
            """,
            args={
                "object_id": self.obj.object_id,
                "object_name": self.obj.object_name,
                "execution_id": self.execution_id,
                "run_id": self.ctx.run_id,
                "layer": self.layer,
            },
        )
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc is not None:
            self.status = Status.FAILED
            self.message = f"{exc_type.__name__}: {exc}"[:4000]
        elif self.status == Status.RUNNING:
            self.status = Status.SUCCEEDED
        self._finish()
        return False  # never swallow exceptions

    def skip(self, reason: str) -> None:
        self.status = Status.SKIPPED
        self.message = reason

    # ------------------------------------------------------------------ internals
    def _finish(self) -> None:
        c = self.counts
        self.spark.sql(
            f"""
            UPDATE {self.cfg.table('execution_log')} SET
              status = :status,
              end_ts = current_timestamp(),
              rows_inserted = :rows_inserted, rows_updated = :rows_updated, rows_deleted = :rows_deleted
            WHERE execution_id = :execution_id
            """,
            args={
                "status": self.status,
                "rows_inserted": c.inserted, "rows_updated": c.updated, "rows_deleted": c.deleted,
                "execution_id": self.execution_id,
            },
        )


def _ts(value: datetime | None) -> str | None:
    return value.isoformat(sep=" ") if value else None
