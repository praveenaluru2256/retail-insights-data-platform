"""Execution logging: one metadata.execution_log row per object, layer and attempt."""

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
    watermark_epoch_before: int | None = None   # stage delta-column watermark (epoch seconds) used as filter
    watermark_epoch_after: int | None = None    # max delta column loaded (epoch seconds)
    rows_filtered: int | None = None            # stage rows skipped because delta column <= watermark
    batch_used: bool = True                     # False: nothing written, so the row does not hold the batch id
    execution_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    counts: RowCounts = field(default_factory=RowCounts)
    status: str = Status.RUNNING
    message: str | None = None
    _t0: float = 0.0

    # ------------------------------------------------------------------ lifecycle
    def __enter__(self) -> "ExecutionLogger":
        self._t0 = time.monotonic()
        self.spark.sql(
            f"""
            INSERT INTO {self.cfg.table('execution_log')}
              (execution_id, run_id, batch_id, object_id, object_name, layer, load_type, load_date, source_file,
               attempt, status, start_ts, watermark_before, job_id, task_key, executed_by)
            VALUES (:execution_id, :run_id, :batch_id, :object_id, :object_name, :layer, :load_type,
                    CAST(:load_date AS DATE), :source_file, :attempt, 'RUNNING', current_timestamp(),
                    CAST(:watermark_before AS TIMESTAMP), :job_id, :task_key, :executed_by)
            """,
            args={
                "execution_id": self.execution_id,
                "run_id": self.ctx.run_id,
                "batch_id": self.ctx.batch_id,
                "object_id": self.obj.object_id,
                "object_name": self.obj.object_name,
                "layer": self.layer,
                "load_type": self.load_type,
                "load_date": self.load_date.isoformat() if self.load_date else None,
                "source_file": self.source_file,
                "attempt": self.attempt,
                "watermark_before": _ts(self.watermark_before),
                "job_id": self.ctx.job_id,
                "task_key": self.ctx.task_key,
                "executed_by": self.ctx.executed_by,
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
        # Stage-only columns (added by get_increment_stage); written only when set, so other layers are unaffected.
        sets, extra_args = [], {}
        if self.watermark_epoch_before is not None or self.watermark_epoch_after is not None:
            sets += ["watermark_before = coalesce(CAST(:watermark_before AS TIMESTAMP), watermark_before)",
                     "watermark_epoch_before = :wm_epoch_before", "watermark_epoch_after = :wm_epoch_after"]
            extra_args.update(watermark_before=_ts(self.watermark_before),
                              wm_epoch_before=self.watermark_epoch_before, wm_epoch_after=self.watermark_epoch_after)
        if self.rows_filtered is not None:
            sets.append("rows_filtered = :rows_filtered")
            extra_args["rows_filtered"] = self.rows_filtered
        if not self.batch_used:
            sets.append("batch_id = NULL")
        extra = "".join(f",\n              {x}" for x in sets)
        self.spark.sql(
            f"""
            UPDATE {self.cfg.table('execution_log')} SET
              status = :status,
              end_ts = current_timestamp(),
              duration_seconds = :duration,
              rows_read = :rows_read, rows_inserted = :rows_inserted, rows_updated = :rows_updated,
              rows_deleted = :rows_deleted, rows_rejected = :rows_rejected,
              watermark_after = CAST(:watermark_after AS TIMESTAMP),
              message = :message{extra}
            WHERE execution_id = :execution_id
            """,
            args={
                "status": self.status,
                "duration": round(time.monotonic() - self._t0, 3),
                "rows_read": c.read, "rows_inserted": c.inserted, "rows_updated": c.updated,
                "rows_deleted": c.deleted, "rows_rejected": c.rejected,
                "watermark_after": _ts(self.watermark_after),
                "message": self.message,
                "execution_id": self.execution_id,
                **extra_args,
            },
        )


def _ts(value: datetime | None) -> str | None:
    return value.isoformat(sep=" ") if value else None
