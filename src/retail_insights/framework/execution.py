# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Execution logging: one metadata.execution_log row per object, layer and execution (stage: per file).

execution_log columns: object_id, object_name, execution_id, run_id, layer, status, start_ts, end_ts,
rows_inserted, rows_updated, rows_deleted.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .config import FrameworkConfig, ObjectConfig
from .run_context import RunContext
from .naming import up

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


class Layer:
    STAGE = "STAGE"
    BRONZE = "BRONZE"
    SILVER = "SILVER"
    GOLD = "GOLD"
    ALL = (STAGE, BRONZE, SILVER, GOLD)


class Status:
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


@dataclass
class RowCounts:
    inserted: int = 0
    updated: int = 0
    deleted: int = 0


@dataclass
class ExecutionLogger:
    """Context manager that writes a RUNNING row on entry and finalises it on exit.

    Usage:
        with ExecutionLogger(spark, cfg, ctx, obj, Layer.STAGE) as ex:
            ... do the work ...
            ex.counts.inserted = 120

    * Normal exit          -> SUCCEEDED
    * ex.skip()            -> SKIPPED (e.g. nothing to do)
    * Exception            -> FAILED, exception re-raised
    """

    spark: "SparkSession"
    cfg: FrameworkConfig
    ctx: RunContext
    obj: ObjectConfig
    layer: str
    execution_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    counts: RowCounts = field(default_factory=RowCounts)
    status: str = Status.RUNNING

    def __enter__(self) -> "ExecutionLogger":
        self.spark.sql(
            f"""
            INSERT INTO {self.cfg.table('execution_log')}
              (object_id, object_name, execution_id, run_id, layer, status, start_ts)
            VALUES (:object_id, :object_name, :execution_id, :run_id, :layer, 'RUNNING', current_timestamp())
            """,
            args={
                "object_id": self.obj.object_id,
                "object_name": up(self.obj.object_name),
                "execution_id": self.execution_id,
                "run_id": self.ctx.run_id,
                "layer": up(self.layer),
            },
        )
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc is not None:
            self.status = Status.FAILED
        elif self.status == Status.RUNNING:
            self.status = Status.SUCCEEDED
        self._finish()
        return False  # never swallow exceptions

    def skip(self) -> None:
        self.status = Status.SKIPPED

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
                "status": up(self.status),
                "rows_inserted": c.inserted, "rows_updated": c.updated, "rows_deleted": c.deleted,
                "execution_id": self.execution_id,
            },
        )
