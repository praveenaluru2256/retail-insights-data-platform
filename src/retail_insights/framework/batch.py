"""Batch ids: one 5-digit number per pipeline run that loads new records (10001, 10002, ...),
stored in metadata.batch_log. A run with no new records gets no batch id (see LazyBatch).

    run_id (job run id / manual-<uuid>)  ──►  batch_id 10001  ──►  LH_BATCH_ID in every stage row
                                                              └─►  execution_log.batch_id

* Allocation is idempotent per run: asking again for the same run_id returns the same batch_id,
  so retries and re-executed cells never burn a new number.
* Numbers only go up and are never reused, even if a run fails (the failed batch stays visible).
* 5 digits: 10001 .. 99999. Running out raises an error instead of silently going to 6 digits.
* The table itself is created by sql/metadata/01_create_metadata_tables.sql (never from code).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .config import FrameworkConfig
from .run_context import RunContext

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

FIRST_BATCH_ID = 10001
LAST_BATCH_ID = 99999


def next_batch_id(current_max: int | None) -> int:
    """The id after current_max (FIRST_BATCH_ID for an empty log); raises past 99999."""
    nxt = FIRST_BATCH_ID if current_max is None else int(current_max) + 1
    if nxt < FIRST_BATCH_ID:
        nxt = FIRST_BATCH_ID
    if nxt > LAST_BATCH_ID:
        raise OverflowError(f"Batch ids exhausted: next would be {nxt} (> {LAST_BATCH_ID}, not 5 digits)")
    return nxt


@dataclass(frozen=True)
class Batch:
    batch_id: int
    run_id: str
    is_new: bool


def allocate_batch(spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext, *, attempts: int = 6) -> Batch:
    """Return the run's batch id, allocating the next 5-digit number on first call.

    Safe when several tasks of one job run (same run_id) ask at the same moment: the insert is one MERGE
    keyed on run_id, so at most one row per run is written. If two tasks commit at once, Delta rejects one
    of them (concurrent append); that task waits briefly, retries and finds the batch the other created.
    """
    import random
    import time

    table = cfg.table("batch_log")
    for attempt in range(1, attempts + 1):
        existing = spark.sql(f"SELECT batch_id FROM {table} WHERE run_id = :r", args={"r": ctx.run_id}).first()
        if existing:
            return Batch(int(existing[0]), ctx.run_id, False)
        batch_id = next_batch_id(spark.sql(f"SELECT max(batch_id) FROM {table}").first()[0])
        try:
            spark.sql(
                f"""MERGE INTO {table} t
                    USING (SELECT CAST(:b AS INT) AS batch_id, :r AS run_id) s
                    ON t.run_id = s.run_id OR t.batch_id = s.batch_id
                    WHEN NOT MATCHED THEN INSERT (batch_id, run_id, job_id, task_key, executed_by, created_at)
                      VALUES (s.batch_id, s.run_id, :j, :t, :u, current_timestamp())""",
                args={"b": batch_id, "r": ctx.run_id, "j": ctx.job_id, "t": ctx.task_key, "u": ctx.executed_by},
            )
        except Exception as exc:  # noqa: BLE001 - Delta write conflict between parallel tasks
            if "concurrent" not in str(exc).lower() or attempt == attempts:
                raise
            time.sleep(random.uniform(1, 3) * attempt)
            continue
        mine = spark.sql(f"SELECT batch_id FROM {table} WHERE run_id = :r", args={"r": ctx.run_id}).first()
        if mine:
            return Batch(int(mine[0]), ctx.run_id, int(mine[0]) == batch_id)
        # another run took that number first -> try the next one
    raise RuntimeError(f"Could not allocate a batch id for run {ctx.run_id} after {attempts} attempts")


def release_batch_if_unused(spark: "SparkSession", cfg: FrameworkConfig, batch_id: int) -> bool:
    """Delete a batch that has no SUCCEEDED execution; its failed executions keep run_id but lose batch_id."""
    used = spark.sql(
        f"SELECT count(*) FROM {cfg.table('execution_log')} WHERE batch_id = :b AND status = 'SUCCEEDED'",
        args={"b": batch_id}).first()[0]
    if used:
        return False
    is_latest = spark.sql(f"SELECT max(batch_id) = :b FROM {cfg.table('batch_log')}", args={"b": batch_id}).first()[0]
    if not is_latest:                       # never punch a hole in the middle of the sequence
        return False
    spark.sql(f"UPDATE {cfg.table('execution_log')} SET batch_id = NULL WHERE batch_id = :b", args={"b": batch_id})
    spark.sql(f"DELETE FROM {cfg.table('batch_log')} WHERE batch_id = :b", args={"b": batch_id})
    return True


class LazyBatch:
    """Allocates the run's batch id on first use only.

    Call it only when there is something to load, so a run with nothing new consumes no batch number.
    """

    def __init__(self, spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext, allocator=None):
        self._spark, self._cfg, self._ctx = spark, cfg, ctx
        self._allocate = allocator or allocate_batch
        self.batch: Batch | None = None

    def __call__(self) -> int:
        if self.batch is None:
            self.batch = self._allocate(self._spark, self._cfg, self._ctx)
        return self.batch.batch_id

    @property
    def batch_id(self) -> int | None:
        return self.batch.batch_id if self.batch else None

    def release_if_unused(self) -> bool:
        """Give the number back if the run loaded nothing under it (e.g. its only file failed).

        Keeps the rule "a batch id only when new records are loaded": the next run gets the same number.
        Returns True when the batch was released.
        """
        if self.batch is None or not self.batch.is_new:
            return False
        if release_batch_if_unused(self._spark, self._cfg, self.batch.batch_id):
            self.batch = None
            return True
        return False
