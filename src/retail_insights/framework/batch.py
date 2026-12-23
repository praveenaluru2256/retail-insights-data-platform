"""Batch ids: one 5-digit number per pipeline run that loads new records (10001, 10002, ...),
stored in metadata.batch_log. A run with no new records gets no batch id (see LazyBatch).

    run_id (job run id / manual-<uuid>)  ──►  batch_id 10001  ──►  LH_BATCH_ID in every stage row
                                                              └─►  execution_log.batch_id

* Allocation is idempotent per run: asking again for the same run_id returns the same batch_id,
  so retries and re-executed cells never burn a new number.
* Numbers only go up and are never reused, even if a run fails (the failed batch stays visible).
* 5 digits: 10001 .. 99999. Running out raises an error instead of silently going to 6 digits.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .config import FrameworkConfig
from .schema_evolution import ColumnSpec
from .run_context import RunContext

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

FIRST_BATCH_ID = 10001
LAST_BATCH_ID = 99999

BATCH_LOG_COMMENT = "One row per run that loaded new records: maps the run id to its 5-digit batch id (LH_BATCH_ID)"
BATCH_LOG_COLUMNS = [
    ColumnSpec("batch_id", "INT NOT NULL",
               "5-digit batch number (10001, 10002, ...), one per run that loaded new records; = LH_BATCH_ID"),
    ColumnSpec("run_id", "STRING NOT NULL",
               "Workflow / notebook run id the batch belongs to (= execution_log.run_id)"),
    ColumnSpec("job_id", "STRING", "Databricks job id, NULL for interactive runs"),
    ColumnSpec("task_key", "STRING", "Databricks task key, NULL for interactive runs"),
    ColumnSpec("executed_by", "STRING", "User or service principal that started the run"),
    ColumnSpec("created_at", "TIMESTAMP NOT NULL", "When the batch id was allocated"),
]
BATCH_LOG_DDL = (
    "\nCREATE TABLE IF NOT EXISTS {table} (\n"
    + "".join(f"  {c.name:<12} {c.data_type:<18} COMMENT '{c.comment}',\n" for c in BATCH_LOG_COLUMNS)
    + "  CONSTRAINT pk_batch_log PRIMARY KEY (batch_id)\n)\n"
    + f"COMMENT '{BATCH_LOG_COMMENT}'\n"
)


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


def ensure_batch_log(spark: "SparkSession", cfg: FrameworkConfig) -> None:
    """Create metadata.batch_log if missing and keep its descriptions identical to the DDL."""
    from .schema_evolution import sync_column_comments

    table = cfg.table("batch_log")
    spark.sql(BATCH_LOG_DDL.format(table=table))
    spark.sql(f"COMMENT ON TABLE {table} IS '{BATCH_LOG_COMMENT}'")
    sync_column_comments(spark, table, BATCH_LOG_COLUMNS)


def allocate_batch(spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext) -> Batch:
    """Return the run's batch id, allocating the next 5-digit number on first call."""
    table = cfg.table("batch_log")
    ensure_batch_log(spark, cfg)
    existing = spark.sql(f"SELECT batch_id FROM {table} WHERE run_id = :r", args={"r": ctx.run_id}).first()
    if existing:
        return Batch(int(existing[0]), ctx.run_id, False)

    current = spark.sql(f"SELECT max(batch_id) FROM {table}").first()[0]
    batch_id = next_batch_id(current)
    spark.sql(
        f"""INSERT INTO {table} (batch_id, run_id, job_id, task_key, executed_by, created_at)
            VALUES (:b, :r, :j, :t, :u, current_timestamp())""",
        args={"b": batch_id, "r": ctx.run_id, "j": ctx.job_id, "t": ctx.task_key, "u": ctx.executed_by},
    )
    # Guard against two runs allocating at the same moment (PK constraints are informational).
    dupes = spark.sql(f"SELECT count(*) FROM {table} WHERE batch_id = :b", args={"b": batch_id}).first()[0]
    if dupes != 1:
        raise RuntimeError(f"batch_id {batch_id} was allocated twice; re-run to get a new batch id")
    return Batch(batch_id, ctx.run_id, True)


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

    Pass the instance as get_batch_id to load_object_to_stage: if no object has new files, it is
    never called and no batch number is consumed.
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
