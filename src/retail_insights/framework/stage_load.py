"""Phase 4.3 - load new valid landing files into the Stage tables.

Per object, in delivery order (load_date, full before incremental), into
stage_<system_of_record>.<object>:

    landing file ──► read as delivered (every business value as STRING)
                 ──► column standard (UPPER CASE names) + the 12 LH columns (LH_DELIVERY_MODE = the table's mode)
                 ──► APPEND under the run's batch id (LH_BATCH_ID)
                 ──► execution_log row per file (batch_id, counts, watermark), object_state advanced

Batches:
    * A run gets a batch id only if it has at least one new file (LazyBatch). No new records ->
      no new batch id.
    * Rows of earlier batches are never replaced: each batch's rows stay with their LH_BATCH_ID.
    * reload_all is the only exception: an explicit rebuild of the table from every valid file.

A file is pending when the stage table does not hold it yet (no rows with its LH_SOURCE_FILE_PATH), wherever
it sits: new files in raw/, or - after a rebuild or reset - files already in archive/ (catch-up). After the
load, files that SUCCEEDED (execution_log) are moved raw/ -> archive/ (archive_loaded_files).
If a file fails after its retries, the object's later files are not loaded, so deliveries are
never applied out of order.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Callable, Iterable

from .config import FrameworkConfig, ObjectConfig
from .execution import ExecutionLogger, Layer, Status
from .landing import LandingFile, delivery_order, move_to_archive
from .pipeline import LoadOutcome, run_object_load
from .run_context import RunContext
from .schema_evolution import ColumnSpec, ensure_columns
from .stage import (
    LH_STAGE_COLUMN_NAMES, DeliveryMode, business_column_comment, resolve_delivery_mode, stage_business_columns,
    stage_column_sources,
)

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession


# ---------------------------------------------------------------------------- pure helpers
def pending_files(files: Iterable[LandingFile], loaded: set[str], reload: bool = False) -> list[LandingFile]:
    """Files still to load, in delivery order. Identity = path under raw/ (also for archived files).

    loaded = the paths the stage table already holds (LH_SOURCE_FILE_PATH). reload=True returns every file.
    """
    unique: dict[str, LandingFile] = {}
    for f in files:                       # same delivery in raw/ and archive/ -> keep the raw/ copy
        if f.raw_rel_path not in unique or f.area == "raw":
            unique[f.raw_rel_path] = f
    files = delivery_order(list(unique.values()))
    if reload:
        return files
    return [f for f in files if f.raw_rel_path not in loaded]


def files_in_table(spark: "SparkSession", stage_table: str) -> set[str]:
    """Landing files (raw/... paths) the stage table already holds rows for."""
    rows = spark.sql(f"SELECT DISTINCT LH_SOURCE_FILE_PATH FROM {stage_table} "
                     f"WHERE LH_SOURCE_FILE_PATH IS NOT NULL").collect()
    return {r[0] for r in rows}


def archive_loaded_files(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig,
                         files: Iterable[LandingFile]) -> dict[str, str]:
    """Move files in raw/ that are loaded (SUCCEEDED in execution_log) to archive/. Returns rel_path -> dest.

    A file that failed stays in raw/, so the next run picks it up again (recovery).
    """
    loaded = loaded_files(spark, cfg, obj)
    return {f.rel_path: move_to_archive(cfg, f) for f in files if f.area == "raw" and f.raw_rel_path in loaded}


def loaded_files(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig) -> set[str]:
    rows = spark.sql(
        f"""SELECT DISTINCT source_file FROM {cfg.table('execution_log')}
            WHERE object_id = :oid AND layer = :layer AND status = 'SUCCEEDED' AND source_file IS NOT NULL""",
        args={"oid": obj.object_id, "layer": Layer.STAGE},
    ).collect()
    return {r[0] for r in rows}


# ---------------------------------------------------------------------------- spark helpers
def read_as_delivered(spark: "SparkSession", path: str, fmt: str) -> "DataFrame":
    """Read one file with every column as STRING and add _src_row_num (1 = first data row)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if fmt == "csv":
        df = (spark.read.option("header", True).option("inferSchema", False)
              .option("quote", '"').option("escape", '"').option("multiLine", True).csv(path))
    elif fmt == "json":
        df = spark.read.option("primitivesAsString", True).json(path)
    elif fmt == "parquet":
        df = spark.read.parquet(path)
    else:
        raise ValueError(f"Unsupported source format '{fmt}'")
    df = df.select([F.col(f"`{c}`").cast("string").alias(c) for c in df.columns])
    # A single file is read in file order; monotonically_increasing_id keeps that order.
    return (df.withColumn("_mid", F.monotonically_increasing_id())
              .withColumn("_src_row_num", F.row_number().over(Window.orderBy("_mid")).cast("bigint"))
              .drop("_mid"))


def add_lh_columns(df: "DataFrame", obj: ObjectConfig, *, batch_id: int, delivery_mode: str,
                   business_columns: list[str], row_offset: int = 0,
                   source_file: LandingFile | None = None) -> "DataFrame":
    """Return the stage layout: 12 LH columns first, then business columns (missing ones NULL).

    LH values are derived from the raw source columns (cdc_op, cdc_ts, updated_at) before the
    business column standard renames / drops them (see stage.stage_business_columns). Source column
    names are matched case-insensitively; stage names are UPPER CASE.
    """
    from pyspark.sql import functions as F

    present = {c.lower(): c for c in df.columns if c != "_src_row_num"}
    ts_cols = [present[c.lower()] for c in obj.change_ts_columns if c.lower() in present]
    change_ts = (F.coalesce(*[F.expr(f"try_cast(`{c}` AS TIMESTAMP)") for c in ts_cols])
                 if ts_cols else F.lit(None).cast("timestamp"))
    op_col = present.get((obj.cdc_op_column or "").lower())
    delete_flag = (F.coalesce(F.upper(F.trim(F.col(f"`{op_col}`"))) == F.lit((obj.cdc_delete_value or "D").upper()),
                              F.lit(False))
                   if op_col else F.lit(False))
    f = source_file
    lh = [
        (F.col("_src_row_num") + F.lit(row_offset)).cast("bigint").alias("LH_ROW_ID"),
        F.lit(int(batch_id)).cast("int").alias("LH_BATCH_ID"),
        F.col("_src_row_num").alias("LH_SOURCE_ROW_NUM"),
        F.lit(obj.source_system).alias("LH_SOURCE_SYSTEM"),
        F.lit(obj.object_name).alias("LH_SOURCE_FILE_NAME"),
        change_ts.alias("LH_SRC_CHANGE_DTS"),
        delete_flag.alias("LH_DELETE_FLAG"),
        F.lit(delivery_mode).alias("LH_DELIVERY_MODE"),
        F.lit(f.raw_rel_path if f else None).cast("string").alias("LH_SOURCE_FILE_PATH"),
        F.lit(f.load_date if f else None).cast("date").alias("LH_LOAD_DATE"),
        F.lit((f.load_type or "").upper() or None if f else None).cast("string").alias("LH_LOAD_TYPE"),
        F.current_timestamp().alias("LH_LOADED_DTS"),
    ]
    def business(col: str):
        sources = [present[src] for src in stage_column_sources(col) if src in present]
        if not sources:
            return F.lit(None).cast("string").alias(col)
        expr = F.col(f"`{sources[0]}`") if len(sources) == 1 else F.coalesce(*[F.col(f"`{x}`") for x in sources])
        return expr.cast("string").alias(col)

    biz = [business(c) for c in business_columns]
    out = df.select(*lh, *biz)
    assert out.columns[: len(LH_STAGE_COLUMN_NAMES)] == LH_STAGE_COLUMN_NAMES
    return out


# ---------------------------------------------------------------------------- orchestration
@dataclass
class ObjectStageResult:
    object_name: str
    files_pending: int = 0
    files_loaded: int = 0
    rows_loaded: int = 0
    rows_flagged_deleted: int = 0
    status: str = Status.SKIPPED
    batch_id: int | None = None
    outcomes: list[LoadOutcome] = field(default_factory=list)
    message: str | None = None


def load_object_to_stage(spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext, obj: ObjectConfig,
                         files: list[LandingFile], *, stage_table: str, business_columns: list[str],
                         reload: bool = False,
                         get_batch_id: Callable[[], int] | None = None) -> ObjectStageResult:
    """Load the object's new valid files (already checked in 4.2) into its stage table.

    * A batch id is requested (get_batch_id) only when there is at least one new file, so a run
      that finds nothing new does not consume a batch number.
    * Pending = files the table does not hold yet (LH_SOURCE_FILE_PATH), in raw/ or archive/.
    * New rows are APPENDED: rows of earlier batches keep their LH_BATCH_ID. LH_ROW_ID continues
      from the table's current maximum, so it stays unique within the table.
    * reload=True is an explicit rebuild: the table is replaced by every valid file (raw/ + archive/).
    """
    from pyspark.sql import functions as F

    result = ObjectStageResult(obj.object_name)
    empty = spark.table(stage_table).limit(1).count() == 0
    # An empty table (new or rebuilt) is filled from every valid file; nothing to replace.
    todo = pending_files(files, set() if (reload or empty) else files_in_table(spark, stage_table), reload or empty)
    result.files_pending = len(todo)
    if not todo:
        with ExecutionLogger(spark, cfg, ctx, obj, Layer.STAGE) as ex:
            ex.skip("No new files to load - no batch id used")
        result.message = "no new files"
        return result

    if get_batch_id is not None:
        ctx = ctx.with_batch(get_batch_id())
    if ctx.batch_id is None:
        raise ValueError("No batch id: pass get_batch_id (e.g. LazyBatch) or a ctx with batch_id")
    batch_id = ctx.batch_id
    result.batch_id = batch_id

    if reload and not empty:
        row_offset = 0
    else:
        row_offset = int(spark.sql(f"SELECT coalesce(max(LH_ROW_ID), 0) FROM {stage_table}").first()[0])
    written: dict[str, int] = {}
    for i, f in enumerate(todo):
        mode = resolve_delivery_mode(obj, f.load_type or "incremental")
        replace = reload and not empty and i == 0          # only an explicit rebuild replaces rows

        def work(ex: ExecutionLogger, f: LandingFile = f, mode: str = mode, replace: bool = replace) -> None:
            raw = read_as_delivered(spark, f.path, obj.source_format)
            wanted = stage_business_columns([c for c in raw.columns if c != "_src_row_num"])
            new_cols = [c for c in wanted if c not in business_columns]
            if new_cols:  # schema drift: add at the end, LH block stays first
                ensure_columns(spark, stage_table,
                               [ColumnSpec(c, "STRING", business_column_comment(c)) for c in new_cols])
                business_columns.extend(new_cols)
            df = add_lh_columns(raw, obj, batch_id=batch_id, delivery_mode=mode,
                                business_columns=business_columns, row_offset=row_offset, source_file=f)
            writer = df.writeTo(stage_table)
            if replace:
                writer.overwrite(F.lit(True))   # explicit rebuild (reload_all): atomic replace
            else:
                if ex.attempt > 1:  # retry-safe: remove what a failed earlier attempt may have written
                    spark.sql(f"DELETE FROM {stage_table} WHERE LH_BATCH_ID = :b AND LH_ROW_ID > :lo",
                              args={"b": batch_id, "lo": row_offset})
                writer.append()                 # earlier batches are never replaced
            stats = spark.sql(
                f"""SELECT count(*) AS n, count_if(LH_DELETE_FLAG) AS d, max(LH_SRC_CHANGE_DTS) AS wm
                    FROM {stage_table} WHERE LH_BATCH_ID = :b AND LH_ROW_ID > :lo""",
                args={"b": batch_id, "lo": row_offset},
            ).first()
            ex.counts.read = ex.counts.inserted = int(stats["n"])
            ex.counts.deleted = int(stats["d"])       # rows the source flagged as deleted
            ex.watermark_after = stats["wm"] if mode == DeliveryMode.INCREMENTAL else None
            ex.message = f"{mode} delivery -> {stage_table} batch {batch_id} ({'rebuild' if replace else 'append'})"
            written[f.raw_rel_path] = ex.counts.inserted

        outcome = run_object_load(spark, cfg, ctx, obj, layer=Layer.STAGE, work=work,
                                  load_type=f.load_type, load_date=f.load_date, source_file=f.raw_rel_path)
        result.outcomes.append(outcome)
        if outcome.status != Status.SUCCEEDED:
            result.status = Status.FAILED
            result.message = f"stopped at {f.file_name}: {outcome.message}"
            return result
        result.files_loaded += 1
        row_offset += written[f.raw_rel_path]

    totals = spark.sql(f"SELECT count(*) n, count_if(LH_DELETE_FLAG) d FROM {stage_table} WHERE LH_BATCH_ID = :b",
                       args={"b": batch_id}).first()
    result.rows_loaded, result.rows_flagged_deleted = int(totals["n"]), int(totals["d"])
    result.status = Status.SUCCEEDED
    return result
