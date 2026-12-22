"""Phase 4.3 - load valid landing files into the Stage tables.

Per object, in delivery order (load_date, full before incremental), into
stage_<system_of_record>.<object>. Each table has ONE delivery mode:

    INCREMENTAL    first file of the run OVERWRITES, later files APPEND
                   -> the table holds every delivery of the run (baseline + changes)
    FULL_SNAPSHOT  every file OVERWRITES
                   -> the table holds the latest complete snapshot

    landing file ──► read as delivered (every business value as STRING)
                 ──► add the 9 LH columns (lh_delivery_mode = the table's mode)
                 ──► write as above
                 ──► execution_log row per file (counts, watermark), object_state advanced
A file already loaded successfully (execution_log, layer STAGE, SUCCEEDED) is not loaded again
unless reload=True or the stage table is empty. If a file fails after its retries, the object's later files are not loaded,
so deliveries are never applied out of order.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Iterable

from .config import FrameworkConfig, ObjectConfig
from .execution import ExecutionLogger, Layer, Status
from .landing import LandingFile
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
    """Files still to load, keeping delivery order."""
    return [f for f in files if reload or f.rel_path not in loaded]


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
                   business_columns: list[str], row_offset: int = 0) -> "DataFrame":
    """Return the stage layout: 9 LH columns first, then business columns (missing ones NULL).

    LH values are derived from the raw source columns (cdc_op, cdc_ts, updated_at) before the
    business column standard renames / drops them (see stage.stage_business_columns).
    """
    from pyspark.sql import functions as F

    present = set(df.columns)
    ts_cols = [c for c in obj.change_ts_columns if c in present]
    change_ts = (F.coalesce(*[F.expr(f"try_cast(`{c}` AS TIMESTAMP)") for c in ts_cols])
                 if ts_cols else F.lit(None).cast("timestamp"))
    op_col = obj.cdc_op_column
    delete_flag = (F.coalesce(F.upper(F.trim(F.col(op_col))) == F.lit((obj.cdc_delete_value or "D").upper()),
                              F.lit(False))
                   if op_col and op_col in present else F.lit(False))

    lh = [
        (F.col("_src_row_num") + F.lit(row_offset)).cast("bigint").alias("lh_row_id"),
        F.lit(int(batch_id)).cast("int").alias("lh_batch_id"),
        F.col("_src_row_num").alias("lh_source_row_num"),
        F.lit(obj.source_system).alias("lh_source_system"),
        F.lit(obj.object_name).alias("lh_source_file_name"),
        change_ts.alias("lh_src_change_dts"),
        delete_flag.alias("lh_delete_flag"),
        F.lit(delivery_mode).alias("lh_delivery_mode"),
        F.current_timestamp().alias("lh_loaded_dts"),
    ]
    def business(col: str):
        sources = [src for src in stage_column_sources(col) if src in present]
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
    outcomes: list[LoadOutcome] = field(default_factory=list)
    message: str | None = None


def load_object_to_stage(spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext, obj: ObjectConfig,
                         files: list[LandingFile], *, stage_table: str, business_columns: list[str],
                         reload: bool = False) -> ObjectStageResult:
    """Load the object's valid files (already checked in 4.2) into its stage table."""
    from pyspark.sql import functions as F

    if ctx.batch_id is None:
        raise ValueError("ctx.batch_id is not set: call allocate_batch() and ctx.with_batch() first")
    batch_id = ctx.batch_id
    result = ObjectStageResult(obj.object_name)
    # A new or emptied stage table (e.g. after a re-structure) is always rebuilt from every valid file.
    if not reload and spark.table(stage_table).limit(1).count() == 0:
        reload = True
    todo = pending_files(files, set() if reload else loaded_files(spark, cfg, obj), reload)
    result.files_pending = len(todo)
    if not todo:
        with ExecutionLogger(spark, cfg, ctx, obj, Layer.STAGE) as ex:
            ex.skip("No new files to load")
        result.message = "no new files"
        return result

    row_offset = 0
    written: dict[str, int] = {}
    for i, f in enumerate(todo):
        mode = resolve_delivery_mode(obj, f.load_type or "incremental")
        first = i == 0 or mode == DeliveryMode.FULL_SNAPSHOT   # snapshot: every delivery replaces
        if first:
            row_offset = 0

        def work(ex: ExecutionLogger, f: LandingFile = f, mode: str = mode, first: bool = first) -> None:
            raw = read_as_delivered(spark, f.path, obj.source_format)
            wanted = stage_business_columns([c for c in raw.columns if c != "_src_row_num"])
            new_cols = [c for c in wanted if c not in business_columns]
            if new_cols:  # schema drift: add at the end, LH block stays first
                ensure_columns(spark, stage_table,
                               [ColumnSpec(c, "STRING", business_column_comment(c)) for c in new_cols])
                business_columns.extend(new_cols)
            df = add_lh_columns(raw, obj, batch_id=batch_id, delivery_mode=mode,
                                business_columns=business_columns, row_offset=row_offset)
            writer = df.writeTo(stage_table)
            if first:
                writer.overwrite(F.lit(True))   # atomic replace
            else:
                if ex.attempt > 1:  # retry-safe: remove what a failed earlier attempt may have written
                    spark.sql(f"DELETE FROM {stage_table} WHERE lh_batch_id = :b AND lh_row_id > :lo",
                              args={"b": batch_id, "lo": row_offset})
                writer.append()
            stats = spark.sql(
                f"""SELECT count(*) AS n, count_if(lh_delete_flag) AS d, max(lh_src_change_dts) AS wm
                    FROM {stage_table} WHERE lh_batch_id = :b AND lh_row_id > :lo""",
                args={"b": batch_id, "lo": row_offset},
            ).first()
            ex.counts.read = ex.counts.inserted = int(stats["n"])
            ex.counts.deleted = int(stats["d"])       # rows the source flagged as deleted
            ex.watermark_after = stats["wm"] if mode == DeliveryMode.INCREMENTAL else None
            ex.message = f"{mode} delivery -> {stage_table} ({'overwrite' if first else 'append'})"
            written[f.rel_path] = ex.counts.inserted

        outcome = run_object_load(spark, cfg, ctx, obj, layer=Layer.STAGE, work=work,
                                  load_type=f.load_type, load_date=f.load_date, source_file=f.rel_path)
        result.outcomes.append(outcome)
        if outcome.status != Status.SUCCEEDED:
            result.status = Status.FAILED
            result.message = f"stopped at {f.file_name}: {outcome.message}"
            return result
        result.files_loaded += 1
        row_offset += written[f.rel_path]

    totals = spark.sql(f"SELECT count(*) n, count_if(lh_delete_flag) d FROM {stage_table} WHERE lh_batch_id = :b",
                       args={"b": batch_id}).first()
    result.rows_loaded, result.rows_flagged_deleted = int(totals["n"]), int(totals["d"])
    result.status = Status.SUCCEEDED
    return result
