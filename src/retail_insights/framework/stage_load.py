"""Phase 4.3/4.4 - load landing files into the Stage tables.

Per object, in delivery order, into stage_<system_of_record>.<object>:

    raw/<system>/<object>.<ext>
                 ──► read as delivered (every business value as STRING)
                 ──► column standard (UPPER CASE names) + the 11 LH columns
                 ──► keep rows WHERE epoch(<watermark_column>) > object_state.last_watermark_epoch
                 ──► APPEND under the run's batch id (LH_BATCH_ID)
                 ──► execution_log row per file (batch_id, counts, watermark), object_state advanced
                 ──► file moved to archive/<system>/<YYYY>/<MM>/<DD>/ (processing date)

Identity of a delivery = its archive path. It is decided before the load (dated by the run date,
time suffix if the name is taken that day), stored in LH_SOURCE_FILE_PATH and
execution_log.source_file, and the file is moved there once its load SUCCEEDED.

Delta-column watermark (object_config.watermark_column, e.g. LASTMODIFIEDDATE):
    * Each file keeps only rows whose delta column, as epoch seconds, is above the watermark
      (rows with an empty / unreadable delta column are kept - they cannot be compared).
    * The watermark starts from object_state.last_watermark_epoch (0 for an empty or rebuilt table),
      moves to the max loaded value after every file, and is stored back in object_state.
    * A file whose rows are all at or below the watermark loads 0 rows; it still counts as loaded
      (archived, execution_log SUCCEEDED with rows_inserted = 0) but does not hold the batch id.

Batches:
    * A run gets a batch id only if it has at least one new file (LazyBatch); the notebook gives it
      back when no file loaded a row.
    * Rows of earlier batches are never replaced: each batch's rows stay with their LH_BATCH_ID.
    * reload_all is the only exception: an explicit rebuild of the table from every archived file.

Pending = every file in raw/ (a loaded file leaves raw/ immediately), plus - after a rebuild or reset -
archived files the table does not hold yet (catch-up). A file that fails after its retries stays in
raw/ and the object's later files wait, so deliveries are never applied out of order.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Callable, Iterable

from .config import FrameworkConfig, ObjectConfig
from .execution import ExecutionLogger, Layer, Status
from .landing import LandingFile, dated_rel_path, delivery_order, move_to_archive
from .pipeline import LoadOutcome, run_object_load
from .run_context import RunContext
from .schema_evolution import ColumnSpec, ensure_columns
from .state import get_state
from .stage import (
    LH_STAGE_COLUMN_NAMES, business_column_comment, resolve_delivery_mode, stage_business_columns,
    stage_column_sources,
)

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession


# ---------------------------------------------------------------------------- pure helpers
def pending_files(files: Iterable[LandingFile], loaded: set[str], reload: bool = False) -> list[LandingFile]:
    """Files to load, in delivery order: every file in raw/, plus archived files the table lacks.

    loaded = the archive paths the stage table already holds (LH_SOURCE_FILE_PATH). reload=True
    returns every file (explicit rebuild).
    """
    files = delivery_order(list({f.rel_path: f for f in files}.values()))
    if reload:
        return files
    return [f for f in files if f.area == "raw" or f.rel_path not in loaded]


def files_in_table(spark: "SparkSession", stage_table: str) -> set[str]:
    """Archive paths of the deliveries the stage table already holds rows for."""
    rows = (spark.table(stage_table).where("LH_SOURCE_FILE_PATH IS NOT NULL")
            .select("LH_SOURCE_FILE_PATH").distinct().collect())
    return {r[0] for r in rows}


DEFAULT_DELTA_COLUMN = "LASTMODIFIEDDATE"


def delta_column(obj: ObjectConfig) -> str:
    """Stage column the watermark is compared with (object_config.watermark_column), UPPER CASE."""
    return (obj.watermark_column or DEFAULT_DELTA_COLUMN).strip().upper()


def F_max_epoch(column: str):
    """max(epoch seconds of a STRING date column) as a DataFrame expression."""
    from pyspark.sql import functions as F

    return F.max(epoch_seconds(column))


def epoch_seconds(column: str):
    """Epoch seconds of a STRING date column (NULL when the value is not a date)."""
    from pyspark.sql import functions as F

    return F.unix_timestamp(F.expr(f"try_cast(`{column}` AS TIMESTAMP)"))


def epoch_to_datetime(epoch: int | None) -> datetime | None:
    """Epoch seconds -> naive UTC datetime (how timestamps are written to the metadata tables)."""
    if epoch is None:
        return None
    return datetime.fromtimestamp(int(epoch), tz=timezone.utc).replace(tzinfo=None)


def files_without_new_rows(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig,
                           stage_table: str) -> set[str]:
    """Deliveries loaded with 0 rows (all at or below the watermark) since the stage table was created.

    They hold no rows, so files_in_table() cannot see them; without this they would be read again
    from archive/ on every run.
    """
    from pyspark.sql import functions as F

    from delta.tables import DeltaTable

    created = DeltaTable.forName(spark, stage_table).detail().select("createdAt").first()[0]
    rows = (spark.table(cfg.table("execution_log"))
            .where((F.col("object_id") == obj.object_id) & (F.col("layer") == Layer.STAGE)
                   & (F.col("status") == "SUCCEEDED") & F.col("source_file").isNotNull()
                   & (F.col("rows_inserted") == 0) & (F.col("start_ts") >= F.lit(created)))
            .select("source_file").distinct().collect())
    return {r[0] for r in rows}


def start_watermark(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig, stage_table: str,
                    *, fresh: bool) -> int:
    """Watermark (epoch seconds) the object's first pending file is filtered with.

    fresh (empty table or reload_all) -> 0: every row of every file is a candidate again.
    Otherwise object_state.last_watermark_epoch; if that is still NULL (first run after this
    feature was added) the stage table's own max delta column.
    """
    if fresh:
        return 0
    epoch = get_state(spark, cfg, obj.object_id).get("last_watermark_epoch")
    if epoch is not None:
        return int(epoch)
    col = delta_column(obj)
    df = spark.table(stage_table)
    if col not in df.columns:
        return 0
    value = df.select(F_max_epoch(col)).first()[0]
    return int(value or 0)


def archive_loaded_files(cfg: FrameworkConfig, targets: dict[str, str]) -> dict[str, str]:
    """Move loaded raw files to their archive paths. targets: raw rel_path -> archive rel_path.

    Only files whose load SUCCEEDED are in targets; a failed file stays in raw/ (retried next run).
    """
    root = cfg.landing_root.rstrip("/")
    moved = {}
    for raw_rel, archive_rel in targets.items():
        f = LandingFile(path=f"{root}/{raw_rel}", rel_path=raw_rel, object_name="", system_folder="",
                        file_name=raw_rel.rsplit("/", 1)[-1], size=0, modified_at=None)  # type: ignore[arg-type]
        moved[raw_rel] = move_to_archive(cfg, f, archive_rel)
    return moved


def loaded_files(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig) -> set[str]:
    from pyspark.sql import functions as F

    rows = (spark.table(cfg.table("execution_log"))
            .where((F.col("object_id") == obj.object_id) & (F.col("layer") == Layer.STAGE)
                   & (F.col("status") == "SUCCEEDED") & F.col("source_file").isNotNull())
            .select("source_file").distinct().collect())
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
                   source_file_path: str | None = None, load_date: date | None = None) -> "DataFrame":
    """Return the stage layout: 11 LH columns first, then business columns (missing ones NULL).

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
    lh = [
        (F.col("_src_row_num") + F.lit(row_offset)).cast("bigint").alias("LH_ROW_ID"),
        F.lit(int(batch_id)).cast("int").alias("LH_BATCH_ID"),
        F.col("_src_row_num").alias("LH_SOURCE_ROW_NUM"),
        F.lit(obj.source_system).alias("LH_SOURCE_SYSTEM"),
        F.lit(obj.object_name).alias("LH_SOURCE_FILE_NAME"),
        change_ts.alias("LH_SRC_CHANGE_DTS"),
        delete_flag.alias("LH_DELETE_FLAG"),
        F.lit(delivery_mode).alias("LH_DELIVERY_MODE"),
        F.lit(source_file_path).cast("string").alias("LH_SOURCE_FILE_PATH"),
        F.lit(load_date).cast("date").alias("LH_LOAD_DATE"),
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
    archive_targets: dict[str, str] = field(default_factory=dict)   # loaded raw rel_path -> archive rel_path
    watermark_before: int | None = None    # epoch seconds the first file was filtered with
    watermark_after: int | None = None     # epoch seconds after the last file (stored in object_state)


def load_object_to_stage(spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext, obj: ObjectConfig,
                         files: list[LandingFile], *, stage_table: str, business_columns: list[str],
                         reload: bool = False,
                         get_batch_id: Callable[[], int] | None = None,
                         run_date: date | None = None) -> ObjectStageResult:
    """Load the object's new valid files (already checked in 4.2) into its stage table.

    * A batch id is requested (get_batch_id) only when there is at least one new file, so a run
      that finds nothing new does not consume a batch number.
    * Pending = files the table does not hold yet (LH_SOURCE_FILE_PATH), in raw/ or archive/.
    * New rows are APPENDED: rows of earlier batches keep their LH_BATCH_ID. LH_ROW_ID continues
      from the table's current maximum, so it stays unique within the table.
    * reload=True is an explicit rebuild: the table is replaced by every valid file (raw/ + archive/).
    * run_date = processing date: dates the archive folder and LH_LOAD_DATE of files from raw/.
    """
    from pyspark.sql import functions as F

    run_date = run_date or date.today()
    result = ObjectStageResult(obj.object_name)
    target = spark.table(stage_table)
    empty = target.limit(1).count() == 0
    fresh = reload or empty
    # An empty table (new or rebuilt) is filled from every valid file; nothing to replace.
    loaded = set() if fresh else files_in_table(spark, stage_table) | files_without_new_rows(spark, cfg, obj, stage_table)
    todo = pending_files(files, loaded, fresh)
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
    delta = delta_column(obj)
    if delta not in business_columns:
        raise ValueError(f"{obj.object_name}: watermark_column '{delta}' is not a column of {stage_table}")
    watermark = start_watermark(spark, cfg, obj, stage_table, fresh=fresh)
    result.watermark_before = watermark

    if reload and not empty:
        row_offset = 0
    else:
        row_offset = int(target.agg(F.coalesce(F.max("LH_ROW_ID"), F.lit(0))).first()[0])
    written: dict[str, tuple[int, int, int]] = {}     # identity -> (rows loaded, watermark after, max LH_ROW_ID)
    planned: set[str] = set()
    for i, f in enumerate(todo):
        if f.area == "raw":       # identity = the archive path this delivery will be moved to
            identity = dated_rel_path(cfg, cfg.archive_prefix, f.system_folder, f.file_name, run_date, planned)
            planned.add(identity)
            load_dt = run_date
        else:                     # already archived (rebuild / catch-up)
            identity, load_dt = f.rel_path, f.load_date
        mode = resolve_delivery_mode(obj, f.load_type or "incremental")
        replace = reload and not empty and i == 0          # only an explicit rebuild replaces rows

        def work(ex: ExecutionLogger, f: LandingFile = f, mode: str = mode, replace: bool = replace,
                 identity: str = identity, load_dt: date | None = load_dt, wm: int = watermark,
                 row_offset: int = row_offset) -> None:
            raw = read_as_delivered(spark, f.path, obj.source_format)
            wanted = stage_business_columns([c for c in raw.columns if c != "_src_row_num"], obj.excluded_columns)
            new_cols = [c for c in wanted if c not in business_columns]
            if new_cols:  # schema drift: add at the end, LH block stays first
                ensure_columns(spark, stage_table,
                               [ColumnSpec(c, "STRING", business_column_comment(c)) for c in new_cols])
                business_columns.extend(new_cols)
            df = add_lh_columns(raw, obj, batch_id=batch_id, delivery_mode=mode,
                                business_columns=business_columns, row_offset=row_offset,
                                source_file_path=identity, load_date=load_dt)
            # Delta column filter: SELECT * ... WHERE epoch(delta column) > watermark
            epoch = epoch_seconds(delta)
            df = df.where(epoch.isNull() | (epoch > F.lit(int(wm))))
            rows_in_file = raw.count()
            writer = df.writeTo(stage_table)
            if replace:
                writer.overwrite(F.lit(True))   # explicit rebuild (reload_all): atomic replace
            else:
                if ex.attempt > 1:  # retry-safe: remove what a failed earlier attempt may have written
                    from delta.tables import DeltaTable
                    DeltaTable.forName(spark, stage_table).delete(
                        (F.col("LH_BATCH_ID") == batch_id) & (F.col("LH_ROW_ID") > row_offset))
                writer.append()                 # earlier batches are never replaced
            stats = (spark.table(stage_table)
                     .where((F.col("LH_BATCH_ID") == batch_id) & (F.col("LH_ROW_ID") > row_offset))
                     .agg(F.count(F.lit(1)).alias("n"), F.count_if(F.col("LH_DELETE_FLAG")).alias("d"),
                          F.max("LH_ROW_ID").alias("hi"), F_max_epoch(delta).alias("wm_epoch"))
                     .first())
            n = int(stats["n"])
            wm_after = max(int(wm), int(stats["wm_epoch"] or 0))
            ex.counts.read, ex.counts.inserted = rows_in_file, n
            ex.counts.deleted = int(stats["d"])       # rows the source flagged as deleted
            ex.rows_filtered = rows_in_file - n
            ex.watermark_epoch_before, ex.watermark_epoch_after = int(wm), wm_after
            ex.watermark_before, ex.watermark_after = epoch_to_datetime(wm), epoch_to_datetime(wm_after)
            if n == 0:
                ex.batch_used = False             # nothing written: this row does not claim the batch id
                ex.message = (f"{mode} delivery -> {stage_table}: 0 new rows "
                              f"(all {rows_in_file} have {delta} <= watermark {wm})")
            else:
                ex.message = (f"{mode} delivery -> {stage_table} batch {batch_id} ({'rebuild' if replace else 'append'}), "
                              f"{n} of {rows_in_file} rows with {delta} > watermark {wm}")
            written[identity] = (n, wm_after, int(stats["hi"] or row_offset))

        outcome = run_object_load(spark, cfg, ctx, obj, layer=Layer.STAGE, work=work,
                                  load_type=f.load_type, load_date=load_dt, source_file=identity)
        result.outcomes.append(outcome)
        if outcome.status != Status.SUCCEEDED:
            result.status = Status.FAILED
            result.message = f"stopped at {f.file_name}: {outcome.message}"
            return result
        result.files_loaded += 1
        _, watermark, row_offset = written[identity]      # next file: filtered with the moved watermark
        if f.area == "raw":
            result.archive_targets[f.rel_path] = identity

    totals = (spark.table(stage_table).where(F.col("LH_BATCH_ID") == batch_id)
              .agg(F.count(F.lit(1)).alias("n"), F.count_if(F.col("LH_DELETE_FLAG")).alias("d")).first())
    result.rows_loaded, result.rows_flagged_deleted = int(totals["n"]), int(totals["d"])
    result.watermark_after = watermark
    if result.rows_loaded == 0:
        result.batch_id = None
        result.message = f"no rows above watermark {result.watermark_before}"
    result.status = Status.SUCCEEDED
    return result
