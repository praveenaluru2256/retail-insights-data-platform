"""Stage macros - reusable functions the per-table stage notebooks call.

Each stage table has its own notebook (notebooks/stage/<schema>/<table>.py):

    df = spark.read...(source file)                              1. read the source
    get_increment_stage(spark, df, object_name=..., ...)         2. load only new rows, update the watermark
    archive_file(cfg, source_path, archive_rel)                  3. move the file to archive/

get_increment_stage:
    a. watermark  = object_state.last_watermark_epoch   (0 when the stage table is empty)
    b. stage rows = source columns UPPER CASE (updated_at -> LASTMODIFIEDDATE, ...) + 11 LH columns
    c. new rows   = WHERE epoch(<delta column>) > watermark
    d. INSERT     = append to the stage table under the run's 5-digit batch id (only if there are new rows)
    e. watermark  = max(<delta column>) loaded -> object_state.last_watermark_epoch; one execution_log row

No DDL runs from Python: each stage table is created once by running its own script sql/stage/<schema>/<table>.sql
in the Databricks SQL Editor (metadata tables: sql/metadata/01_create_metadata_tables.sql).
"""

from __future__ import annotations

import os
import shutil
from datetime import date
from typing import TYPE_CHECKING

from ..framework.batch import allocate_batch
from ..framework.config import FrameworkConfig, ObjectConfig, load_object_configs
from ..framework.execution import ExecutionLogger, Layer
from ..framework.landing import dated_rel_path
from ..framework.run_context import RunContext
from ..framework.stage import LH_STAGE_COLUMNS, stage_business_columns, table_delivery_mode
from ..framework.stage_load import add_lh_columns, epoch_seconds, epoch_to_datetime
from ..framework.state import get_state, mark_failure, mark_success

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

LH_NAMES = {c.name for c in LH_STAGE_COLUMNS}


def get_object(spark: "SparkSession", cfg: FrameworkConfig, object_name: str) -> ObjectConfig:
    found = load_object_configs(spark, cfg, [object_name])
    if not found:
        raise ValueError(f"'{object_name}' is not an active object in {cfg.table('object_config')}")
    return found[0]


def current_watermark(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig, target_table: str,
                      delta_column: str) -> int:
    """Epoch seconds the source rows are compared with (0 = load everything)."""
    from pyspark.sql import functions as F

    target = spark.table(target_table)
    if target.limit(1).count() == 0:                       # new or emptied table: load all rows again
        return 0
    epoch = get_state(spark, cfg, obj.object_id).get("last_watermark_epoch")
    if epoch is not None:
        return int(epoch)
    # first run after the watermark column was added: what the table already holds
    return int(target.agg(F.max(epoch_seconds(delta_column))).first()[0] or 0)


def to_stage_rows(df: "DataFrame", obj: ObjectConfig, *, business_columns: list[str], batch_id: int,
                  row_offset: int, source_file: str | None, load_date: date) -> "DataFrame":
    """Source DataFrame (as delivered) -> stage layout: 11 LH columns + business columns, all values STRING."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    src = df.select([F.col(f"`{c}`").cast("string").alias(c) for c in df.columns])
    src = (src.withColumn("_mid", F.monotonically_increasing_id())
              .withColumn("_src_row_num", F.row_number().over(Window.orderBy("_mid")).cast("bigint"))
              .drop("_mid"))
    return add_lh_columns(src, obj, batch_id=batch_id, delivery_mode=table_delivery_mode(obj),
                          business_columns=business_columns, row_offset=row_offset,
                          source_file_path=source_file, load_date=load_date)


def get_increment_stage(spark: "SparkSession", df: "DataFrame", *, object_name: str, target_table: str,
                        delta_column: str, cfg: FrameworkConfig, ctx: RunContext,
                        source_file: str | None = None, run_date: date | None = None) -> dict:
    """Insert the rows of `df` whose delta column is newer than the watermark; then move the watermark.

    Returns a summary dict: rows_read, rows_loaded, rows_filtered, watermark_before/after, batch_id, status.
    """
    from pyspark.sql import functions as F

    run_date = run_date or date.today()
    delta_column = delta_column.upper()
    obj = get_object(spark, cfg, object_name)
    if not spark.catalog.tableExists(target_table):
        raise ValueError(f"{target_table} does not exist - run its DDL script once in the SQL Editor: "
                         f"sql/stage/{target_table.split('.')[-2]}/{target_table.split('.')[-1]}.sql")

    # stage columns = the table's columns (its DDL). A source column the table does not have stops the load:
    # add it to the DDL script and run ALTER TABLE yourself (no DDL is run from code).
    business = [c for c in spark.table(target_table).columns if c not in LH_NAMES]
    new_cols = [c for c in stage_business_columns(df.columns, obj.excluded_columns) if c not in business]
    if new_cols:
        add = ", ".join(f"{c} STRING" for c in new_cols)
        raise ValueError(f"New source column(s) {new_cols} are not in {target_table}. Add them to its DDL script and "
                         f"run: ALTER TABLE {target_table} ADD COLUMNS ({add})")
    if delta_column not in business:
        raise ValueError(f"delta column {delta_column} is not a column of {target_table}")

    watermark = current_watermark(spark, cfg, obj, target_table, delta_column)
    row_offset = int(spark.table(target_table).agg(F.coalesce(F.max("LH_ROW_ID"), F.lit(0))).first()[0])

    def stage_rows(batch_id: int) -> "DataFrame":
        rows = to_stage_rows(df, obj, business_columns=business, batch_id=batch_id, row_offset=row_offset,
                             source_file=source_file, load_date=run_date)
        epoch = epoch_seconds(delta_column)
        return rows.where(epoch.isNull() | (epoch > F.lit(watermark)))     # only new rows

    rows_read = df.count()
    rows_new = stage_rows(0).count()
    batch_id = allocate_batch(spark, cfg, ctx).batch_id if rows_new else None   # batch only for new records
    run_ctx = ctx.with_batch(batch_id) if batch_id else ctx

    with ExecutionLogger(spark, cfg, run_ctx, obj, Layer.STAGE, load_type="incremental", load_date=run_date,
                         source_file=source_file) as ex:
        try:
            wm_after = watermark
            if rows_new:
                stage_rows(batch_id).writeTo(target_table).append()                    # INSERT
                stats = (spark.table(target_table)
                         .where((F.col("LH_BATCH_ID") == batch_id) & (F.col("LH_ROW_ID") > row_offset))
                         .agg(F.count(F.lit(1)).alias("n"), F.count_if(F.col("LH_DELETE_FLAG")).alias("d"),
                              F.max(epoch_seconds(delta_column)).alias("wm")).first())
                rows_new, wm_after = int(stats["n"]), max(watermark, int(stats["wm"] or 0))
                ex.counts.deleted = int(stats["d"])
            else:
                ex.batch_used = False
            ex.counts.read, ex.counts.inserted, ex.rows_filtered = rows_read, rows_new, rows_read - rows_new
            ex.watermark_epoch_before, ex.watermark_epoch_after = watermark, wm_after
            ex.watermark_before, ex.watermark_after = epoch_to_datetime(watermark), epoch_to_datetime(wm_after)
            ex.message = (f"{rows_new} of {rows_read} rows with {delta_column} > {watermark} -> {target_table}"
                          + (f" (batch {batch_id})" if batch_id else ""))
        except Exception:
            mark_failure(spark, cfg, obj.object_id, ctx.run_id)
            raise
    mark_success(spark, cfg, obj.object_id, ctx.run_id, "incremental", run_date, ex.watermark_after,
                 watermark_epoch=wm_after)
    return {"object_name": object_name, "target_table": target_table, "status": ex.status, "batch_id": batch_id,
            "rows_read": rows_read, "rows_loaded": rows_new, "rows_filtered": rows_read - rows_new,
            "watermark_before": watermark, "watermark_after": wm_after, "source_file": source_file}


# ---------------------------------------------------------------------------- source files
def archive_path(cfg: FrameworkConfig, source_path: str, run_date: date | None = None) -> str:
    """raw/<system>/<file> -> archive/<system>/YYYY/MM/DD/<file> (time suffix if that name is taken that day)."""
    system, file_name = os.path.basename(os.path.dirname(source_path)), os.path.basename(source_path)
    return dated_rel_path(cfg, cfg.archive_prefix, system, file_name, run_date or date.today())


def archive_file(cfg: FrameworkConfig, source_path: str, archive_rel: str) -> str:
    """Move the loaded source file to its archive path; returns the new absolute path."""
    dest = os.path.join(cfg.landing_root.rstrip("/"), archive_rel)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest):
        raise FileExistsError(f"Not overwriting {archive_rel}")
    shutil.move(source_path, dest)
    return dest
