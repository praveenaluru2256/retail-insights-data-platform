# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Stage macros - reusable functions the per-table stage notebooks call.

Each stage table has its own notebook (notebooks/stage/<schema>/<table>.py):

    df = spark.read...(source file)                              1. read the source
    get_increment_stage(spark, df, object_name=..., ...)         2. load only new rows, update the watermark
    archive_file(cfg, source_path, archive_rel)                  3. move the file to archive/

get_increment_stage:
    0. delta col  = object_config.delta_column: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (per table)
    a. watermark  = object_state.watermark (epoch ms)   (0 when the stage table is empty; the load stops if it
                    was taken from another delta column - object_state.delta_column)
    b. stage rows = source columns UPPER CASE (updated_at -> LASTMODIFIEDDATE, ...) + 11 LH columns
    c. new rows   = WHERE epoch(<delta column>) > watermark
    d. INSERT     = append to the stage table under the run's 5-digit batch id (only if there are new rows)
    e. watermark  = max(<delta column>) loaded -> object_state.watermark, in epoch milliseconds (+ delta_column);
                    one execution_log row; a failure also writes one execution_error row

No DDL runs from Python: each stage table is created once by running its own script sql/stage/<schema>/<table>.sql
in the Databricks SQL Editor (metadata tables: sql/metadata/01_create_metadata_tables.sql).
"""

from __future__ import annotations

import os
import shutil
from datetime import date
from typing import TYPE_CHECKING

from ..framework.batch import allocate_batch
from ..framework.retry import with_conflict_retry
from ..framework.config import LAST_EXECUTION_STATUSES, FrameworkConfig, ObjectConfig, load_object_configs
from ..framework.errors import ErrorType, Severity, error_trace, log_error
from ..framework.execution import ExecutionLogger, Layer
from ..framework.landing import dated_rel_path
from ..framework.run_context import RunContext, processing_date
from ..framework.stage import LH_STAGE_COLUMNS, stage_business_columns, table_delivery_mode
from ..framework.stage_load import add_lh_columns, epoch_millis
from ..framework.naming import up
from ..framework.state import get_state, mark_failure, mark_success

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

LH_NAMES = {c.name for c in LH_STAGE_COLUMNS}


def get_object(spark: "SparkSession", cfg: FrameworkConfig, object_name: str, layer: str = "STAGE") -> ObjectConfig:
    """The object's object_config row for one layer (STAGE by default)."""
    found = load_object_configs(spark, cfg, [object_name], layer=layer)
    if not found:
        raise ValueError(f"'{object_name}' has no active {layer.upper()} row in {cfg.table('object_config')}")
    return found[0]


DELTA_COLUMNS = ("SYSTEMMODIFIEDDATE", "LASTMODIFIEDDATE")   # allowed object_config.delta_column values


def delta_column_of(obj: ObjectConfig) -> str:
    """The table's delta column from object_config.delta_column (SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE)."""
    col = (obj.delta_column or "").strip().upper()
    if col not in DELTA_COLUMNS:
        raise ValueError(f"object_config.delta_column for '{obj.object_name}' is '{obj.delta_column}'; "
                         f"it must be one of {DELTA_COLUMNS} (sql/metadata/02_seed_object_config.sql)")
    return col


def current_watermark(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig, target_table: str,
                      delta_column: str) -> int:
    """Epoch milliseconds the source rows are compared with (0 = load everything).

    The watermark in object_state belongs to one delta column (object_state.delta_column). If the table's
    delta column was changed in object_config since, the load stops: comparing SYSTEMMODIFIEDDATE with a
    LASTMODIFIEDDATE watermark (or the other way round) could skip rows. Reset the watermark first
    (docs/stage-layer.md, "Changing the delta column").
    """
    from pyspark.sql import functions as F

    target = spark.table(target_table)
    if target.limit(1).count() == 0:                       # new or emptied table: load all rows again
        return 0
    state = get_state(spark, cfg, obj.object_id, Layer.STAGE)
    epoch, used = state.get("watermark"), (state.get("delta_column") or "").upper()
    if epoch is not None and used and used != delta_column:
        raise ValueError(
            f"{obj.object_name}: object_config.delta_column is {delta_column} but the watermark in object_state "
            f"({epoch}) was taken from {used}. Reset it once in the SQL Editor, then re-run:\n"
            f"  UPDATE {cfg.table('object_state')} s SET delta_column = '{delta_column}', "
            f"watermark = (SELECT max(unix_millis(try_cast({delta_column} AS TIMESTAMP))) FROM {target_table}) "
            f"WHERE s.object_id = {obj.object_id} AND s.layer = 'STAGE';")
    if epoch is not None:
        return int(epoch)
    # first run after the watermark column was added: what the table already holds
    return int(target.agg(F.max(epoch_millis(delta_column))).first()[0] or 0)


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
                        cfg: FrameworkConfig, ctx: RunContext, delta_column: str | None = None,
                        source_file: str | None = None, run_date: date | None = None) -> dict:
    """Insert the rows of `df` whose delta column is newer than the watermark; then move the watermark.

    delta_column: None = object_config.delta_column of the table (SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE);
    a value passed in must be the same column.
    Returns a summary dict: rows_read, rows_loaded, rows_filtered, watermark_before/after, batch_id, status,
    delta_column, execution_id.
    """
    from pyspark.sql import functions as F

    run_date = run_date or processing_date(None, cfg.timezone)   # local date, not the server's UTC date
    obj = get_object(spark, cfg, object_name)
    configured = delta_column_of(obj)
    if delta_column and delta_column.upper() != configured:
        raise ValueError(f"delta_column {delta_column} does not match object_config.delta_column {configured} "
                         f"for '{object_name}'")
    delta_column = configured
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
        epoch = epoch_millis(delta_column)
        return rows.where(epoch.isNull() | (epoch > F.lit(watermark)))     # only new rows

    rows_read = df.count()
    rows_new = stage_rows(0).count()
    batch_id = allocate_batch(spark, cfg, ctx).batch_id if rows_new else None   # batch only for new records
    run_ctx = ctx.with_batch(batch_id) if batch_id else ctx

    with ExecutionLogger(spark, cfg, run_ctx, obj, Layer.STAGE) as ex:
        try:
            wm_after = watermark
            if rows_new:
                stage_rows(batch_id).writeTo(target_table).append()                    # INSERT
                stats = (spark.table(target_table)
                         .where((F.col("LH_BATCH_ID") == batch_id) & (F.col("LH_ROW_ID") > row_offset))
                         .agg(F.count(F.lit(1)).alias("n"), F.count_if(F.col("LH_DELETE_FLAG")).alias("d"),
                              F.max(epoch_millis(delta_column)).alias("wm")).first())
                rows_new, wm_after = int(stats["n"]), max(watermark, int(stats["wm"] or 0))
                ex.counts.deleted = int(stats["d"])
            ex.counts.inserted = rows_new
        except Exception as e:
            mark_failure(spark, cfg, obj.object_id, Layer.STAGE)
            e.execution_error_id = log_error(                      # metadata.execution_error, linked to the execution
                spark, cfg, run_ctx, error_type=ErrorType.RUNTIME, error_code=type(e).__name__,
                error_message=f"{type(e).__name__}: {e}", severity=Severity.CRITICAL, record_payload=error_trace(e),
                execution_id=ex.execution_id, object_id=obj.object_id, object_name=object_name,
                layer=Layer.STAGE, source_file=source_file)
            raise
    mark_success(spark, cfg, obj.object_id, Layer.STAGE, ctx.run_id, run_date, watermark=wm_after,
                 delta_column=delta_column)
    return {"object_name": object_name, "target_table": target_table, "status": ex.status, "batch_id": batch_id,
            "rows_read": rows_read, "rows_loaded": rows_new, "rows_filtered": rows_read - rows_new,
            "watermark_before": watermark, "watermark_after": wm_after, "source_file": source_file,
            "delta_column": delta_column, "execution_id": ex.execution_id}


# ---------------------------------------------------------------------------- source files
def archive_path(cfg: FrameworkConfig, source_path: str, run_date: date | None = None) -> str:
    """raw/<system>/<file> -> archive/<system>/YYYY/MM/DD/<file> (time suffix if that name is taken that day)."""
    system, file_name = os.path.basename(os.path.dirname(source_path)), os.path.basename(source_path)
    return dated_rel_path(cfg, cfg.archive_prefix, system, file_name, run_date or processing_date(None, cfg.timezone))


def archive_file(cfg: FrameworkConfig, source_path: str, archive_rel: str) -> str:
    """Move the loaded source file to its archive path; returns the new absolute path."""
    dest = os.path.join(cfg.landing_root.rstrip("/"), archive_rel)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest):
        raise FileExistsError(f"Not overwriting {archive_rel}")
    shutil.move(source_path, dest)
    return dest


# ---------------------------------------------------------------------------- last execution + reload
def set_last_execution(spark: "SparkSession", cfg: FrameworkConfig, object_name: str, *, layer: str, run_id: str,
                       status: str) -> None:
    """object_config.last_run_id / last_execution_status / updated_at of the object's row for `layer`.

    status: SUCCESS (loaded, or nothing new) | FAILED (the load crashed) | ERROR (loaded, but an ERROR data-quality
    rule or a rejected file failed the task) | RELOAD (set by hand: the next run of that layer rebuilds its table).
    Each layer has its own row, so one layer never overwrites another layer's status (or its RELOAD).
    Parallel tasks update their rows at the same moment: a Delta concurrent-write conflict is retried
    (framework.retry.with_conflict_retry), so the status is never lost.
    """
    status = status.upper()
    if status not in LAST_EXECUTION_STATUSES:
        raise ValueError(f"last_execution_status must be one of {LAST_EXECUTION_STATUSES}, not {status}")
    with_conflict_retry(lambda: spark.sql(
        f"""
        UPDATE {cfg.table('object_config')}
        SET last_run_id = :run_id, last_execution_status = :status, updated_at = current_timestamp()
        WHERE upper(object_name) = :object_name AND upper(layer) = :layer
        """,
        args={"layer": layer.upper(), "run_id": str(run_id), "status": status, "object_name": up(object_name)},
    ), what=f"object_config status of {object_name} ({layer.upper()})")


def archived_files(cfg: FrameworkConfig, obj: ObjectConfig) -> list[str]:
    """Every archived file of the object (archive/<system>/YYYY/MM/DD/), in delivery order.

    Older undated files (<object>.<ext>, or <object>_<HHMMSS>.<ext> when that name was taken that day) come first,
    in archive-folder order; then the dated files <object>_<YYYYMMDD>.<ext> by their date.
    """
    import glob
    import re

    root = f"{cfg.landing_root.rstrip('/')}/{cfg.archive_prefix}/{(obj.source_system or '').lower()}"
    ext = obj.source_format
    found = {p for pattern in (f"{obj.object_name}.{ext}", f"{obj.object_name}_*.{ext}")
             for p in glob.glob(f"{root}/*/*/*/{pattern}")}
    dated = re.compile(rf"^{re.escape(obj.object_name)}_(\d{{8}})\.{re.escape(ext)}$")

    def key(path: str) -> tuple[str, str]:
        m = dated.match(os.path.basename(path))
        return (m.group(1) if m else "", path)

    return sorted(found, key=key)


def start_reload(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig, target_table: str) -> list[str]:
    """object_config.last_execution_status = RELOAD: empty the stage table, set the watermark back to 0 and return
    every archived file of the object (delivery order) to load again. Their rows get this run's batch id; the
    files stay where they are in archive/ (LH_SOURCE_FILE_PATH = the archive path, as before).
    """
    files = archived_files(cfg, obj)
    spark.sql(f"TRUNCATE TABLE {target_table}")
    spark.sql(
        f"""
        UPDATE {cfg.table('object_state')}
        SET watermark = 0, delta_column = :col,
            updated_at = current_timestamp()
        WHERE object_id = :object_id AND layer = 'STAGE'
        """,
        args={"col": delta_column_of(obj), "object_id": obj.object_id},
    )
    print(f"RELOAD {obj.object_name}: {target_table} emptied, watermark 0, {len(files)} archived file(s) to load")
    return files
