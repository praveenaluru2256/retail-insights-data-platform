"""Stage row helpers used by get_increment_stage (src/retail_insights/macros/stage.py).

    add_lh_columns      source DataFrame -> 11 LH columns first + business columns (UPPER CASE, STRING)
    epoch_millis        epoch milliseconds of a STRING date column (the delta-column comparison)
    epoch_seconds       epoch seconds of a STRING date column
    millis_to_datetime  epoch milliseconds -> timestamp
    epoch_to_datetime   epoch seconds -> timestamp for the metadata tables
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import TYPE_CHECKING

from .config import ObjectConfig
from .stage import LH_STAGE_COLUMN_NAMES, stage_column_sources

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame


# ---------------------------------------------------------------------------- pure helpers
def epoch_millis(column: str):
    """Epoch milliseconds (UTC) of a STRING date column (NULL when the value is not a date) - the unit of
    object_state.watermark, e.g. 2026-12-27 16:29:54 -> 1798388994000."""
    from pyspark.sql import functions as F

    return F.expr(f"unix_millis(try_cast(`{column}` AS TIMESTAMP))")


def millis_to_datetime(millis: int | None) -> datetime | None:
    """Epoch milliseconds -> naive UTC datetime."""
    if millis is None:
        return None
    return datetime.fromtimestamp(int(millis) / 1000, tz=timezone.utc).replace(tzinfo=None)


def epoch_seconds(column: str):
    """Epoch seconds of a STRING date column (NULL when the value is not a date)."""
    from pyspark.sql import functions as F

    return F.unix_timestamp(F.expr(f"try_cast(`{column}` AS TIMESTAMP)"))


def epoch_to_datetime(epoch: int | None) -> datetime | None:
    """Epoch seconds -> naive UTC datetime (how timestamps are written to the metadata tables)."""
    if epoch is None:
        return None
    return datetime.fromtimestamp(int(epoch), tz=timezone.utc).replace(tzinfo=None)


# ---------------------------------------------------------------------------- spark helpers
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
    candidates = [*obj.change_ts_columns, "systemmodifieddate", "lastmodifieddate"]   # older + current layout
    ts_cols = list(dict.fromkeys(present[c.lower()] for c in candidates if c.lower() in present))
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
