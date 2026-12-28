# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Stage layer definitions: LH columns, delivery modes and the business column standard.

Stage = one table per object in a schema per system of record (stage_salesforce.customers,
stage_oracle_xstore.orders, ...). Every table is INCREMENTAL (files land in raw/<system>/<object>.<ext>).
Layout: a fixed set of LH (lineage / housekeeping) columns FIRST, followed by the business columns
exactly as delivered (STRING, source order).
The tables themselves are created by sql/stage/<schema>/<table>.sql (run once in the SQL Editor).
"""

from __future__ import annotations

from typing import Iterable

from .config import ObjectConfig
from .schema_evolution import ColumnSpec


class DeliveryMode:
    """Delivery mode of every stage table (metadata.object_config.delivery_mode).

    All sources deliver INCREMENTAL files into raw/<system>/: the first delivery
    (baseline) holds every row, later ones only new / changed / deleted rows (CDC). Rows accumulate.
    """

    INCREMENTAL = "INCREMENTAL"
    ALL = (INCREMENTAL,)
    ALIASES = {"CDC": INCREMENTAL, "DELTA": INCREMENTAL}


def table_delivery_mode(obj: ObjectConfig) -> str:
    """The table's delivery mode (aliases normalised, unknown values rejected)."""
    mode = (obj.delivery_mode or DeliveryMode.INCREMENTAL).strip().upper()
    mode = DeliveryMode.ALIASES.get(mode, mode)
    if mode not in DeliveryMode.ALL:
        raise ValueError(f"{obj.object_name}: unsupported delivery_mode '{obj.delivery_mode}' "
                         f"(use one of {DeliveryMode.ALL})")
    return mode


# LH columns used in the Stage layer, always the FIRST columns of every stage table, in this order.
# All stage column names (LH and business) are UPPER CASE.
LH_STAGE_COLUMNS: list[ColumnSpec] = [
    ColumnSpec("LH_ROW_ID", "BIGINT", "Record sequence number 1, 2, 3 ... unique within the table; continues across batches"),
    ColumnSpec("LH_BATCH_ID", "INT", "5-digit batch number of the run that loaded the row (10001, 10002, ...); see metadata.batch_log"),
    ColumnSpec("LH_SOURCE_ROW_NUM", "BIGINT", "Row number inside the source file (1 = first data row)"),
    ColumnSpec("LH_SOURCE_SYSTEM", "STRING", "System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA"),
    ColumnSpec("LH_SOURCE_FILE_NAME", "STRING", "Source feed (object) the row came from, e.g. customers, products, orders"),
    ColumnSpec("LH_SRC_CHANGE_DTS", "TIMESTAMP", "When the record changed in the source (cdc_ts, else updated_at)"),
    ColumnSpec("LH_DELETE_FLAG", "BOOLEAN", "false by default; true when the source deleted the record"),
    ColumnSpec("LH_DELIVERY_MODE", "STRING", "Delivery mode of the table: INCREMENTAL (every delivery is incremental; the first is the baseline)"),
    ColumnSpec("LH_SOURCE_FILE_PATH", "STRING", "Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> "
               "(same as dq_results.source_file)"),
    ColumnSpec("LH_LOAD_DATE", "DATE", "Processing date of the delivery (the YYYY/MM/DD of its archive folder)"),
    ColumnSpec("LH_LOADED_DTS", "TIMESTAMP", "Current timestamp when the row was loaded into Stage"),
]
LH_STAGE_COLUMN_NAMES = [c.name for c in LH_STAGE_COLUMNS]


# ---------------------------------------------------------------------------- business column standard
# Applied to every stage table on load. The source files are not changed.
#   column names          -> UPPER CASE (customer_id -> CUSTOMER_ID)
#   updated_at            -> LASTMODIFIEDDATE        (rename)
#   IS_DELETED            =  as delivered (true = the source deleted the record); files without it: true when
#                            cdc_op = D, else false. Placed right before SYSTEMMODIFIEDDATE. -> LH_DELETE_FLAG
#   SYSTEMMODIFIEDDATE    =  cdc_ts, else updated_at (new, placed right before LASTMODIFIEDDATE)
#   cdc_op, cdc_ts        -> dropped from business columns; their information lives in
#                            IS_DELETED / LH_DELETE_FLAG (cdc_op = D) and LH_SRC_CHANGE_DTS (cdc_ts)
#   object_config.excluded_columns -> dropped per object (e.g. customers.loyalty_tier): never loaded
#                            into stage, so they never reach bronze / silver / gold
# Source column names are matched case-insensitively.
STAGE_COLUMN_RENAMES: dict[str, str] = {"updated_at": "LASTMODIFIEDDATE"}
STAGE_DROPPED_COLUMNS: tuple[str, ...] = ("cdc_op", "cdc_ts")
IS_DELETED_COLUMN = "IS_DELETED"
DELETED_VALUES: tuple[str, ...] = ("TRUE", "1", "Y", "YES")         # IS_DELETED values that mean deleted
SYSTEM_MODIFIED_COLUMN = "SYSTEMMODIFIEDDATE"
SYSTEM_MODIFIED_SOURCES: tuple[str, ...] = ("cdc_ts", "updated_at")   # first non-null wins
LAST_MODIFIED_COLUMN = "LASTMODIFIEDDATE"


def stage_column_name(source_column: str) -> str:
    """Stage name of a source column: renamed per the standard, UPPER CASE."""
    return STAGE_COLUMN_RENAMES.get(source_column.lower(), source_column).upper()


def stage_business_columns(source_columns: list[str], excluded: Iterable[str] = ()) -> list[str]:
    """Stage business columns (UPPER CASE) for the given source columns, in order.

    Drops the CDC columns and the object's excluded columns (object_config.excluded_columns),
    renames updated_at, inserts SYSTEMMODIFIEDDATE right before LASTMODIFIEDDATE (at the end
    when the source has no updated_at but has a CDC timestamp), and IS_DELETED right before SYSTEMMODIFIEDDATE
    when the file does not deliver it (older files: derived from cdc_op).
    """
    return _with_is_deleted(_business_columns(source_columns, excluded))


def _with_is_deleted(cols: list[str]) -> list[str]:
    if IS_DELETED_COLUMN in cols:
        return cols
    for anchor in (SYSTEM_MODIFIED_COLUMN, LAST_MODIFIED_COLUMN):
        if anchor in cols:
            i = cols.index(anchor)
            return [*cols[:i], IS_DELETED_COLUMN, *cols[i:]]
    return [*cols, IS_DELETED_COLUMN]


def _business_columns(source_columns: list[str], excluded: Iterable[str] = ()) -> list[str]:
    out: list[str] = []
    skip = {c.lower() for c in excluded} | set(STAGE_DROPPED_COLUMNS)
    lowered = [c.lower() for c in source_columns]
    if SYSTEM_MODIFIED_COLUMN.lower() in lowered:
        # Source already delivered in the stage layout (data_generator/source_layout.py): names map 1:1.
        return [c.upper() for c in source_columns if c.lower() not in skip]
    has_system_source = any(c in lowered for c in SYSTEM_MODIFIED_SOURCES)
    for col in source_columns:
        if col.lower() in skip or col.upper() == SYSTEM_MODIFIED_COLUMN:
            continue
        name = stage_column_name(col)
        if name == LAST_MODIFIED_COLUMN and has_system_source and SYSTEM_MODIFIED_COLUMN not in out:
            out.append(SYSTEM_MODIFIED_COLUMN)
        if name not in out:
            out.append(name)
    if has_system_source and SYSTEM_MODIFIED_COLUMN not in out:
        out.append(SYSTEM_MODIFIED_COLUMN)
    return out


def stage_column_sources(stage_column: str) -> tuple[str, ...]:
    """Source column name(s), lower case, a stage business column is read from (first non-null wins).

    Match them case-insensitively against the file's columns.
    """
    own = stage_column.lower()                      # files delivered in the stage layout use the stage name
    if stage_column.upper() == SYSTEM_MODIFIED_COLUMN:
        return (own, *SYSTEM_MODIFIED_SOURCES)
    reverse = {v: k for k, v in STAGE_COLUMN_RENAMES.items()}
    legacy = reverse.get(stage_column.upper())       # older files: updated_at -> LASTMODIFIEDDATE
    return (own, legacy) if legacy else (own,)
