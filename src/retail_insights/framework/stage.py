"""Stage layer definitions: LH columns, delivery modes and stage table DDL.

Stage = one table per object in a schema per system of record (stage_salesforce.customers,
stage_oracle_xstore.orders, ...). Every table is INCREMENTAL (files land in raw/<system>/<object>.<ext>).
Layout: a fixed set of LH (lineage / housekeeping) columns FIRST, followed by the business columns
exactly as delivered (STRING, source order).
New source columns (schema drift) are appended at the end, so the LH block never moves.
"""

from __future__ import annotations

import json
import os
from typing import Iterable
import re
from dataclasses import dataclass

from .config import FrameworkConfig, ObjectConfig, stage_schema_name
from .schema_evolution import ColumnSpec


class DeliveryMode:
    """Delivery mode of every stage table (metadata.object_config.delivery_mode).

    All sources deliver INCREMENTAL files into raw/<system>/: the first delivery
    (baseline) holds every row, later ones only new / changed / deleted rows (CDC). Rows accumulate.
    """

    INCREMENTAL = "INCREMENTAL"
    ALL = (INCREMENTAL,)
    ALIASES = {"CDC": INCREMENTAL, "DELTA": INCREMENTAL}
    LOAD_TYPE = "incremental"        # the only landing load_type folder


def table_delivery_mode(obj: ObjectConfig) -> str:
    """The table's delivery mode (aliases normalised, unknown values rejected)."""
    mode = (obj.delivery_mode or DeliveryMode.INCREMENTAL).strip().upper()
    mode = DeliveryMode.ALIASES.get(mode, mode)
    if mode not in DeliveryMode.ALL:
        raise ValueError(f"{obj.object_name}: unsupported delivery_mode '{obj.delivery_mode}' "
                         f"(use one of {DeliveryMode.ALL})")
    return mode


def resolve_delivery_mode(obj: ObjectConfig, load_type: str) -> str:
    """LH_DELIVERY_MODE for a file: the table's mode. Only load_type=incremental files are loaded."""
    mode = table_delivery_mode(obj)
    if (load_type or "").lower() != DeliveryMode.LOAD_TYPE:
        raise ValueError(f"{obj.object_name}: load_type={load_type} is not supported (only load_type=incremental)")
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
               "(same as execution_log.source_file)"),
    ColumnSpec("LH_LOAD_DATE", "DATE", "Processing date of the delivery (the YYYY/MM/DD of its archive folder)"),
    ColumnSpec("LH_LOADED_DTS", "TIMESTAMP", "Current timestamp when the row was loaded into Stage"),
]
LH_STAGE_COLUMN_NAMES = [c.name for c in LH_STAGE_COLUMNS]


# ---------------------------------------------------------------------------- business column standard
# Applied to every stage table on load. The source files are not changed.
#   column names          -> UPPER CASE (customer_id -> CUSTOMER_ID)
#   updated_at            -> LASTMODIFIEDDATE        (rename)
#   SYSTEMMODIFIEDDATE    =  cdc_ts, else updated_at (new, placed right before LASTMODIFIEDDATE)
#   cdc_op, cdc_ts        -> dropped from business columns; their information lives in
#                            LH_DELETE_FLAG (cdc_op = D) and LH_SRC_CHANGE_DTS (cdc_ts)
#   object_config.excluded_columns -> dropped per object (e.g. customers.loyalty_tier): never loaded
#                            into stage, so they never reach bronze / silver / gold
# Source column names are matched case-insensitively.
STAGE_COLUMN_RENAMES: dict[str, str] = {"updated_at": "LASTMODIFIEDDATE"}
STAGE_DROPPED_COLUMNS: tuple[str, ...] = ("cdc_op", "cdc_ts")
SYSTEM_MODIFIED_COLUMN = "SYSTEMMODIFIEDDATE"
SYSTEM_MODIFIED_SOURCES: tuple[str, ...] = ("cdc_ts", "updated_at")   # first non-null wins
LAST_MODIFIED_COLUMN = "LASTMODIFIEDDATE"


def stage_column_name(source_column: str) -> str:
    """Stage name of a source column: renamed per the standard, UPPER CASE."""
    return STAGE_COLUMN_RENAMES.get(source_column.lower(), source_column).upper()


def stage_business_columns(source_columns: list[str], excluded: Iterable[str] = ()) -> list[str]:
    """Stage business columns (UPPER CASE) for the given source columns, in order.

    Drops the CDC columns and the object's excluded columns (object_config.excluded_columns),
    renames updated_at, and inserts SYSTEMMODIFIEDDATE right before LASTMODIFIEDDATE (at the end
    when the source has no updated_at but has a CDC timestamp).
    """
    out: list[str] = []
    skip = {c.lower() for c in excluded} | set(STAGE_DROPPED_COLUMNS)
    lowered = [c.lower() for c in source_columns]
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
    if stage_column.upper() == SYSTEM_MODIFIED_COLUMN:
        return SYSTEM_MODIFIED_SOURCES
    reverse = {v: k for k, v in STAGE_COLUMN_RENAMES.items()}
    return (reverse.get(stage_column.upper(), stage_column.lower()),)


def _list_data_files(root: str) -> list[str]:
    out = []
    for dirpath, _, files in os.walk(root):
        for f in files:
            full = os.path.join(dirpath, f)
            if os.path.getsize(full) > 0:
                out.append(full)
    return sorted(out)


def _columns_from_file(path: str, fmt: str) -> list[str]:
    """Business column names in source order, read from the file itself (no Spark needed)."""
    if fmt == "csv":
        with open(path, encoding="utf-8") as fh:
            header = fh.readline().strip()
        return [c.strip().strip('"') for c in header.split(",") if c.strip()]
    if fmt == "json":
        with open(path, encoding="utf-8") as fh:
            first = fh.readline()
        return list(json.loads(first).keys()) if first.strip() else []
    if fmt == "parquet":
        import pyarrow.parquet as pq

        return list(pq.read_schema(path).names)
    raise ValueError(f"Unsupported format: {fmt}")


def discover_business_columns(cfg: FrameworkConfig, obj: ObjectConfig, max_files: int = 50) -> list[str]:
    """Union of columns across the object's files (raw/<system>/ and archive/<system>/), first-seen source order.

    Only <object>.<format> files are inspected, so another object in the same system folder or a file in
    the wrong format (e.g. orders.csv next to orders.parquet) cannot change the stage schema.
    """
    root = obj.landing_path(cfg)                                          # raw/<system>
    archive = f"{cfg.landing_root.rstrip('/')}/{cfg.archive_prefix}/{obj.landing_subpath.rstrip('/').split('/')[-1]}"
    own = re.compile(rf"^{re.escape(obj.object_name)}(_\d{{6}}(_\d+)?)?\.{re.escape(obj.source_format)}$")
    files = [f for r in (root, archive) for f in _list_data_files(r)
             if own.match(os.path.basename(f))][:max_files]                 # only this object's files
    if not files:
        raise FileNotFoundError(f"No {obj.object_name}.{obj.source_format} files under {root} or {archive}")
    seen: dict[str, None] = {}
    for f in files:
        for col in _columns_from_file(f, obj.source_format):
            if col.lower().startswith("lh_"):
                raise ValueError(f"{f}: source column '{col}' clashes with reserved lh_ prefix")
            seen.setdefault(col, None)
    return list(seen)


@dataclass(frozen=True)
class StageTableSpec:
    table: str
    business_columns: list[str]

    @property
    def all_columns(self) -> list[str]:
        return [*LH_STAGE_COLUMN_NAMES, *self.business_columns]

    def business_column_specs(self) -> list[ColumnSpec]:
        return [ColumnSpec(c, "STRING", business_column_comment(c)) for c in self.business_columns]

    def create_ddl(self, obj: ObjectConfig) -> str:
        cols = ",\n  ".join(c.ddl() for c in [*LH_STAGE_COLUMNS, *self.business_column_specs()])
        return (
            f"CREATE TABLE IF NOT EXISTS {self.table} (\n  {cols}\n)\n"
            f"COMMENT 'Stage: {obj.object_name} from {obj.source_system}, {table_delivery_mode(obj)} "
            f"(LH columns + business columns as delivered)'\n"
            f"TBLPROPERTIES ('retail_insights.layer' = 'stage', "
            f"'retail_insights.source_object' = '{obj.object_name}', "
            f"'retail_insights.source_system' = '{obj.source_system}', "
            f"'retail_insights.delivery_mode' = '{table_delivery_mode(obj)}')"
        )


def business_column_comment(column: str) -> str:
    if column == SYSTEM_MODIFIED_COLUMN:
        return "When the source system last modified the record (source cdc_ts, else updated_at)"
    if column == LAST_MODIFIED_COLUMN:
        return "When the record was last modified in the source (source column updated_at)"
    return "Business column (as delivered)"


def layout_needs_rebuild(spark, table: str, spec: "StageTableSpec") -> list[str]:
    """Reasons the existing table cannot be evolved in place (empty = OK or additive only).

    Additive = the existing columns are exactly the leading columns of the spec (new ones go at
    the end). Renames, drops, re-ordering or LH type changes need a rebuild; stage only holds
    reloadable copies of landing files, so that is safe.
    """
    actual = [f.name for f in spark.table(table).schema.fields]
    reasons = [f"LH type change {t}" for t in lh_type_mismatches(spark, table)]
    if actual != spec.all_columns[: len(actual)]:
        removed = [c for c in actual if c not in spec.all_columns]
        added = [c for c in spec.all_columns if c not in actual]
        reasons.append(f"column layout change (removed {removed}, added {added})" if removed or added
                       else "column order change")
    return reasons


def lh_type_mismatches(spark, table: str) -> list[str]:
    """LH columns whose type in the existing table differs from LH_STAGE_COLUMNS (empty = layout OK).

    A non-additive change (e.g. lh_batch_id STRING -> INT) needs the table recreated; stage only
    holds reloadable copies of landing files, so that is safe.
    """
    actual = {f.name: f.dataType.simpleString().lower() for f in spark.table(table).schema.fields}
    return [f"{c.name}: {actual[c.name]} -> {c.data_type.lower()}" for c in LH_STAGE_COLUMNS
            if c.name in actual and actual[c.name] != c.data_type.lower()]


def stage_table_spec(cfg: FrameworkConfig, obj: ObjectConfig) -> StageTableSpec:
    return StageTableSpec(cfg.qualify(obj.stage_table or f"{stage_schema_name(obj.source_system)}.{obj.object_name}"),
                          stage_business_columns(discover_business_columns(cfg, obj), obj.excluded_columns))


def excluded_columns_present(spark: "SparkSession", table: str, obj: ObjectConfig) -> list[str]:
    """Stage columns of the table that object_config.excluded_columns now excludes (to be dropped)."""
    excluded = {stage_column_name(c) for c in obj.excluded_columns}
    return [f.name for f in spark.table(table).schema.fields if f.name.upper() in excluded]
