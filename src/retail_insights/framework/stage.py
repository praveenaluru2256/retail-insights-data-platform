"""Stage layer definitions: LH columns, delivery modes and stage table DDL.

Stage = one table per object in a schema per system of record (stage_salesforce.customers,
stage_oracle_xstore.orders, ...). Each table has ONE delivery mode (FULL_SNAPSHOT or INCREMENTAL).
Layout: a fixed set of LH (lineage / housekeeping) columns FIRST, followed by the business columns
exactly as delivered (STRING, source order).
New source columns (schema drift) are appended at the end, so the LH block never moves.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass

from .config import FrameworkConfig, ObjectConfig, stage_schema_name
from .schema_evolution import ColumnSpec


class DeliveryMode:
    """One delivery mode per stage table (metadata.object_config.delivery_mode)."""

    FULL_SNAPSHOT = "FULL_SNAPSHOT"  # every delivery is the complete data set; it replaces the table
    INCREMENTAL = "INCREMENTAL"      # initial full baseline, then only new / changed / deleted rows (CDC)
    ALL = (FULL_SNAPSHOT, INCREMENTAL)
    ALIASES = {"FULL": FULL_SNAPSHOT, "SNAPSHOT": FULL_SNAPSHOT,
               "CDC": INCREMENTAL, "DELTA": INCREMENTAL}
    # load_type folders each mode accepts
    ACCEPTED_LOAD_TYPES = {FULL_SNAPSHOT: ("full",), INCREMENTAL: ("full", "incremental")}


def table_delivery_mode(obj: ObjectConfig) -> str:
    """The table's single delivery mode (aliases normalised, unknown values rejected)."""
    mode = (obj.delivery_mode or DeliveryMode.INCREMENTAL).strip().upper()
    mode = DeliveryMode.ALIASES.get(mode, mode)
    if mode not in DeliveryMode.ALL:
        raise ValueError(f"{obj.object_name}: unsupported delivery_mode '{obj.delivery_mode}' "
                         f"(use one of {DeliveryMode.ALL})")
    return mode


def accepts_load_type(obj: ObjectConfig, load_type: str | None) -> bool:
    return (load_type or "").lower() in DeliveryMode.ACCEPTED_LOAD_TYPES[table_delivery_mode(obj)]


def resolve_delivery_mode(obj: ObjectConfig, load_type: str) -> str:
    """lh_delivery_mode for a file: always the table's mode (one mode per table).

    INCREMENTAL tables accept their initial / re-baseline full file as well as incremental files;
    FULL_SNAPSHOT tables accept only full files.
    """
    mode = table_delivery_mode(obj)
    if not accepts_load_type(obj, load_type):
        raise ValueError(f"{obj.object_name}: load_type={load_type} file cannot be loaded into a {mode} table")
    return mode


# LH columns used in the Stage layer, always the FIRST columns of every stage table, in this order.
LH_STAGE_COLUMNS: list[ColumnSpec] = [
    ColumnSpec("lh_row_id", "BIGINT", "Record sequence number 1, 2, 3 ... within the load"),
    ColumnSpec("lh_batch_id", "INT", "5-digit batch number, one per pipeline run (10001, 10002, ...); see metadata.batch_log"),
    ColumnSpec("lh_source_row_num", "BIGINT", "Row number inside the source file (1 = first data row)"),
    ColumnSpec("lh_source_system", "STRING", "System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA"),
    ColumnSpec("lh_source_file_name", "STRING", "Source feed (object) the row came from, e.g. customers, products, orders"),
    ColumnSpec("lh_src_change_dts", "TIMESTAMP", "When the record changed in the source (cdc_ts, else updated_at)"),
    ColumnSpec("lh_delete_flag", "BOOLEAN", "false by default; true when the source deleted the record"),
    ColumnSpec("lh_delivery_mode", "STRING", "Delivery mode of this table: FULL_SNAPSHOT or INCREMENTAL (one per table)"),
    ColumnSpec("lh_loaded_dts", "TIMESTAMP", "Current timestamp when the row was loaded into Stage"),
]
LH_STAGE_COLUMN_NAMES = [c.name for c in LH_STAGE_COLUMNS]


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
    """Union of columns across the object's landing files, in first-seen source order.

    Only files whose extension matches the configured format are inspected, so a misnamed
    file (e.g. orders_20260102.csv) cannot change the stage schema.
    """
    root = obj.landing_path(cfg)
    files = [f for f in _list_data_files(root) if f.endswith(f".{obj.source_format}")][:max_files]
    if not files:
        raise FileNotFoundError(f"No {obj.source_format} files found under {root}")
    seen: dict[str, None] = {}
    for f in files:
        for col in _columns_from_file(f, obj.source_format):
            if col.startswith("lh_"):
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
        return [ColumnSpec(c, "STRING", "Business column (as delivered)") for c in self.business_columns]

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
                          discover_business_columns(cfg, obj))
