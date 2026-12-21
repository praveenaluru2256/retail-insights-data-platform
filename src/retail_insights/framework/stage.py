"""Stage layer definitions: LH columns, delivery modes and stage table DDL.

Stage = the current delivery of each object: a fixed set of LH (lineage / housekeeping) columns
FIRST, followed by the business columns exactly as delivered (STRING, source order).
New source columns (schema drift) are appended at the end, so the LH block never moves.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass

from .config import FrameworkConfig, ObjectConfig
from .schema_evolution import ColumnSpec


class DeliveryMode:
    FULL = "FULL"                # full snapshot: every row, every delivery
    INCREMENTAL = "INCREMENTAL"  # only new / changed / deleted rows since the last delivery
    ALL = (FULL, INCREMENTAL)
    ALIASES = {"CDC": INCREMENTAL, "DELTA": INCREMENTAL, "SNAPSHOT": FULL, "FULL_SNAPSHOT": FULL}


def resolve_delivery_mode(obj: ObjectConfig, load_type: str) -> str:
    """Folder wins for full snapshots; otherwise the object's configured mode.

    CDC feeds are INCREMENTAL deliveries whose deletes arrive as rows (lh_delete_flag = true).
    """
    if load_type.lower() == "full":
        return DeliveryMode.FULL
    mode = (obj.delivery_mode or DeliveryMode.INCREMENTAL).upper()
    mode = DeliveryMode.ALIASES.get(mode, mode)
    if mode not in DeliveryMode.ALL:
        raise ValueError(f"{obj.object_name}: unsupported delivery_mode '{obj.delivery_mode}'")
    return mode


# LH columns used in the Stage layer, always the FIRST columns of every stage table, in this order.
LH_STAGE_COLUMNS: list[ColumnSpec] = [
    ColumnSpec("lh_row_id", "BIGINT", "Record sequence number 1, 2, 3 ... within the load"),
    ColumnSpec("lh_batch_id", "STRING", "One id per pipeline run; every row loaded by that run shares it"),
    ColumnSpec("lh_source_row_num", "BIGINT", "Row number inside the source file (1 = first data row)"),
    ColumnSpec("lh_source_system", "STRING", "System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA"),
    ColumnSpec("lh_source_file_name", "STRING", "Source feed (object) the row came from, e.g. customers, products, orders"),
    ColumnSpec("lh_src_change_dts", "TIMESTAMP", "When the record changed in the source (cdc_ts, else updated_at)"),
    ColumnSpec("lh_delete_flag", "BOOLEAN", "false by default; true when the source deleted the record"),
    ColumnSpec("lh_delivery_mode", "STRING", "FULL (full snapshot) or INCREMENTAL"),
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
            f"COMMENT 'Stage: current delivery of {obj.source_system}.{obj.object_name} "
            f"(LH columns + business columns as delivered)'\n"
            f"TBLPROPERTIES ('retail_insights.layer' = 'stage', "
            f"'retail_insights.source_object' = '{obj.object_name}')"
        )


def stage_table_spec(cfg: FrameworkConfig, obj: ObjectConfig) -> StageTableSpec:
    return StageTableSpec(cfg.qualify(obj.stage_table or f"stage.{obj.object_name}"),
                          discover_business_columns(cfg, obj))
