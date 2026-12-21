"""Stage layer definitions: LH columns, delivery modes and stage table DDL.

Stage = the current delivery of each object, business columns exactly as delivered (STRING)
plus a fixed set of LH (lineage / housekeeping) columns. Business columns come first, in the
order the source delivers them; LH columns are always appended in the order below.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass

from .config import FrameworkConfig, ObjectConfig
from .schema_evolution import ColumnSpec


class DeliveryMode:
    FULL = "FULL"                # complete snapshot
    INCREMENTAL = "INCREMENTAL"  # new / changed rows, no change flag
    CDC = "CDC"                  # rows carry an I / U / D change flag
    ALL = (FULL, INCREMENTAL, CDC)


def resolve_delivery_mode(obj: ObjectConfig, load_type: str) -> str:
    """Folder wins for full snapshots; otherwise the object's configured mode."""
    if load_type.lower() == "full":
        return DeliveryMode.FULL
    mode = (obj.delivery_mode or DeliveryMode.CDC).upper()
    if mode not in DeliveryMode.ALL:
        raise ValueError(f"{obj.object_name}: unsupported delivery_mode '{obj.delivery_mode}'")
    return mode


# LH columns used in the Stage layer (agreed set; other LH columns are added in later layers)
LH_STAGE_COLUMNS: list[ColumnSpec] = [
    ColumnSpec("lh_row_id", "STRING",
               "Deterministic row id: sha2(source_system|file name|row num). Same row reloaded -> same id"),
    ColumnSpec("lh_batch_id", "STRING", "Pipeline run that loaded the row (job run id)"),
    ColumnSpec("lh_source_system", "STRING", "Source system, e.g. retail_pos"),
    ColumnSpec("lh_source_file_name", "STRING", "File the row came from"),
    ColumnSpec("lh_src_change_dts", "TIMESTAMP",
               "When the row changed in the source: first non-null of change_ts_columns (cdc_ts, updated_at)"),
    ColumnSpec("lh_source_row_num", "BIGINT", "1-based data row position inside the source file"),
    ColumnSpec("lh_delete_flag", "BOOLEAN", "true when the source deleted the row (cdc_op = D)"),
    ColumnSpec("lh_loaded_dts", "TIMESTAMP", "When the row was written to Stage"),
    ColumnSpec("lh_delivery_mode", "STRING", "FULL | INCREMENTAL | CDC"),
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
        return [*self.business_columns, *LH_STAGE_COLUMN_NAMES]

    def business_column_specs(self) -> list[ColumnSpec]:
        return [ColumnSpec(c, "STRING", "Business column (as delivered)") for c in self.business_columns]

    def create_ddl(self, obj: ObjectConfig) -> str:
        cols = ",\n  ".join(c.ddl() for c in [*self.business_column_specs(), *LH_STAGE_COLUMNS])
        return (
            f"CREATE TABLE IF NOT EXISTS {self.table} (\n  {cols}\n)\n"
            f"COMMENT 'Stage: current delivery of {obj.source_system}.{obj.object_name} "
            f"(business columns as delivered + LH columns)'\n"
            f"TBLPROPERTIES ('retail_insights.layer' = 'stage', "
            f"'retail_insights.source_object' = '{obj.object_name}')"
        )


def stage_table_spec(cfg: FrameworkConfig, obj: ObjectConfig) -> StageTableSpec:
    return StageTableSpec(cfg.qualify(obj.stage_table or f"stage.{obj.object_name}"),
                          discover_business_columns(cfg, obj))
