"""Additive schema changes for existing Delta tables (safe to re-run)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    data_type: str
    comment: str = ""

    def ddl(self) -> str:
        comment = self.comment.replace("'", "\\'")
        return f"`{self.name}` {self.data_type}" + (f" COMMENT '{comment}'" if comment else "")


def missing_columns(existing: list[str], wanted: list[ColumnSpec]) -> list[ColumnSpec]:
    have = {c.lower() for c in existing}
    return [c for c in wanted if c.name.lower() not in have]


def ensure_columns(spark: "SparkSession", table: str, wanted: list[ColumnSpec]) -> list[str]:
    """Add any columns from `wanted` that the table does not have yet. Returns names added.

    Delta appends new columns at the end; existing data reads them as NULL.
    """
    to_add = missing_columns(spark.table(table).columns, wanted)
    if to_add:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(c.ddl() for c in to_add)})")
    return [c.name for c in to_add]


def sync_column_comments(spark: "SparkSession", table: str, columns: list[ColumnSpec]) -> list[str]:
    """Make column comments match the specs (metadata-only change, no data rewrite)."""
    current = {r["col_name"]: (r["comment"] or "") for r in spark.sql(f"DESCRIBE TABLE {table}").collect()
               if r["col_name"] and not r["col_name"].startswith("#")}
    changed = []
    for c in columns:
        if c.name in current and current[c.name] != c.comment:
            comment = c.comment.replace("'", "\\'")
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{c.name}` COMMENT '{comment}'")
            changed.append(c.name)
    return changed


# Columns added to metadata.object_config in Phase 4.1 (keep in sync with 01_create_metadata_tables.sql)
OBJECT_CONFIG_V2_COLUMNS = [
    ColumnSpec("delivery_mode", "STRING",
               "Delivery mode of the stage table: INCREMENTAL (the first delivery is the baseline, later ones CDC changes)"),
    ColumnSpec("stage_table", "STRING", "Target Stage table: stage_<system_of_record>.<object>, e.g. stage_salesforce.customers"),
    ColumnSpec("change_ts_columns", "ARRAY<STRING>",
               "Source columns for LH_SRC_CHANGE_DTS, first non-null wins (e.g. [cdc_ts, updated_at])"),
    ColumnSpec("excluded_columns", "ARRAY<STRING>",
               "Source columns never loaded into stage (and so never into bronze / silver / gold), e.g. [loyalty_tier]"),
]

# Phase 4.3 additions to metadata.execution_log (added in place on existing deployments)
EXECUTION_LOG_V2_COLUMNS: list[ColumnSpec] = [
    ColumnSpec("batch_id", "INT", "5-digit batch number of the run (metadata.batch_log, = LH_BATCH_ID); NULL when nothing was loaded"),
]
