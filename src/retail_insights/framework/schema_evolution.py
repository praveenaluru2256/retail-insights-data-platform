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
    ColumnSpec("watermark_column", "STRING",
               "Delta column (stage column name, e.g. LASTMODIFIEDDATE): only rows with epoch(delta column) > "
               "object_state.last_watermark_epoch are loaded"),
]

# Phase 4.3 additions to metadata.execution_log (added in place on existing deployments)
EXECUTION_LOG_V2_COLUMNS: list[ColumnSpec] = [
    ColumnSpec("batch_id", "INT", "5-digit batch number of the run (metadata.batch_log, = LH_BATCH_ID); NULL when nothing was loaded"),
    ColumnSpec("watermark_epoch_before", "BIGINT", "Stage: watermark (epoch seconds) the file was filtered with"),
    ColumnSpec("watermark_epoch_after", "BIGINT", "Stage: watermark (epoch seconds) after the file = max delta column loaded"),
    ColumnSpec("rows_filtered", "BIGINT", "Stage: rows of the file not loaded because their delta column <= watermark"),
]

# Delta-column watermark in metadata.object_state (added in place on existing deployments)
OBJECT_STATE_V2_COLUMNS: list[ColumnSpec] = [
    ColumnSpec("last_watermark_epoch", "BIGINT",
               "Max delta column (object_config.watermark_column) loaded into stage, as epoch seconds (UTC); "
               "the next load reads only rows above it"),
]
