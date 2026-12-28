# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Environment settings and per-object configuration from metadata.object_config."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .naming import lower_keys

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


@dataclass(frozen=True)
class FrameworkConfig:
    """Environment-level settings (catalog, schemas, landing root)."""

    environment: str = "dev"
    catalog: str = "retail_insights"
    metadata_schema: str = "metadata"
    landing_root: str = "/Volumes/retail_insights/landing/raw_files"
    archive_prefix: str = "archive"
    error_prefix: str = "error"
    timezone: str = "America/Chicago"    # processing dates (archive folders, LH_LOAD_DATE) are in this zone

    def table(self, name: str) -> str:
        """Fully qualified metadata table name, e.g. retail_insights.metadata.execution_log."""
        return f"{self.catalog}.{self.metadata_schema}.{name}"

    @classmethod
    def from_yaml(cls, path: str | Path) -> "FrameworkConfig":
        """Load config/environments/<env>.yaml. Falls back to defaults for missing keys."""
        import yaml  # available on Databricks runtimes; listed in requirements for local use

        with open(path, encoding="utf-8") as fh:
            raw: dict[str, Any] = yaml.safe_load(fh) or {}
        db = raw.get("databricks", {})
        storage = raw.get("storage", {})
        aws = raw.get("aws", {})
        return cls(
            environment=raw.get("environment", cls.environment),
            catalog=db.get("catalog", cls.catalog),
            metadata_schema=db.get("schemas", {}).get("metadata", cls.metadata_schema),
            landing_root=storage.get("landing_root", cls.landing_root),
            archive_prefix=aws.get("archive_prefix", cls.archive_prefix),
            error_prefix=aws.get("error_prefix", cls.error_prefix),
            timezone=raw.get("timezone", cls.timezone),
        )


# Source columns that are never loaded, per object. Not in object_config any more (ADR-030): only archived files from
# before Dec 2026 still carry them (customers.loyalty_tier was removed from the model, ADR-021). A reload of those files
# must skip them instead of stopping on a "new column".
EXCLUDED_SOURCE_COLUMNS: dict[str, tuple[str, ...]] = {"customers": ("loyalty_tier",)}

LAST_EXECUTION_STATUSES = ("SUCCESS", "FAILED", "ERROR", "RELOAD")


@dataclass(frozen=True)
class ObjectConfig:
    """One row of metadata.object_config (one row per source object and layer).

    Columns of the table: object_id, object_name, layer, source_system, source_format, source_location, target_table,
    business_key, scd_type, delta_column, is_active, updated_at, delivery_mode, last_run_id, last_execution_status.
    The other attributes below are code defaults, not columns.
    """

    # ---- metadata.object_config columns
    object_id: int
    object_name: str
    source_system: str
    source_format: str
    layer: str = "STAGE"                         # STAGE | BRONZE | SILVER | GOLD (the layer this row configures)
    source_location: str | None = None           # STAGE: landing folder raw/<system>; BRONZE: the stage table
    target_table: str | None = None              # the table the layer writes
    business_key: str | None = None              # comma-separated key column(s), e.g. STORE_ID,PRODUCT_ID
    scd_type: int | None = None                  # SILVER / GOLD dimensions: 1 = latest value, 2 = history
    delta_column: str | None = None              # STAGE: SYSTEMMODIFIEDDATE | LASTMODIFIEDDATE; BRONZE: LH_BATCH_ID
    is_active: bool = True
    delivery_mode: str = "INCREMENTAL"
    last_run_id: str | None = None               # job run id of the last execution of the object in this layer
    last_execution_status: str | None = None     # SUCCESS | FAILED | ERROR | RELOAD (RELOAD = rebuild on next run)
    updated_at: Any = None

    # ---- code defaults (not columns)
    change_ts_columns: list[str] = field(default_factory=lambda: ["SYSTEMMODIFIEDDATE", "LASTMODIFIEDDATE",
                                                                  "cdc_ts", "updated_at"])
    cdc_op_column: str | None = "cdc_op"         # archived files from before Dec 2026 still carry cdc_op (I/U/D)
    cdc_delete_value: str | None = "D"
    notification_recipients: list[str] = field(default_factory=list)   # error_notification.recipients

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "ObjectConfig":
        """From an object_config row. The table stores names in UPPER CASE (PAYMENTS, DELTA,
        RETAIL_INSIGHTS.STAGE_ADYEN.PAYMENTS); the code uses the lower case names of notebooks, files and tables."""
        row = lower_keys(row)
        names = cls.__dataclass_fields__.keys()
        data = {k: row[k] for k in names if k in row and row[k] is not None}
        for k in ("object_name", "source_format", "source_location", "target_table"):
            if isinstance(data.get(k), str):
                data[k] = data[k].lower()
        return cls(**data)

    @property
    def excluded_columns(self) -> list[str]:
        return list(EXCLUDED_SOURCE_COLUMNS.get(self.object_name, ()))

    @property
    def business_key_columns(self) -> list[str]:
        return [c.strip().upper() for c in (self.business_key or "").split(",") if c.strip()]

    @property
    def wants_reload(self) -> bool:
        return (self.last_execution_status or "").upper() == "RELOAD"


def load_object_configs(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    object_names: list[str] | None = None,
    only_active: bool = True,
    layer: str | None = "STAGE",
) -> list[ObjectConfig]:
    """Read object_config rows of one layer (None = every layer), optionally filtered, ordered by object_id."""
    from pyspark.sql import functions as F

    df = spark.table(cfg.table("object_config"))
    if layer:
        df = df.where(F.upper("LAYER") == layer.upper())
    if only_active:
        df = df.where("IS_ACTIVE")
    if object_names:
        df = df.where(F.upper("OBJECT_NAME").isin([n.strip().upper() for n in object_names]))
    rows = df.orderBy("OBJECT_ID").collect()
    return [ObjectConfig.from_row(r.asDict(recursive=True)) for r in rows]
