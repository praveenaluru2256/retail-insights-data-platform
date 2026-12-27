"""Environment settings and per-object configuration from metadata.object_config."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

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

    def table(self, name: str) -> str:
        """Fully qualified metadata table name, e.g. retail_insights.metadata.execution_log."""
        return f"{self.catalog}.{self.metadata_schema}.{name}"

    def qualify(self, schema_table: str) -> str:
        """'bronze.customers' -> 'retail_insights.bronze.customers'."""
        return schema_table if schema_table.count(".") == 2 else f"{self.catalog}.{schema_table}"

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
        )


# Source columns that are never loaded, per object. Not in object_config any more (ADR-030): only archived files from
# before Dec 2026 still carry them (customers.loyalty_tier was removed from the model, ADR-021). A reload of those files
# must skip them instead of stopping on a "new column".
EXCLUDED_SOURCE_COLUMNS: dict[str, tuple[str, ...]] = {"customers": ("loyalty_tier",)}

LAST_EXECUTION_STATUSES = ("SUCCESS", "FAILED", "ERROR", "RELOAD")


@dataclass(frozen=True)
class ObjectConfig:
    """One row of metadata.object_config (one row per source object).

    Columns of the table: object_id, object_name, source_system, source_format, watermark_column, is_active,
    updated_at, delivery_mode, last_run_id, last_layer, last_execution_status. The other attributes below are code defaults
    (they used to be columns and are still read by the older discovery / bronze helpers).
    """

    # ---- metadata.object_config columns
    object_id: int
    object_name: str
    source_system: str
    source_format: str
    watermark_column: str | None = None          # SYSTEMMODIFIEDDATE | LASTMODIFIEDDATE (stage delta column)
    is_active: bool = True
    delivery_mode: str = "INCREMENTAL"
    last_run_id: str | None = None               # job run id of the last execution of the object
    last_layer: str | None = None                # layer of the last execution: STAGE | BRONZE | SILVER | GOLD
    last_execution_status: str | None = None     # SUCCESS | FAILED | ERROR | RELOAD (RELOAD = reload on next run)
    updated_at: Any = None

    # ---- code defaults (not columns)
    change_ts_columns: list[str] = field(default_factory=lambda: ["SYSTEMMODIFIEDDATE", "LASTMODIFIEDDATE",
                                                                  "cdc_ts", "updated_at"])
    cdc_op_column: str | None = "cdc_op"         # archived files from before Dec 2026 still carry cdc_op (I/U/D)
    cdc_delete_value: str | None = "D"
    primary_keys: list[str] = field(default_factory=list)
    source_options: dict[str, str] = field(default_factory=dict)
    max_retries: int = 0
    retry_delay_seconds: int = 0
    notify_on_failure: bool = True
    notification_recipients: list[str] = field(default_factory=list)
    load_order: int = 0

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "ObjectConfig":
        names = cls.__dataclass_fields__.keys()
        data = {k: row[k] for k in names if k in row and row[k] is not None}
        return cls(**data)

    @property
    def excluded_columns(self) -> list[str]:
        return list(EXCLUDED_SOURCE_COLUMNS.get(self.object_name, ()))

    @property
    def stage_table(self) -> str:
        return f"{stage_schema_name(self.source_system)}.{self.object_name}"

    @property
    def landing_subpath(self) -> str:
        return f"raw/{(self.source_system or '').lower()}"

    @property
    def file_name_regex(self) -> str:
        return rf"^{self.object_name}(_[0-9]{{8}})?\.{self.source_format}$"

    @property
    def wants_reload(self) -> bool:
        return (self.last_execution_status or "").upper() == "RELOAD"

    def landing_path(self, cfg: FrameworkConfig) -> str:
        return f"{cfg.landing_root.rstrip('/')}/{self.landing_subpath}"


def stage_schema_name(source_system: str | None) -> str:
    """Stage schema per system of record: SALESFORCE -> stage_salesforce, SAP_S4HANA -> stage_sap_s4hana."""
    import re

    system = re.sub(r"[^a-z0-9]+", "_", (source_system or "unknown").lower()).strip("_")
    return f"stage_{system}"


def load_object_configs(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    object_names: list[str] | None = None,
    only_active: bool = True,
) -> list[ObjectConfig]:
    """Read object_config, optionally filtered, ordered by object_id."""
    df = spark.table(cfg.table("object_config"))
    if only_active:
        df = df.where("is_active")
    if object_names:
        df = df.where(df.object_name.isin([n.strip() for n in object_names]))
    rows = df.orderBy("object_id").collect()
    return [ObjectConfig.from_row(r.asDict(recursive=True)) for r in rows]
