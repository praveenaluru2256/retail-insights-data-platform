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


@dataclass(frozen=True)
class ObjectConfig:
    """One row of metadata.object_config."""

    object_id: int
    object_name: str
    source_system: str
    source_format: str
    landing_subpath: str
    file_name_regex: str
    primary_keys: list[str]
    bronze_table: str
    silver_table: str
    load_order: int
    is_active: bool
    max_retries: int
    retry_delay_seconds: int
    notify_on_failure: bool
    dq_enabled: bool
    source_options: dict[str, str] = field(default_factory=dict)
    watermark_column: str | None = None
    cdc_op_column: str | None = None
    cdc_delete_value: str | None = None
    gold_table: str | None = None
    gold_scd_type: str | None = None
    notification_recipients: list[str] = field(default_factory=list)
    description: str | None = None
    delivery_mode: str = "INCREMENTAL"
    stage_table: str | None = None
    change_ts_columns: list[str] = field(default_factory=lambda: ["cdc_ts", "updated_at"])
    excluded_columns: list[str] = field(default_factory=list)   # source columns never loaded (e.g. loyalty_tier)

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "ObjectConfig":
        names = cls.__dataclass_fields__.keys()
        data = {k: row[k] for k in names if k in row}
        data["primary_keys"] = list(data.get("primary_keys") or [])
        data["source_options"] = dict(data.get("source_options") or {})
        data["notification_recipients"] = list(data.get("notification_recipients") or [])
        if data.get("delivery_mode") is None:
            data.pop("delivery_mode", None)
        if data.get("change_ts_columns") is None:
            data.pop("change_ts_columns", None)
        else:
            data["change_ts_columns"] = list(data["change_ts_columns"])
        data["excluded_columns"] = [c.lower() for c in (data.get("excluded_columns") or [])]
        if not data.get("stage_table"):
            data["stage_table"] = f"{stage_schema_name(data.get('source_system'))}.{data['object_name']}"
        return cls(**data)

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
    """Read object_config, optionally filtered, ordered by load_order then object_id."""
    df = spark.table(cfg.table("object_config"))
    if only_active:
        df = df.where("is_active")
    if object_names:
        df = df.where(df.object_name.isin([n.strip() for n in object_names]))
    rows = df.orderBy("load_order", "object_id").collect()
    return [ObjectConfig.from_row(r.asDict(recursive=True)) for r in rows]
