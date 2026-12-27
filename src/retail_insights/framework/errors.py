"""Error logging into metadata.execution_error (one row per error)."""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

from .config import FrameworkConfig
from .run_context import RunContext

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession


class ErrorType:
    FILE_VALIDATION = "FILE_VALIDATION"   # bad name / date / format / empty -> file goes to error/
    DATA_QUALITY = "DATA_QUALITY"         # an ERROR data-quality rule failed (details in dq_results)
    RUNTIME = "RUNTIME"                   # exception while processing


class Severity:
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


def log_error(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    ctx: RunContext,
    *,
    error_type: str,
    error_message: str,
    error_code: str | None = None,
    severity: str = Severity.ERROR,
    execution_id: str | None = None,
    object_id: int | None = None,
    object_name: str | None = None,
    layer: str | None = None,
    source_file: str | None = None,
    record_key: str | None = None,
    record_payload: str | None = None,
) -> str:
    """Insert one error row and return its error_id."""
    error_id = str(uuid.uuid4())
    spark.sql(
        f"""
        INSERT INTO {cfg.table('execution_error')}
          (error_id, execution_id, run_id, object_id, object_name, layer, error_type, error_code,
           error_message, source_file, record_key, record_payload, severity, created_at)
        VALUES (:error_id, :execution_id, :run_id, :object_id, :object_name, :layer, :error_type,
                :error_code, :error_message, :source_file, :record_key, :record_payload, :severity,
                current_timestamp())
        """,
        args={
            "error_id": error_id, "execution_id": execution_id, "run_id": ctx.run_id,
            "object_id": object_id, "object_name": object_name, "layer": layer,
            "error_type": error_type, "error_code": error_code,
            "error_message": (error_message or "")[:4000], "source_file": source_file,
            "record_key": record_key, "record_payload": record_payload, "severity": severity,
        },
    )
    return error_id


def log_errors_df(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    ctx: RunContext,
    rejected: "DataFrame",
    *,
    key_columns: list[str],
    error_code_col: str,
    error_message_col: str,
    execution_id: str | None,
    object_id: int,
    object_name: str,
    layer: str,
    error_type: str = ErrorType.DATA_QUALITY,
    severity: str = Severity.WARNING,
    source_file_col: str | None = None,
) -> int:
    """Bulk-insert rejected records (one row each) from a DataFrame. Returns the row count.

    `rejected` must contain the business key columns plus columns holding the error code and
    message. The full record is stored as JSON in record_payload for later investigation.
    """
    from pyspark.sql import functions as F

    payload_cols = [c for c in rejected.columns if c not in (error_code_col, error_message_col)]
    out = rejected.select(
        F.expr("uuid()").alias("error_id"),
        F.lit(execution_id).cast("string").alias("execution_id"),
        F.lit(ctx.run_id).alias("run_id"),
        F.lit(object_id).cast("int").alias("object_id"),
        F.lit(object_name).alias("object_name"),
        F.lit(layer).alias("layer"),
        F.lit(error_type).alias("error_type"),
        F.col(error_code_col).cast("string").alias("error_code"),
        F.col(error_message_col).cast("string").alias("error_message"),
        (F.col(source_file_col).cast("string") if source_file_col else F.lit(None).cast("string")).alias("source_file"),
        F.concat_ws("|", *[F.col(k).cast("string") for k in key_columns]).alias("record_key"),
        F.to_json(F.struct(*[F.col(c) for c in payload_cols])).alias("record_payload"),
        F.lit(severity).alias("severity"),
        F.current_timestamp().alias("created_at"),
    )
    n = out.count()
    if n:
        out.write.mode("append").saveAsTable(cfg.table("execution_error"))
    return n
