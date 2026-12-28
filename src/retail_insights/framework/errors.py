# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Error logging into metadata.execution_error (one row per error)."""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

from .config import FrameworkConfig
from .run_context import RunContext
from .naming import up

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


class ErrorType:
    FILE_VALIDATION = "FILE_VALIDATION"   # bad name / date / format / empty -> file goes to error/
    DATA_QUALITY = "DATA_QUALITY"         # an ERROR data-quality rule failed (details in dq_results)
    RUNTIME = "RUNTIME"                   # exception while processing


class Severity:
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


def error_trace(exc: BaseException, limit: int = 4000) -> str:
    """The last lines of the exception's traceback (record_payload of RUNTIME errors), at most `limit` chars."""
    import traceback

    text = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    return text[-limit:]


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
            "object_id": object_id, "object_name": up(object_name), "layer": up(layer),
            "error_type": up(error_type), "error_code": up(error_code),
            "error_message": up((error_message or "")[:4000]), "source_file": up(source_file),
            "record_key": up(record_key), "record_payload": up(record_payload), "severity": up(severity),
        },
    )
    return error_id
