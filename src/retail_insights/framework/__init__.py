# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Reusable metadata-driven framework (the building blocks every layer's notebooks use):

    config          FrameworkConfig, ObjectConfig, load_object_configs (metadata.object_config)
    run_context     RunContext (run_id, job metadata)
    state           get_state, mark_success, mark_failure (metadata.object_state: watermark per object and layer)
    execution       ExecutionLogger, Layer, Status (metadata.execution_log)
    errors          log_error (metadata.execution_error)
    notifications   notify (metadata.error_notification)
    batch           allocate_batch (5-digit batch ids, metadata.batch_log)
    retry           with_conflict_retry (retry a Delta concurrent-write conflict on a shared metadata table)
    landing         dated_rel_path (archive/ and error/ paths)
    stage           LH columns, delivery mode, business column standard
    stage_load      add_lh_columns, epoch_millis (delta-column comparison)
    s3_bridge       S3 <-> landing volume helpers (put_delivery_s3)
    schema_evolution ColumnSpec (column name, type, comment)

The stage load itself is in retail_insights.macros (get_increment_stage and helpers).
"""

from .batch import Batch, allocate_batch, next_batch_id
from .config import LAST_EXECUTION_STATUSES, FrameworkConfig, ObjectConfig, load_object_configs
from .errors import ErrorType, Severity, error_trace, log_error
from .execution import ExecutionLogger, Layer, Status
from .landing import dated_rel_path
from .notifications import notify
from .retry import is_conflict, with_conflict_retry
from .run_context import RunContext
from .schema_evolution import ColumnSpec
from .stage import LH_STAGE_COLUMNS, DeliveryMode, table_delivery_mode
from .stage_load import add_lh_columns, epoch_millis
from .state import get_state, mark_failure, mark_success

__all__ = [
    "Batch", "allocate_batch", "next_batch_id",
    "LAST_EXECUTION_STATUSES", "FrameworkConfig", "ObjectConfig", "load_object_configs",
    "ErrorType", "Severity", "error_trace", "log_error",
    "ExecutionLogger", "Layer", "Status",
    "dated_rel_path",
    "notify",
    "is_conflict", "with_conflict_retry",
    "RunContext",
    "ColumnSpec",
    "LH_STAGE_COLUMNS", "DeliveryMode", "table_delivery_mode",
    "add_lh_columns", "epoch_millis",
    "get_state", "mark_failure", "mark_success",
]
