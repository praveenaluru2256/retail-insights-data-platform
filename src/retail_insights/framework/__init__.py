"""Reusable metadata-driven framework.

Every Bronze / Silver / Gold pipeline uses these building blocks instead of hardcoding
per-table logic:

    config        FrameworkConfig, ObjectConfig, load_object_configs
    run_context   RunContext (run_id, job metadata)
    state         get_state, mark_success, mark_failure (watermarks)
    execution     ExecutionLogger (execution_log rows with row counts)
    errors        log_error, log_errors_df (error_log)
    notifications notify (notification_log)
    retry         run_with_retry
    sql_runner    run_sql_file (execute repo SQL scripts)
    pipeline      run_object_load (ties all of the above together)
    schema_evolution ensure_columns (additive ALTER TABLE)
    stage         LH columns, delivery modes, stage table DDL
    landing       file discovery, 8 file checks, error/ routing
    stage_load    landing -> stage load with LH columns
    batch         5-digit batch ids (metadata.batch_log)
"""

from .config import FrameworkConfig, ObjectConfig, load_object_configs, stage_schema_name
from .errors import ErrorType, Severity, log_error, log_errors_df
from .execution import ExecutionLogger, Layer, Status
from .batch import Batch, LazyBatch, allocate_batch, ensure_batch_log, next_batch_id, release_batch_if_unused
from .stage_load import (
    ObjectStageResult, add_lh_columns, archive_loaded_files, load_object_to_stage, read_as_delivered,
)
from .landing import (
    LandingFile, ValidationResult, discover_archived_files, discover_files, log_rejected_files, move_to_archive,
    s3_mirror_commands, s3_move_commands, validate_file,
    validate_object_files,
)
from .notifications import notify
from .pipeline import LoadOutcome, run_object_load
from .retry import RetryExhausted, run_with_retry
from .run_context import RunContext
from .schema_evolution import ColumnSpec, ensure_columns
from .stage import (
    LH_STAGE_COLUMNS, DeliveryMode, accepts_load_type, resolve_delivery_mode, stage_table_spec,
    table_delivery_mode,
)
from .sql_runner import run_sql_file, split_sql_statements
from .state import get_state, mark_failure, mark_success

__all__ = [
    "FrameworkConfig", "ObjectConfig", "load_object_configs", "stage_schema_name",
    "ErrorType", "Severity", "log_error", "log_errors_df",
    "ExecutionLogger", "Layer", "Status",
    "LandingFile", "ValidationResult", "discover_files", "log_rejected_files", "s3_mirror_commands",
    "validate_file", "validate_object_files",
    "Batch", "LazyBatch", "allocate_batch", "release_batch_if_unused", "ensure_batch_log", "next_batch_id",
    "ObjectStageResult", "add_lh_columns", "archive_loaded_files", "load_object_to_stage", "read_as_delivered",
    "discover_archived_files", "move_to_archive", "s3_move_commands",
    "notify",
    "LoadOutcome", "run_object_load",
    "RetryExhausted", "run_with_retry",
    "RunContext",
    "ColumnSpec", "ensure_columns",
    "LH_STAGE_COLUMNS", "DeliveryMode", "accepts_load_type", "resolve_delivery_mode", "stage_table_spec",
    "table_delivery_mode",
    "run_sql_file", "split_sql_statements",
    "get_state", "mark_failure", "mark_success",
]
