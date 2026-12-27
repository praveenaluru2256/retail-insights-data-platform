"""Reusable metadata-driven framework.

Every Bronze / Silver / Gold pipeline uses these building blocks instead of hardcoding
per-table logic:

    config        FrameworkConfig, ObjectConfig, load_object_configs
    run_context   RunContext (run_id, job metadata)
    state         get_state, mark_success, mark_failure (watermarks)
    execution     ExecutionLogger (execution_log rows with row counts)
    errors        log_error, log_errors_df (execution_error)
    notifications notify (error_notification)
    retry         run_with_retry
    sql_runner    run_sql_file (execute repo SQL scripts)
    pipeline      run_object_load (ties all of the above together)
    schema_evolution ColumnSpec (column name, type, comment)
    stage         LH columns, delivery modes, column standard
    landing       file discovery (raw/<system>/), file checks, archive/ and error/ routing
    stage_load    LH columns + delta-column epoch helpers
    batch         5-digit batch ids (metadata.batch_log)
"""

from .config import FrameworkConfig, ObjectConfig, load_object_configs, stage_schema_name
from .errors import ErrorType, Severity, log_error, log_errors_df
from .execution import ExecutionLogger, Layer, Status
from .batch import Batch, LazyBatch, allocate_batch, next_batch_id
from .stage_load import add_lh_columns, epoch_millis, epoch_seconds, epoch_to_datetime, millis_to_datetime
from .landing import (
    UNRECOGNISED, LandingFile, ValidationResult, dated_rel_path, discover_archived_files, discover_files,
    discover_unrecognised_files, log_rejected_files, move_to_archive, move_to_error, s3_mirror_commands,
    s3_move_commands, system_folder, validate_file, validate_object_files, validate_unrecognised_files,
)
from .notifications import notify
from .pipeline import LoadOutcome, run_object_load
from .retry import RetryExhausted, run_with_retry
from .run_context import RunContext
from .schema_evolution import ColumnSpec
from .stage import (
    LH_STAGE_COLUMNS, DeliveryMode, resolve_delivery_mode, table_delivery_mode,
)
from .sql_runner import run_sql_file, split_sql_statements
from .state import get_state, mark_failure, mark_success

__all__ = [
    "FrameworkConfig", "ObjectConfig", "load_object_configs", "stage_schema_name",
    "ErrorType", "Severity", "log_error", "log_errors_df",
    "ExecutionLogger", "Layer", "Status",
    "LandingFile", "ValidationResult", "discover_files", "log_rejected_files", "s3_mirror_commands",
    "validate_file", "validate_object_files",
    "Batch", "LazyBatch", "allocate_batch", "next_batch_id",
    "add_lh_columns", "epoch_millis", "epoch_seconds", "epoch_to_datetime", "millis_to_datetime",
    "discover_archived_files", "move_to_archive", "s3_move_commands",
    "UNRECOGNISED", "dated_rel_path", "discover_unrecognised_files", "move_to_error", "system_folder",
    "validate_unrecognised_files",
    "notify",
    "LoadOutcome", "run_object_load",
    "RetryExhausted", "run_with_retry",
    "RunContext",
    "ColumnSpec",
    "LH_STAGE_COLUMNS", "DeliveryMode", "resolve_delivery_mode", "table_delivery_mode",
    "run_sql_file", "split_sql_statements",
    "get_state", "mark_failure", "mark_success",
]
