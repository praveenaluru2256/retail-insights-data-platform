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
"""

from .config import FrameworkConfig, ObjectConfig, load_object_configs
from .errors import ErrorType, Severity, log_error, log_errors_df
from .execution import ExecutionLogger, Layer, Status
from .notifications import notify
from .pipeline import LoadOutcome, run_object_load
from .retry import RetryExhausted, run_with_retry
from .run_context import RunContext
from .sql_runner import run_sql_file, split_sql_statements
from .state import get_state, mark_failure, mark_success

__all__ = [
    "FrameworkConfig", "ObjectConfig", "load_object_configs",
    "ErrorType", "Severity", "log_error", "log_errors_df",
    "ExecutionLogger", "Layer", "Status",
    "notify",
    "LoadOutcome", "run_object_load",
    "RetryExhausted", "run_with_retry",
    "RunContext",
    "run_sql_file", "split_sql_statements",
    "get_state", "mark_failure", "mark_success",
]
