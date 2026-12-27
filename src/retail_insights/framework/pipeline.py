"""run_object_load: the single entry point every layer uses to process one object.

It wires the framework pieces together so Bronze / Silver / Gold code only implements the
actual transformation (`work`):

    attempt 1 ──► ExecutionLogger(RUNNING) ──► work(ex) ──► SUCCEEDED ──► mark_success (watermark)
        │ exception                                                    └─ SKIPPED (no state change)
        ▼
    execution_error (WARNING) ─► wait ─► attempt 2 ... ─► all attempts failed:
                                                    execution_error (CRITICAL) + mark_failure
                                                    + error_notification (if notify_on_failure)
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Callable

from .config import FrameworkConfig, ObjectConfig
from .errors import ErrorType, Severity, log_error
from .execution import ExecutionLogger, Status
from .notifications import notify
from .retry import RetryExhausted, run_with_retry
from .run_context import RunContext
from .state import mark_failure, mark_success

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


@dataclass
class LoadOutcome:
    object_name: str
    status: str
    execution_id: str | None
    attempts: int
    message: str | None = None


def run_object_load(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    ctx: RunContext,
    obj: ObjectConfig,
    *,
    layer: str,
    work: Callable[[ExecutionLogger], None],
    load_type: str | None = None,
    load_date: date | None = None,
    source_file: str | None = None,
    update_state: bool = True,
    raise_on_failure: bool = False,
    sleep: Callable[[float], None] | None = None,
) -> LoadOutcome:
    """Run `work` for one object with logging, retries, state and notifications."""
    last: dict[str, ExecutionLogger] = {}

    def attempt(n: int) -> ExecutionLogger:
        with ExecutionLogger(spark, cfg, ctx, obj, layer, load_type=load_type, load_date=load_date,
                             source_file=source_file, attempt=n) as ex:
            last["ex"] = ex
            work(ex)
        return ex

    def on_retry(n: int, exc: BaseException, wait: float) -> None:
        log_error(spark, cfg, ctx, error_type=ErrorType.RUNTIME, error_code=type(exc).__name__,
                  error_message=f"Attempt {n} failed, retrying in {wait:.0f}s: {exc}",
                  severity=Severity.WARNING, execution_id=last["ex"].execution_id,
                  object_id=obj.object_id, object_name=obj.object_name, layer=layer,
                  source_file=source_file)

    kwargs = {"sleep": sleep} if sleep else {}
    try:
        ex = run_with_retry(attempt, max_retries=obj.max_retries, delay_seconds=obj.retry_delay_seconds,
                            on_retry=on_retry, **kwargs)
    except RetryExhausted as failure:
        ex = last.get("ex")
        exec_id = ex.execution_id if ex else None
        log_error(spark, cfg, ctx, error_type=ErrorType.RUNTIME,
                  error_code=type(failure.last_exception).__name__,
                  error_message=str(failure), severity=Severity.CRITICAL, execution_id=exec_id,
                  object_id=obj.object_id, object_name=obj.object_name, layer=layer,
                  source_file=source_file)
        if update_state:
            mark_failure(spark, cfg, obj.object_id, ctx.run_id)
        if obj.notify_on_failure:
            notify(spark, cfg, ctx, severity="ERROR", recipients=obj.notification_recipients,
                   execution_id=exec_id, object_id=obj.object_id,
                   subject=f"[{cfg.environment}] {layer} load FAILED: {obj.object_name}",
                   message=f"run_id={ctx.run_id} attempts={failure.attempts} error={failure.last_exception}")
        if raise_on_failure:
            raise
        return LoadOutcome(obj.object_name, Status.FAILED, exec_id, failure.attempts, str(failure.last_exception))

    if update_state and ex.status == Status.SUCCEEDED:
        mark_success(spark, cfg, obj.object_id, ctx.run_id, load_type or "incremental", load_date, ex.watermark_after,
                     watermark_epoch=ex.watermark_epoch_after)
    return LoadOutcome(obj.object_name, ex.status, ex.execution_id, ex.attempt, ex.message)
