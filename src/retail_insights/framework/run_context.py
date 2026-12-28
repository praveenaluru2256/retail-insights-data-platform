# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Identify the current run so every log row can be tied back to a job run."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class RunContext:
    """run_id groups every execution of one notebook / workflow run.

    run_id comes from the job parameter {{job.run_id}} (interactively: a UUID prefixed with 'manual-').
    job_id and task_key are read from the notebook's Databricks context when they are not passed (serverless
    job runs carry jobId but not always taskKey: then a job run uses default_task_key, the task naming rule
    <layer>_<object>, and an interactive run keeps task_key NULL), and
    executed_by is the Spark session user (current_user(): the job's run-as identity), so batch_log,
    dq_results and dq_logs always say which job, task and identity wrote them.
    """

    run_id: str = field(default_factory=lambda: f"manual-{uuid.uuid4()}")
    job_id: str | None = None
    task_key: str | None = None
    executed_by: str | None = None
    batch_id: int | None = None  # 5-digit batch number (metadata.batch_log), set by with_batch()
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @classmethod
    def from_params(cls, run_id: str | None = None, job_id: str | None = None,
                    task_key: str | None = None, executed_by: str | None = None,
                    default_task_key: str | None = None) -> "RunContext":
        def clean(v: str | None) -> str | None:
            # Unresolved job placeholders such as '{{job.run_id}}' count as missing.
            return None if not v or str(v).startswith("{{") else str(v)

        nb = notebook_context()
        job_run = clean(run_id) is not None
        return cls(
            run_id=clean(run_id) or f"manual-{uuid.uuid4()}",
            job_id=clean(job_id) or clean(nb.get("jobId")),
            task_key=(clean(task_key) or clean(nb.get("taskKey")) or clean(nb.get("jobTaskKey"))
                      or (clean(default_task_key).lower() if job_run and clean(default_task_key) else None)),
            executed_by=clean(executed_by) or current_user() or clean(nb.get("user")),
        )

    def with_batch(self, batch_id: int) -> "RunContext":
        """Copy of this context carrying the run's 5-digit batch id."""
        from dataclasses import replace

        return replace(self, batch_id=int(batch_id))


def notebook_context() -> dict:
    """The Databricks notebook context as a flat dict (jobId, taskKey, user, ...); {} outside Databricks.

    A job task's context carries jobId and taskKey; an interactive run has neither (they stay NULL).
    """
    try:
        from databricks.sdk.runtime import dbutils  # type: ignore[import-not-found]
        raw = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson())
    except Exception:  # noqa: BLE001 - not on Databricks / context not available
        return {}
    flat: dict = {}
    for part in ("attributes", "tags", "extraContext"):
        if isinstance(raw.get(part), dict):
            flat.update({k: v for k, v in raw[part].items() if v not in (None, "")})
    flat.update({k: v for k, v in raw.items() if isinstance(v, (str, int)) and v != ""})
    return flat


def current_user() -> str | None:
    """The identity the Spark session runs as (a job's run-as user or service principal); None without Spark."""
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        return spark.sql("SELECT current_user()").first()[0] if spark is not None else None
    except Exception:  # noqa: BLE001 - best effort
        return None


def processing_date(value: str | None, tz: str = "America/Chicago") -> date:
    """The run's processing date (archive/<system>/YYYY/MM/DD folder and LH_LOAD_DATE) in the platform's time zone.

    value is the notebook's run_date parameter:
      ''                       -> today in tz (manual runs)
      'YYYY-MM-DD'             -> that date, as given (to replay a day by hand)
      ISO datetime (job start) -> converted from UTC to tz. Jobs pass {{job.start_time.iso_datetime}}, which Databricks
                                  resolves in UTC: a run at 22:10 in Chicago starts at 04:10 UTC the next day, so the
                                  UTC date alone would file the delivery under tomorrow.
    An unresolved placeholder such as '{{job.start_time.iso_datetime}}' counts as empty.
    """
    zone = ZoneInfo(tz)
    text = (value or "").strip()
    if not text or text.startswith("{{"):
        return datetime.now(zone).date()
    if len(text) == 10:                                   # plain date
        return date.fromisoformat(text)
    if text.isdigit():                                    # epoch milliseconds
        return datetime.fromtimestamp(int(text) / 1000, timezone.utc).astimezone(zone).date()
    ts = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if ts.tzinfo is None:                                 # job times are UTC
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(zone).date()
