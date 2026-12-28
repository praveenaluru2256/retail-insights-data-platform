"""Identify the current run so every log row can be tied back to a job run."""

from __future__ import annotations

import getpass
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class RunContext:
    """run_id groups every execution of one notebook / workflow run.

    In a Databricks job, pass {{job.run_id}}, {{job.id}} and {{task.name}} as notebook
    parameters (Phase 7). Interactively, a UUID prefixed with 'manual-' is used.
    """

    run_id: str = field(default_factory=lambda: f"manual-{uuid.uuid4()}")
    job_id: str | None = None
    task_key: str | None = None
    executed_by: str | None = None
    batch_id: int | None = None  # 5-digit batch number (metadata.batch_log), set by with_batch()
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @classmethod
    def from_params(cls, run_id: str | None = None, job_id: str | None = None,
                    task_key: str | None = None, executed_by: str | None = None) -> "RunContext":
        def clean(v: str | None) -> str | None:
            # Unresolved job placeholders such as '{{job.run_id}}' count as missing.
            return None if not v or v.startswith("{{") else v

        user = executed_by
        if not user:
            try:
                user = getpass.getuser()
            except Exception:  # noqa: BLE001 - user lookup is best effort
                user = None
        return cls(
            run_id=clean(run_id) or f"manual-{uuid.uuid4()}",
            job_id=clean(job_id),
            task_key=clean(task_key),
            executed_by=user,
        )

    def with_batch(self, batch_id: int) -> "RunContext":
        """Copy of this context carrying the run's 5-digit batch id."""
        from dataclasses import replace

        return replace(self, batch_id=int(batch_id))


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
