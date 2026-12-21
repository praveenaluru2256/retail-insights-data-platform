"""Identify the current run so every log row can be tied back to a job run."""

from __future__ import annotations

import getpass
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone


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
