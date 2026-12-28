# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Failure alerts recorded in metadata.error_notification.

Free Edition serverless has restricted outbound network access, so the framework does not
send email itself. Every alert is written to error_notification (status LOGGED). Real delivery is
done by each job's on-failure email, and a SQL alert on error_notification can page on
ERROR rows.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

from .config import FrameworkConfig
from .run_context import RunContext
from .naming import up

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


class Channel:
    LOG = "LOG"
    EMAIL = "EMAIL"
    WEBHOOK = "WEBHOOK"


def notify(
    spark: "SparkSession",
    cfg: FrameworkConfig,
    ctx: RunContext,
    *,
    subject: str,
    message: str,
    severity: str = "ERROR",
    recipients: list[str] | None = None,
    execution_id: str | None = None,
    object_id: int | None = None,
    channel: str = Channel.LOG,
) -> str:
    """Record a notification and return its id. Also printed so it shows in the job output."""
    notification_id = str(uuid.uuid4())
    print(f"[NOTIFY][{severity}] {subject} :: {message}")
    spark.sql(
        f"""
        INSERT INTO {cfg.table('error_notification')}
          (notification_id, run_id, execution_id, object_id, channel, severity, recipients,
           subject, message, status, created_at)
        SELECT :notification_id, :run_id, :execution_id, :object_id, :channel, :severity,
               from_json(:recipients, 'array<string>'), :subject, :message, 'LOGGED', current_timestamp()
        """,
        args={
            "notification_id": notification_id, "run_id": ctx.run_id, "execution_id": execution_id,
            "object_id": object_id, "channel": up(channel), "severity": up(severity),
            "recipients": _json_list([up(r) for r in recipients or []]), "subject": up(subject[:500]),
            "message": up(message[:4000]),
        },
    )
    return notification_id


def _json_list(values: list[str]) -> str:
    import json

    return json.dumps(list(values))
