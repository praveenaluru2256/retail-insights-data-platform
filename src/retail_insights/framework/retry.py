# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Retry a write to a shared metadata table when Delta reports a concurrent-write conflict.

Parallel job tasks (e.g. stage_suppliers, stage_stores, stage_promotions, stage_customers) update their own rows of
metadata.object_config / object_state at the same moment. object_config and object_state have deletion vectors and
liquid clustering (row-level concurrency), so updates of different rows do not conflict; this retry covers what is
left (e.g. a concurrent OPTIMIZE or a protocol change) instead of failing the task or losing the status:

    with_conflict_retry(lambda: spark.sql(...), what="object_config status of suppliers")

Only Delta concurrency conflicts are retried (ConcurrentAppend / ConcurrentUpdate / ConcurrentDelete* /
ConcurrentTransaction / MetadataChanged, error class DELTA_CONCURRENT_*); any other error is raised at once.
"""

from __future__ import annotations

import random
import time
from typing import Callable, TypeVar

T = TypeVar("T")

CONFLICT_MARKERS = ("CONCURRENTAPPEND", "CONCURRENTUPDATE", "CONCURRENTDELETE", "CONCURRENTTRANSACTION",
                    "METADATACHANGED", "DELTA_CONCURRENT", "CONCURRENT_WRITE", "PROTOCOLCHANGED")
MAX_ATTEMPTS = 5
BASE_DELAY_SECONDS = 1.0


def is_conflict(error: BaseException) -> bool:
    """True when the error is a Delta concurrent-write conflict (safe to retry the same statement)."""
    text = f"{type(error).__name__} {error}".upper().replace(" ", "")
    return any(m in text for m in CONFLICT_MARKERS)


def with_conflict_retry(action: Callable[[], T], *, what: str, attempts: int = MAX_ATTEMPTS,
                        base_delay: float = BASE_DELAY_SECONDS) -> T:
    """Run action(); on a concurrent-write conflict wait (1 s, 2 s, 4 s ... + jitter) and run it again.

    Raises the last conflict after `attempts` tries, and any other error immediately.
    """
    for attempt in range(1, attempts + 1):
        try:
            return action()
        except Exception as e:  # noqa: BLE001 - only conflicts are retried, everything else is re-raised
            if not is_conflict(e) or attempt == attempts:
                raise
            delay = base_delay * 2 ** (attempt - 1) + random.uniform(0, base_delay)
            print(f"{what}: concurrent write conflict ({type(e).__name__}), retry {attempt}/{attempts - 1} "
                  f"in {delay:.1f}s")
            time.sleep(delay)
    raise RuntimeError("unreachable")  # pragma: no cover
