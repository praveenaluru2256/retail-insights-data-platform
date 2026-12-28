# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Landing paths (identical in the S3 bucket and the Unity Catalog volume, FrameworkConfig.landing_root):

    raw/<system>/<object>_<YYYYMMDD>.<ext>                 incoming files, e.g. raw/salesforce/customers_20260101.csv
    archive/<system>/<YYYY>/<MM>/<DD>/<file>               loaded files, dated by processing date
    error/<system>/<YYYY>/<MM>/<DD>/<file>                 rejected files, dated by processing date

A second file with the same name on the same processing date gets a time suffix in archive/ or error/
(customers_20260101_143005.csv) - nothing is ever overwritten. File checks are the HEADER data-quality rules
(tests/schema/header_checks.py).
"""

from __future__ import annotations

import os
from datetime import date, datetime
from typing import Iterable

from .config import FrameworkConfig


def dated_rel_path(cfg: FrameworkConfig, prefix: str, system: str, file_name: str, run_date: date,
                   taken: Iterable[str] = (), now: datetime | None = None) -> str:
    """<prefix>/<system>/YYYY/MM/DD/<file_name>; a time suffix is added if that path is already used."""
    taken = set(taken)
    root = cfg.landing_root.rstrip("/")
    folder = f"{prefix}/{system}/{run_date:%Y/%m/%d}"
    candidate = f"{folder}/{file_name}"
    stem, dot, ext = file_name.partition(".")
    stamp = (now or datetime.now()).strftime("%H%M%S")
    n = 0
    while candidate in taken or os.path.exists(f"{root}/{candidate}"):
        n += 1
        suffix = stamp if n == 1 else f"{stamp}_{n}"
        candidate = f"{folder}/{stem}_{suffix}{dot}{ext}"
    return candidate
