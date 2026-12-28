# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Write entity frames to the landing layout in CSV, JSON Lines or Parquet."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pandas as pd

from .settings import ENTITY_SYSTEMS


def delivery_root(root: Path, load_date: date) -> Path:
    """deliveries/YYYY-MM-DD/ - one folder per delivery day; its raw/ sub-folder mirrors the bucket's raw/."""
    return root / "deliveries" / f"{load_date:%Y-%m-%d}"


def landing_path(root: Path, entity: str, load_type: str, load_date: date, fmt: str) -> Path:
    """deliveries/YYYY-MM-DD/raw/<system>/<entity>.<ext>  (load_type is always incremental)"""
    return delivery_root(root, load_date) / "raw" / ENTITY_SYSTEMS[entity] / f"{entity}.{fmt}"


def _is_ts(col: str) -> bool:
    return col.endswith("_ts") or col.endswith("_at")


def _is_date(col: str) -> bool:
    return col.endswith("_date") or col == "date_of_birth"


def _fmt_value(v, ts: bool):
    """ISO text for dates/timestamps; leaves already-text values (dirty data) untouched."""
    if v is None or (isinstance(v, float) and pd.isna(v)) or v is pd.NaT:
        return None
    if isinstance(v, str):
        return v
    if ts and isinstance(v, (datetime, pd.Timestamp)):
        return pd.Timestamp(v).strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, (date, pd.Timestamp)):
        return pd.Timestamp(v).strftime("%Y-%m-%d")
    return v


def to_text_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in out.columns:
        if _is_ts(col) or _is_date(col):
            out[col] = out[col].astype(object).map(lambda v, t=_is_ts(col): _fmt_value(v, t))
    return out


def to_typed_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in out.columns:
        if _is_ts(col):
            out[col] = pd.to_datetime(out[col]).astype("datetime64[us]")
        elif _is_date(col):
            out[col] = pd.to_datetime(out[col]).dt.date
    return out


def write_frame(df: pd.DataFrame, path: Path, fmt: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "csv":
        to_text_frame(df).to_csv(path, index=False)
    elif fmt == "json":
        to_text_frame(df).to_json(path, orient="records", lines=True, force_ascii=False)
    elif fmt == "parquet":
        to_typed_frame(df).to_parquet(path, index=False, engine="pyarrow")
    else:
        raise ValueError(f"Unsupported format: {fmt}")
    return path
