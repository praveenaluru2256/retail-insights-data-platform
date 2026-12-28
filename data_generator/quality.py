# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Deliberate data-quality problems, so later phases have something real to catch.

Two kinds:
  * Row-level issues inside otherwise valid files -> handled by Silver data-quality rules.
  * File-level problems (bad name / format / empty) -> routed to error/ by the file checks.

Every injected issue is recorded so tests and validation queries know what to expect.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from .settings import ENTITY_SYSTEMS


@dataclass
class Issue:
    entity: str
    load_type: str
    load_date: str
    issue: str
    rows: int
    expected_handling: str

    def as_dict(self) -> dict:
        return self.__dict__.copy()


def _pick(rng: np.random.Generator, df: pd.DataFrame, n: int, exclude: set[int] | None = None) -> list[int]:
    pool = [i for i in range(len(df)) if not exclude or i not in exclude]
    return [int(i) for i in rng.choice(pool, size=min(n, len(pool)), replace=False)]


def inject_row_issues(entity: str, df: pd.DataFrame, rng: np.random.Generator,
                      load_type: str, load_date: str, baseline: bool = False) -> tuple[pd.DataFrame, list[Issue]]:
    """Return a copy of df with a small, known set of dirty rows (more of them in the baseline delivery)."""
    if df.empty:
        return df, []
    df = df.copy()
    issues: list[Issue] = []
    full = baseline

    def log(issue: str, rows: int, handling: str) -> None:
        issues.append(Issue(entity, load_type, load_date, issue, rows, handling))

    if entity == "customers":
        n = 8 if full else 1
        idx = _pick(rng, df, n)
        df.loc[df.index[idx], "email"] = df.loc[df.index[idx], "email"].map(lambda e: f"  {e.upper()} ")
        log("email upper-case with leading/trailing spaces", len(idx), "standardize: trim + lower-case")
        if full:
            idx = _pick(rng, df, 4)
            df.loc[df.index[idx], "email"] = None
            log("null email", len(idx), "keep row, flag email_missing")
            idx = _pick(rng, df, 6)
            df["signup_date"] = df["signup_date"].astype(object)
            df.loc[df.index[idx], "signup_date"] = df.loc[df.index[idx], "signup_date"].map(lambda d: d.strftime("%m/%d/%Y"))
            log("signup_date in MM/DD/YYYY instead of YYYY-MM-DD", len(idx), "parse multiple date formats")
            dups = df.iloc[_pick(rng, df, 5)]
            df = pd.concat([df, dups], ignore_index=True)
            log("exact duplicate rows", len(dups), "deduplicate on customer_id")

    elif entity == "products" and full:
        idx = _pick(rng, df, 2)
        df.loc[df.index[idx], "category"] = None
        log("null category", len(idx), "default to 'Unknown'")
        idx = _pick(rng, df, 1)
        df.loc[df.index[idx], "list_price"] = -abs(df.loc[df.index[idx], "list_price"])
        log("negative list_price", len(idx), "reject row (price must be > 0)")

    elif entity == "suppliers" and full:
        idx = _pick(rng, df, 1)
        df.loc[df.index[idx], "contact_email"] = None
        log("null contact_email", len(idx), "keep row, flag")

    elif entity == "promotions" and full:
        idx = _pick(rng, df, 1)
        df["end_date"] = df["end_date"].astype(object)
        df.loc[df.index[idx], "end_date"] = df.loc[df.index[idx], "start_date"].map(lambda d: d - pd.Timedelta(days=2))
        log("end_date before start_date", len(idx), "reject row")

    elif entity == "orders" and full:
        idx = _pick(rng, df, 3)
        df.loc[df.index[idx], "customer_id"] = None
        log("null customer_id", len(idx), "reject row (required FK)")
        dups = df.iloc[_pick(rng, df, 10, set(idx))]
        df = pd.concat([df, dups], ignore_index=True)
        log("exact duplicate rows", len(dups), "deduplicate on order_id")

    elif entity == "order_items":
        n_zero, n_neg = (5, 3) if full else (1, 0)
        idx = _pick(rng, df, n_zero + n_neg)
        df.loc[df.index[idx[:n_zero]], "quantity"] = 0
        if n_neg:
            df.loc[df.index[idx[n_zero:]], "quantity"] = -df.loc[df.index[idx[n_zero:]], "quantity"]
        log("quantity <= 0", len(idx), "reject row (quantity must be > 0)")

    elif entity == "payments" and full:
        idx = _pick(rng, df, 6)
        df.loc[df.index[idx], "payment_method"] = df.loc[df.index[idx], "payment_method"].str.lower()
        log("payment_method lower-case", len(idx), "standardize: upper-case")
        idx = _pick(rng, df, 3, set(idx))
        df.loc[df.index[idx], "amount"] = -df.loc[df.index[idx], "amount"]
        log("negative payment amount", len(idx), "reject row")

    elif entity == "returns" and full:
        idx = _pick(rng, df, 2)
        df.loc[df.index[idx], "refund_amount"] = df.loc[df.index[idx], "refund_amount"] * 10 + 1
        log("refund_amount greater than line total", len(idx), "flag for review")

    elif entity == "inventory" and full:
        idx = _pick(rng, df, 4)
        df.loc[df.index[idx], "quantity_on_hand"] = -df.loc[df.index[idx], "quantity_on_hand"].abs() - 1
        log("negative quantity_on_hand", len(idx), "reject row")

    return df, issues


def write_bad_files(root: Path, written: dict[tuple[str, str], Path]) -> list[dict]:
    """Create file-level failures next to real files in the delivery folders. Returns a description of each.

    `written` maps (entity, load_date) -> path of a real incremental file.
    """
    def system_dir(entity: str, load_date: str) -> Path:
        d = root / "deliveries" / load_date / "raw" / ENTITY_SYSTEMS[entity]
        d.mkdir(parents=True, exist_ok=True)
        return d

    bad: list[dict] = []

    def add(path: Path, check: int, reason: str) -> None:
        bad.append({"path": str(path.relative_to(root)).replace("\\", "/"), "failed_check": check, "reason": reason})

    # 1: name is not <object>.<ext> - singular entity name
    src = written.get(("payments", "2026-01-03"))
    if src:
        p = system_dir("payments", "2026-01-03") / "payment.csv"
        p.write_bytes(src.read_bytes())
        add(p, 1, "'payment.csv' is not a configured object (expected payments.csv)")

    # 1: name is not <object>.<ext> - a date in the name
    src = written.get(("returns", "2026-01-04"))
    if src:
        p = system_dir("returns", "2026-01-04") / "returns_20260105.json"
        p.write_bytes(src.read_bytes())
        add(p, 1, "'returns_20260105.json' is not <object>.<ext> (expected returns.json)")

    # 2: extension does not match configured format (orders are parquet)
    src = written.get(("orders", "2026-01-02"))
    if src:
        p = system_dir("orders", "2026-01-02") / "orders.csv"
        pd.read_parquet(src).head(25).to_csv(p, index=False)
        add(p, 2, "orders expected as .parquet, received orders.csv")

    # 3: empty file
    p = system_dir("stores", "2026-01-06") / "stores.csv"
    p.write_bytes(b"")
    add(p, 3, "file is empty (0 bytes)")

    # 1: name is not <object>.<ext> - impossible date in the name
    src = written.get(("customers", "2026-01-02"))
    if src:
        p = system_dir("customers", "2026-01-02") / "customers_20260231.csv"
        p.write_bytes(src.read_bytes())
        add(p, 1, "'customers_20260231.csv' is not <object>.<ext> (expected customers.csv)")

    return bad
