# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""COLUMN rules - dbt-style column tests on the rows this run loaded into the stage table.

    not_null         column is not NULL or blank
    unique           column(s) unique. Stage is append-only (a changed record arrives again), so the stage rule is
                     on <key> + LASTMODIFIEDDATE: the same version of a record must not be loaded twice.
                     Checked against the whole table for the keys this run loaded.
    accepted_values  column is one of dq_rules.accepted_values (NULL is allowed; not_null covers it)
    relationships    column (when not NULL) exists in ref_table.ref_column (any version of the parent)
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from tests.dq import Outcome, Rule, sample_text

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame

    from tests.dq import DQRun


def _blank(col: str):
    from pyspark.sql import functions as F
    return F.col(f"`{col}`").isNull() | (F.trim(F.col(f"`{col}`")) == "")


def not_null(rule: Rule, rows: "DataFrame") -> Outcome:
    from pyspark.sql import functions as F
    col = rule.columns[0]
    r = rows.agg(F.count(F.lit(1)).alias("n"), F.count_if(_blank(col)).alias("bad")).first()
    bad = int(r["bad"])
    sample = None
    if bad:
        sample = sample_text(x["LH_ROW_ID"] for x in rows.where(_blank(col)).select("LH_ROW_ID").limit(5).collect())
    return Outcome.check(bad == 0, checked=int(r["n"]), failed=bad, expected=f"{col} not null", actual=f"{bad} null",
                         sample=sample and f"LH_ROW_ID {sample}",
                         message=f"{bad} of {r['n']} rows have {col} null or blank")


def unique(rule: Rule, rows: "DataFrame", table: "DataFrame") -> Outcome:
    from pyspark.sql import functions as F
    cols = rule.columns
    keys = rows.select(*cols).distinct()
    dups = (table.join(keys, cols, "inner").groupBy(*cols).count().where("count > 1"))
    n_keys, n_dup = keys.count(), dups.count()
    sample = None
    if n_dup:
        sample = sample_text("|".join(str(x[c]) for c in cols)
                             for x in dups.orderBy(F.desc("count")).limit(5).collect())
    return Outcome.check(n_dup == 0, checked=n_keys, failed=n_dup, expected=f"({', '.join(cols)}) unique",
                         actual=f"{n_dup} duplicated", sample=sample,
                         message=f"{n_dup} of {n_keys} loaded key(s) appear more than once in the table")


def accepted_values(rule: Rule, rows: "DataFrame") -> Outcome:
    from pyspark.sql import functions as F
    col, allowed = rule.columns[0], list(rule.accepted_values or ())
    bad_rows = rows.where(F.col(f"`{col}`").isNotNull() & ~F.col(f"`{col}`").isin(allowed))
    n, bad = rows.count(), bad_rows.count()
    sample = None
    if bad:
        sample = sample_text(f"{x[col]} ({x['n']})" for x in
                             bad_rows.groupBy(col).agg(F.count(F.lit(1)).alias("n")).orderBy(F.desc("n")).limit(5).collect())
    return Outcome.check(bad == 0, checked=n, failed=bad, expected=", ".join(allowed)[:500],
                         actual=f"{bad} other value(s)", sample=sample,
                         message=f"{bad} of {n} rows have {col} outside the accepted values")


def relationships(rule: Rule, rows: "DataFrame", parent: "DataFrame") -> Outcome:
    from pyspark.sql import functions as F
    col, ref = rule.columns[0], rule.ref_column or rule.columns[0]
    children = rows.where(F.col(f"`{col}`").isNotNull()).select(F.col(f"`{col}`").alias("_k"))
    parents = parent.select(F.col(f"`{ref}`").alias("_k")).distinct()
    orphans = children.join(parents, "_k", "left_anti")
    n, bad = children.count(), orphans.count()
    sample = sample_text(x["_k"] for x in orphans.distinct().limit(5).collect()) if bad else None
    return Outcome.check(bad == 0, checked=n, failed=bad, expected=f"{col} in {rule.ref_table}.{ref}",
                         actual=f"{bad} orphan row(s)", sample=sample,
                         message=f"{bad} of {n} rows have a {col} that is not in {rule.ref_table}")


def run(dq: "DQRun", rows: "DataFrame | None") -> None:
    for rule in dq.rules_of("COLUMN"):
        if rows is None:
            dq.record(rule, Outcome.skipped("no rows loaded in this run"))
            continue
        checks = {
            "not_null": lambda r=rule: not_null(r, rows),
            "unique": lambda r=rule: unique(r, rows, dq.read_table(dq.target_table)),
            "accepted_values": lambda r=rule: accepted_values(r, rows),
            "relationships": lambda r=rule: relationships(r, rows, dq.read_table(r.ref_table)),
        }
        fn = checks.get(rule.rule_type, lambda r=rule: Outcome.skipped(f"unknown COLUMN rule_type {r.rule_type}"))
        dq._run(rule, fn, batch_id=dq.batch_id)
