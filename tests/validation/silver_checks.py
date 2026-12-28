# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Silver data-quality checks: is silver a correct, typed copy of bronze (with history), apart from the quarantine?

Run by every silver notebook after its load (DQRun with layer="SILVER"); rules come from the MERGE block at the end
of sql/silver/silver_<system>/<table>.sql:

    not_null          the business key column(s) are filled
    unique_current    one current row per business key (SCD2 keeps history rows with LH_IS_CURRENT = false)
    unique            one row per LH_SK
    accepted_values   LH_OPERATION_CHANGE is INSERT, UPDATE or DELETE
    expression        SCD columns agree (current = open-ended, history = closed) and the table's reject rules hold
                      for every row that is not deleted; some business flags as WARN (e.g. refund > line total)
    bronze_to_silver  every bronze key of the bronze version at the watermark (Delta time travel) is in silver or
                      waits in the quarantine
    latest_version    every current silver row holds the latest bronze version of its key (keys that wait in the
                      quarantine with a newer version are left out)
    quarantine        rows still in metadata.silver_quarantine (OPEN / EXHAUSTED) - WARN: they heal by themselves
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from tests.dq import Outcome, Rule, sample_text
from tests.validation import bronze_checks

if TYPE_CHECKING:  # pragma: no cover
    from tests.dq import DQRun

GENERIC = ("not_null", "unique", "accepted_values", "expression")


def run(dq: "DQRun", *, bronze_table: str, business_key: list[str], watermark: int, quarantine_table: str) -> None:
    """Record every SILVER rule of the table in dq (dq.results). watermark = the last bronze commit version loaded."""
    silver = dq.read_table(dq.target_table)
    for rule in dq.rules:
        dq._run(rule, lambda rule=rule: _check(rule, dq, silver, bronze_table, business_key, watermark,
                                                quarantine_table), batch_id=dq.batch_id)


def bronze_as_of(dq: "DQRun", bronze_table: str, version: int):
    """Bronze as silver last read it: the table at the watermark version (time travel). When that version can no
    longer be read (VACUUM), the current table is used - a key changed since then shows up as behind."""
    try:
        snap = dq.spark.read.option("versionAsOf", int(version)).table(bronze_table)
        snap.limit(1).collect()
        return snap
    except Exception:  # noqa: BLE001 - old version gone (or a test view): fall back to the current table
        return dq.read_table(bronze_table)


def _waiting(dq: "DQRun", quarantine_table: str):
    from pyspark.sql import functions as F

    return (dq.read_table(quarantine_table)
            .where((F.upper("OBJECT_NAME") == dq.object_name.upper()) & (F.col("STATUS") != "RESOLVED")))


def _check(rule: Rule, dq: "DQRun", silver, bronze_table: str, business_key: list[str], watermark: int,
           quarantine_table: str) -> Outcome:
    from pyspark.sql import functions as F

    t = rule.rule_type
    if t in GENERIC:
        return bronze_checks._check(rule, dq, silver, None, None, business_key, watermark)
    current = silver.where("LH_IS_CURRENT")
    if t == "unique_current":
        cols = rule.columns or business_key
        dups = current.groupBy(*[f"`{c}`" for c in cols]).count().where("count > 1")
        n, total = dups.count(), current.count()
        sample = sample_text("|".join(str(r[c]) for c in cols) for r in dups.limit(5).collect())
        return Outcome.check(n == 0, checked=total, failed=n, expected="1 current row per key",
                             actual=f"{n} duplicated", sample=sample,
                             message=f"{n} key(s) with more than one current row" if n else
                             f"{total} current rows, one per {' + '.join(cols)} ({silver.count()} rows with history)")
    bronze = bronze_as_of(dq, bronze_table, watermark)
    waiting = _waiting(dq, quarantine_table)
    if t == "bronze_to_silver":
        keys = bronze.select("LH_KEY_HASH").distinct()
        missing = (keys.join(current.select("LH_KEY_HASH"), "LH_KEY_HASH", "left_anti")
                   .join(waiting.select("LH_KEY_HASH"), "LH_KEY_HASH", "left_anti"))
        n, total = missing.count(), keys.count()
        n_wait = waiting.select("LH_KEY_HASH").distinct().count()
        return Outcome.check(n == 0, checked=total, failed=n, expected="0 lost keys", actual=f"{n} lost",
                             message=f"{n} bronze key(s) neither in silver nor in the quarantine" if n else
                             f"{total} bronze keys at version {watermark}: {current.count()} current in silver, "
                             f"{n_wait} waiting in the quarantine")
    if t == "latest_version":
        newer_waiting = waiting.select("LH_KEY_HASH")
        bad = (current.select("LH_KEY_HASH", F.col("LH_BRONZE_BATCH_ID").alias("s_batch"))
               .join(bronze.select("LH_KEY_HASH", F.col("LH_BATCH_ID").alias("b_batch")), "LH_KEY_HASH")
               .where("s_batch <> b_batch")
               .join(newer_waiting, "LH_KEY_HASH", "left_anti"))
        n, total = bad.count(), current.count()
        return Outcome.check(n == 0, checked=total, failed=n, expected="silver = latest bronze version",
                             actual=f"{n} key(s) behind",
                             message=f"{n} current row(s) do not hold the latest bronze version" if n else
                             f"all {total} current rows hold the latest bronze version")
    if t == "quarantine":
        counts = {r["status"]: int(r["n"]) for r in waiting.groupBy("status").count()
                  .withColumnRenamed("count", "n").collect()}
        n = sum(counts.values())
        reasons = sample_text(r["reasons"] for r in waiting.select("reasons").distinct().limit(5).collect())
        return Outcome.check(n == 0, checked=n, failed=n, expected="0 rows waiting",
                             actual=f"{counts.get('OPEN', 0)} open, {counts.get('EXHAUSTED', 0)} exhausted",
                             sample=reasons,
                             message=(f"{n} row(s) wait in the quarantine ({counts.get('OPEN', 0)} open, "
                                      f"{counts.get('EXHAUSTED', 0)} exhausted after 3 tries); retried every run")
                             if n else "nothing in the quarantine")
    return Outcome.skipped(f"rule type {t} is not a silver check")
