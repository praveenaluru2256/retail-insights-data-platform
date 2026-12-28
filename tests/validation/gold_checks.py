# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Gold data-quality checks: is every dimension and fact complete, unique and linked?

Run by every gold notebook after its load (DQRun with layer="GOLD"); rules come from the MERGE block at the end of
sql/gold/<table>.sql:

    not_null          the key column(s) are filled
    unique            one row per key
    expression        SCD columns agree (dimensions), keys are never NULL and amounts make sense (facts);
                      as WARN: no fact points to an unknown dimension member (-1) - these heal on the next runs
    row_count_match   the table has exactly as many rows as its silver source; expression = the SQL that counts
                      the expected rows (e.g. silver order lines that have an order)
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from tests.dq import Outcome, Rule
from tests.validation import bronze_checks

if TYPE_CHECKING:  # pragma: no cover
    from tests.dq import DQRun

GENERIC = ("not_null", "unique", "accepted_values", "expression")


def run(dq: "DQRun", *, key: list[str]) -> None:
    """Record every GOLD rule of the table in dq (dq.results)."""
    gold = dq.read_table(dq.target_table)
    for rule in dq.rules:
        dq._run(rule, lambda rule=rule: _check(rule, dq, gold, key), batch_id=dq.batch_id)


def _check(rule: Rule, dq: "DQRun", gold, key: list[str]) -> Outcome:
    t = rule.rule_type
    if t in GENERIC:
        return bronze_checks._check(rule, dq, gold, None, None, key, 0)
    if t == "row_count_match":
        expected = int(dq.spark.sql(rule.expression).first()[0])
        actual = gold.count()
        return Outcome.check(expected == actual, checked=expected, failed=abs(expected - actual),
                             expected=f"{expected} rows", actual=f"{actual} rows",
                             message=f"{actual} rows in gold, {expected} expected from silver" if expected != actual
                             else f"{actual} rows, as expected from silver")
    return Outcome.skipped(f"rule type {t} is not a gold check")
