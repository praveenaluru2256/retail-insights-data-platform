# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""ROW and TABLE rules on the rows this run loaded into the stage table.

ROW
    expression        a SQL condition every row must meet, e.g.
                      try_cast(QUANTITY AS INT) > 0
                      try_to_timestamp(SYSTEMMODIFIEDDATE) <= try_to_timestamp(LASTMODIFIEDDATE)
                      A row fails when the condition is false; NULL (a value missing) is left to not_null.
TABLE
    row_count         rows loaded by this run >= threshold
    row_count_change  rows loaded vs the average of the table's last 7 batches (from the stage table, baseline
                      batch left out); fails when the change is larger than threshold (0.8 = 80%).
                      Skipped until 3 earlier batches exist.
    freshness         newest LASTMODIFIEDDATE loaded is at most `threshold` hours older than the end of the
                      delivery date in the file name (<object>_<YYYYMMDD>.<ext>)
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from tests.dq import Outcome, Rule, sample_text

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame

    from tests.dq import DQRun


def expression(rule: Rule, rows: "DataFrame") -> Outcome:
    from pyspark.sql import functions as F
    cond = F.expr(rule.expression)
    r = rows.agg(F.count(F.lit(1)).alias("n"), F.count_if(~cond).alias("bad")).first()
    bad = int(r["bad"])
    sample = None
    if bad:
        sample = "LH_ROW_ID " + sample_text(x["LH_ROW_ID"] for x in rows.where(~cond).select("LH_ROW_ID").limit(5).collect())
    return Outcome.check(bad == 0, checked=int(r["n"]), failed=bad, expected=rule.expression[:500],
                         actual=f"{bad} row(s) false", sample=sample,
                         message=f"{bad} of {r['n']} rows break: {rule.expression}")


def row_count(rule: Rule, n: int) -> Outcome:
    need = int(rule.threshold if rule.threshold is not None else 1)
    return Outcome.check(n >= need, checked=n, failed=0 if n >= need else 1, expected=f">= {need}",
                         actual=str(n), message=f"{n} rows loaded (minimum {need})")


def row_count_change(rule: Rule, n: int, history: list[int]) -> Outcome:
    if len(history) < 3:
        return Outcome.skipped(f"only {len(history)} earlier batch(es) after the baseline; needs 3")
    avg = sum(history) / len(history)
    change = abs(n - avg) / avg if avg else 0.0
    limit = rule.threshold if rule.threshold is not None else 0.8
    return Outcome.check(change <= limit, checked=n, failed=0 if change <= limit else 1,
                         expected=f"within {limit:.0%} of {avg:.0f}", actual=f"{n} ({change:.0%})",
                         message=f"{n} rows vs average {avg:.0f} of the last {len(history)} batches ({change:.0%} change)")


def history_counts(dq: "DQRun") -> list[int]:
    """Rows per earlier batch of this stage table (last 7), leaving out the table's first batch (the baseline).

    Taken from the stage table itself, so only loads that are still in the table count (execution_log also keeps
    the history of tables that were rebuilt).
    """
    from pyspark.sql import functions as F
    per_batch = (dq.read_table(dq.target_table).where(F.col("LH_BATCH_ID").isNotNull())
                 .groupBy("LH_BATCH_ID").agg(F.count(F.lit(1)).alias("n")).orderBy("LH_BATCH_ID").collect())
    earlier = [r for r in per_batch[1:] if r["LH_BATCH_ID"] != dq.batch_id]
    return [int(r["n"]) for r in earlier[-7:]]


def freshness(rule: Rule, rows: "DataFrame", file_names: list[str], delta_column: str) -> Outcome:
    from pyspark.sql import functions as F
    stamps = [m[1] for m in (re.search(r"_(\d{8})\.", f) for f in file_names) if m]
    if not stamps:
        return Outcome.skipped("no dated file name (<object>_<YYYYMMDD>.<ext>) in this run")
    day_end = datetime.strptime(max(stamps), "%Y%m%d") + timedelta(days=1)
    newest = rows.agg(F.max(F.expr(f"try_to_timestamp(`{delta_column}`)")).alias("m")).first()["m"]
    if newest is None:
        return Outcome(status="FAILED", checked=0, failed=1, message=f"no valid {delta_column} in the loaded rows")
    lag = (day_end - newest).total_seconds() / 3600
    limit = rule.threshold if rule.threshold is not None else 48
    return Outcome.check(lag <= limit, checked=1, failed=0 if lag <= limit else 1,
                         expected=f"<= {limit:g} h before {day_end:%Y-%m-%d %H:%M}", actual=f"{lag:.1f} h",
                         message=f"newest {delta_column} {newest} is {lag:.1f} h before the end of delivery date {max(stamps)}")


def run(dq: "DQRun", rows: "DataFrame | None") -> None:
    n = rows.count() if rows is not None else 0
    for rule in dq.rules_of("ROW") + dq.rules_of("TABLE"):
        if rows is None:
            dq.record(rule, Outcome.skipped("no rows loaded in this run"))
            continue
        checks = {
            "expression": lambda r=rule: expression(r, rows),
            "row_count": lambda r=rule: row_count(r, n),
            "row_count_change": lambda r=rule: row_count_change(r, n, history_counts(dq)),
            "freshness": lambda r=rule: freshness(r, rows, [f.source_name for f in dq.loaded if f.rows_loaded],
                                                  dq.delta_column),
        }
        fn = checks.get(rule.rule_type, lambda r=rule: Outcome.skipped(f"unknown rule_type {r.rule_type}"))
        dq._run(rule, fn, batch_id=dq.batch_id)
