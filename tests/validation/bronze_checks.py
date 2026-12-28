# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Bronze data-quality checks: is bronze exactly the latest stage version of every key?

Run by every bronze notebook after its MERGE (DQRun with layer="BRONZE"); rules come from the MERGE block at the
end of sql/bronze/bronze_<system>/<table>.sql. Every check looks at the whole bronze table against the stage rows
it has merged (stage unix_millis(LH_LOADED_DTS) <= the bronze watermark, epoch ms):

    not_null          the business key column(s) are filled
    unique            one row per business key; one row per LH_ROW_ID
    accepted_values   LH_OPERATION_CHANGE is INSERT, UPDATE or DELETE
    expression        the flags agree (a deleted row is not active and has LH_DELETED_DTS; LH_IS_CURRENT is true)
                      and LH_KEY_HASH = md5 of the business key
    stage_to_bronze   bronze rows = distinct business keys in the merged stage rows
    latest_version    every key holds the newest stage version (same LH_ROW_HASH as the latest stage row)
    soft_deletes      LH_IS_DELETED = the latest stage version's LH_DELETE_FLAG for every key
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from tests.dq import Outcome, Rule, sample_text

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame

    from tests.dq import DQRun


def _latest_stage(dq: "DQRun", stage_table: str, business_key: list[str], watermark: int,
                  delta_column: str) -> "DataFrame":
    """The newest stage version per key among the merged batches, in the order the MERGE applies them:
    delta column (epoch ms) first, then the later stage batch, then the later stage row."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from retail_insights.framework.stage_load import epoch_millis
    from retail_insights.macros import LH_BRONZE_COLUMN_NAMES, stage_load_millis, stage_versions
    stage = dq.read_table(stage_table).where(stage_load_millis() <= F.lit(watermark))
    business = [c for c in dq.read_table(dq.target_table).columns if c not in LH_BRONZE_COLUMN_NAMES]
    w = Window.partitionBy(*[F.col(f"`{k}`") for k in business_key]).orderBy(
        F.coalesce(epoch_millis(delta_column), F.lit(-1)).desc(), F.col("LH_BATCH_ID").desc(),
        F.col("LH_ROW_ID").desc())
    newest = stage.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    return stage_versions(newest, business_key=business_key, business_columns=business, delta_column=delta_column,
                          bronze_batch_id=0)


def run(dq: "DQRun", *, stage_table: str, business_key: list[str], watermark: int, delta_column: str) -> None:
    """Record every BRONZE rule of the table in dq (dq.results).

    watermark = the bronze watermark (epoch ms of the stage LH_LOADED_DTS of the last batch merged); delta_column = the STAGE delta column."""
    from pyspark.sql import functions as F

    bronze = dq.read_table(dq.target_table)
    latest = None

    def latest_stage():
        nonlocal latest
        if latest is None:
            latest = _latest_stage(dq, stage_table, business_key, watermark, delta_column)
        return latest

    def joined():
        b = bronze.select("LH_KEY_HASH", F.col("LH_ROW_HASH").alias("b_hash"),
                          F.col("LH_IS_DELETED").alias("b_deleted"))
        s = latest_stage().select("LH_KEY_HASH", F.col("LH_ROW_HASH").alias("s_hash"),
                                  F.col("LH_IS_DELETED").alias("s_deleted"))
        return s.join(b, "LH_KEY_HASH", "full_outer")

    for rule in dq.rules:
        dq._run(rule, lambda rule=rule: _check(rule, dq, bronze, latest_stage, joined, business_key, watermark),
                batch_id=dq.batch_id)


def _check(rule: Rule, dq: "DQRun", bronze, latest_stage, joined, business_key: list[str], watermark: int) -> Outcome:
    from pyspark.sql import functions as F

    t = rule.rule_type
    total = bronze.count()
    if t == "not_null":
        cols = rule.columns or business_key
        bad = bronze.where(" OR ".join(f"`{c}` IS NULL OR trim(`{c}`) = ''" for c in cols))
        n = bad.count()
        return Outcome.check(n == 0, checked=total, failed=n, expected="0 empty keys", actual=f"{n} empty",
                             message=f"{n} of {total} rows have an empty {', '.join(cols)}")
    if t == "unique":
        cols = rule.columns or business_key
        dups = bronze.groupBy(*[f"`{c}`" for c in cols]).count().where("count > 1")
        n = dups.count()
        sample = sample_text("|".join(str(r[c]) for c in cols) for r in dups.limit(5).collect())
        return Outcome.check(n == 0, checked=total, failed=n, expected="1 row per key", actual=f"{n} duplicated",
                             sample=sample, message=f"{n} key(s) with more than one row" if n else
                             f"{total} rows, one per {' + '.join(cols)}")
    if t == "accepted_values":
        col, allowed = rule.column_name, list(rule.accepted_values or ())
        bad = bronze.where(F.col(col).isNull() | ~F.col(col).isin(*allowed))
        n = bad.count()
        sample = sample_text(r[0] for r in bad.select(col).distinct().limit(5).collect())
        return Outcome.check(n == 0, checked=total, failed=n, expected=",".join(allowed), actual=f"{n} other",
                             sample=sample, message=f"{n} row(s) with {col} not in {allowed}" if n else
                             f"{col} in {allowed}")
    if t == "expression":
        bad = bronze.where(f"NOT ({rule.expression})")
        n = bad.count()
        keys = [k for k in (business_key or []) if k in bronze.columns]
        sample = sample_text("|".join(str(v) for v in r) for r in bad.select(*keys).limit(5).collect()) \
            if n and keys else None                             # up to 5 business keys that break the rule
        return Outcome.check(n == 0, checked=total, failed=n, expected=rule.expression, actual=f"{n} rows break it",
                             sample=sample,
                             message=f"{n} of {total} rows break: {rule.expression}" if n else rule.description)
    if t == "stage_to_bronze":
        keys = latest_stage().count()
        return Outcome.check(keys == total, checked=keys, failed=abs(keys - total),
                             expected=f"stage keys = {keys}", actual=f"bronze rows = {total}",
                             message=f"{keys} distinct keys in stage rows loaded up to {watermark} (epoch ms), {total} rows in bronze")
    if t == "latest_version":
        j = joined()
        bad = j.where(F.col("b_hash").isNull() | F.col("s_hash").isNull() | (F.col("b_hash") != F.col("s_hash")))
        n = bad.count()
        sample = sample_text(r[0] for r in bad.select("LH_KEY_HASH").limit(5).collect())
        return Outcome.check(n == 0, checked=total, failed=n, expected="bronze = latest stage version",
                             actual=f"{n} key(s) differ", sample=sample,
                             message=f"{n} key(s) do not hold the latest stage version" if n else
                             f"all {total} keys hold the latest stage version")
    if t == "soft_deletes":
        j = joined()
        deleted = j.where(F.col("s_deleted")).count()
        bad = j.where(F.coalesce(F.col("b_deleted"), F.lit(False)) != F.coalesce(F.col("s_deleted"), F.lit(False)))
        n = bad.count()
        sample = sample_text(r[0] for r in bad.select("LH_KEY_HASH").limit(5).collect())
        return Outcome.check(n == 0, checked=total, failed=n, expected=f"{deleted} deleted key(s)",
                             actual=f"{n} mismatch(es)", sample=sample,
                             message=f"{n} key(s) with LH_IS_DELETED different from the latest stage version" if n
                             else f"{deleted} key(s) soft-deleted, as in stage")
    return Outcome.skipped(f"rule type {t} is not a bronze check")
