# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""RECONCILIATION rules - do the rows in stage add up to the source files?

Per loaded file (after it is archived; the source side is re-read from archive/<system>/YYYY/MM/DD/<file>):
    source_to_stage  source rows with delta column > watermark (recounted from the file)
                     = stage rows with LH_SOURCE_FILE_PATH = that file = rows loaded,
                     and rows read = rows loaded + rows filtered
    stage_to_source  the archived file exists, still has the rows that were read, and every stage row of the
                     file points to a real file row (max LH_SOURCE_ROW_NUM <= rows in the file)
    sum_match        SUM(column) of the new source rows = SUM(column) of the file's stage rows (within threshold)

Whole table (once per run):
    total_records    stage rows per (LH_BATCH_ID, LH_SOURCE_FILE_PATH) = the source rows recorded for that batch and
                     file by its source_to_stage result in dq_results, and the totals match. Files loaded before the
                     checks existed are reported, not failed.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Callable

from tests.dq import Outcome, Rule, sample_text

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame

    from tests.dq import DQRun, LoadedFile


def _delta_col(df: "DataFrame", delta_column: str) -> str | None:
    lower = {c.lower(): c for c in df.columns}
    for name in (delta_column.lower(), "updated_at"):        # updated_at = older source layout
        if name in lower:
            return lower[name]
    return None


def new_source_rows(df: "DataFrame", delta_column: str, watermark: int) -> "DataFrame":
    """The rows of the source file get_increment_stage should have inserted."""
    from pyspark.sql import functions as F
    from retail_insights.framework.stage_load import epoch_millis
    col = _delta_col(df, delta_column)
    if col is None:
        return df
    epoch = epoch_millis(col)
    return df.where(epoch.isNull() | (epoch > F.lit(watermark)))


def source_to_stage(f: "LoadedFile", source_new: int, stage_rows: int) -> Outcome:
    ok = source_new == stage_rows == f.rows_loaded and f.rows_read >= f.rows_loaded
    return Outcome.check(ok, checked=f.rows_read, failed=abs(source_new - stage_rows),
                         expected=f"source new rows = {source_new}", actual=f"stage rows = {stage_rows}",
                         message=(f"read {f.rows_read}, new (> watermark) {source_new}, loaded {f.rows_loaded}, "
                                  f"in stage {stage_rows}"))


def stage_to_source(f: "LoadedFile", exists: bool, file_rows: int | None, max_row_num: int | None) -> Outcome:
    if not exists:
        return Outcome.check(False, checked=1, failed=1, expected="archived file exists", actual="missing",
                             message=f"{f.archive_rel} is not in the archive")
    ok = file_rows == f.rows_read and (max_row_num or 0) <= (file_rows or 0)
    return Outcome.check(ok, checked=file_rows, failed=0 if ok else abs((file_rows or 0) - f.rows_read),
                         expected=f"archived file rows = {f.rows_read}, max LH_SOURCE_ROW_NUM <= rows",
                         actual=f"{file_rows} rows, max LH_SOURCE_ROW_NUM {max_row_num}",
                         message=f"archived file has {file_rows} rows (read {f.rows_read}); stage rows point to "
                                 f"row numbers up to {max_row_num}")


def sum_match(rule: Rule, source_new: "DataFrame", stage_file: "DataFrame") -> Outcome:
    from pyspark.sql import functions as F
    col = rule.columns[0]
    src_col = {c.lower(): c for c in source_new.columns}.get(col.lower(), col)
    total = lambda df, c: df.agg(F.sum(F.expr(f"try_cast(`{c}` AS DECIMAL(38,4))")).alias("s")).first()["s"]  # noqa: E731
    s, t = total(source_new, src_col), total(stage_file, col)
    s, t = float(s or 0), float(t or 0)
    tol = rule.threshold if rule.threshold is not None else 0.01
    ok = abs(s - t) <= tol
    return Outcome.check(ok, checked=1, failed=0 if ok else 1, expected=f"source SUM({col}) = {s:,.4f}",
                         actual=f"stage SUM({col}) = {t:,.4f}", message=f"difference {s - t:,.4f} (tolerance {tol:g})")


def run_file(dq: "DQRun", f: "LoadedFile", read: Callable[[str], "DataFrame"]) -> None:
    """Reconcile one loaded file. The source side is read again from the ARCHIVED file (the raw file has moved)."""
    from pyspark.sql import functions as F
    rules = dq.rules_of("RECONCILIATION")
    if not rules:
        return
    path = os.path.join(dq.cfg.landing_root.rstrip("/"), f.archive_rel)
    exists = os.path.exists(path)
    source = read(path) if exists else None
    source_new = new_source_rows(source, dq.delta_column, f.watermark_before) if exists else None
    stage_file = dq.read_table(dq.target_table).where(F.col("LH_SOURCE_FILE_PATH") == f.archive_rel)
    where = {"source_file": f.archive_rel, "batch_id": f.batch_id}
    missing = Outcome.check(False, checked=1, failed=1, expected="archived file exists", actual="missing",
                            message=f"{f.archive_rel} is not in the archive")

    def s2s() -> Outcome:
        return source_to_stage(f, source_new.count(), stage_file.count()) if exists else missing

    def back() -> Outcome:
        max_row = stage_file.agg(F.max("LH_SOURCE_ROW_NUM")).first()[0]
        return stage_to_source(f, exists, source.count() if exists else None,
                               int(max_row) if max_row is not None else None)

    for rule in rules:
        if rule.rule_type == "source_to_stage":
            dq._run(rule, s2s, **where)
        elif rule.rule_type == "stage_to_source":
            dq._run(rule, back, **where)
        elif rule.rule_type == "sum_match":
            dq._run(rule, (lambda r=rule: sum_match(r, source_new, stage_file)) if exists else (lambda: missing), **where)


def total_records(dq: "DQRun") -> Outcome:
    """Whole table: stage rows per (LH_BATCH_ID, LH_SOURCE_FILE_PATH) = the source rows that file should have loaded,
    as recorded by its source_to_stage result in dq_results ("source new rows = N", latest result per batch and file).

    Files loaded before the data-quality checks existed have no source_to_stage result: they are counted and named in
    the message but are not failures. A reconciled file whose stage rows are gone fails.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    stage = (dq.read_table(dq.target_table)
             .groupBy(F.col("LH_BATCH_ID").alias("b"), F.col("LH_SOURCE_FILE_PATH").alias("f"))
             .agg(F.count(F.lit(1)).alias("stage_rows")))
    w = Window.partitionBy("b", "f").orderBy(F.desc("checked_at"))
    recon = (dq.read_table(dq.cfg.table("dq_results"))
             .where((F.upper("OBJECT_NAME") == dq.object_name.upper()) & (F.lower("RULE_TYPE") == "source_to_stage")
                    & F.col("batch_id").isNotNull())
             .select(F.col("batch_id").alias("b"), F.lower("SOURCE_FILE").alias("f"), "checked_at",   # stored UPPER
                     F.regexp_extract("expected_value", r"=\s*(\d+)", 1).cast("bigint").alias("source_rows"))
             .withColumn("_n", F.row_number().over(w)).where("_n = 1").drop("_n", "checked_at"))
    # results written by this run are not saved yet: add them from memory
    mine = [(r["batch_id"], r["source_file"], int(r["expected_value"].split("=")[-1].strip()))
            for r in dq.results if r["rule_type"] == "source_to_stage" and r["batch_id"] and r["expected_value"]]
    if mine:
        recon = recon.join(dq.spark.createDataFrame(mine, "b INT, f STRING, source_rows BIGINT")
                           .select("b", "f"), ["b", "f"], "left_anti") \
                     .unionByName(dq.spark.createDataFrame(mine, "b INT, f STRING, source_rows BIGINT"))
    both = stage.join(recon, ["b", "f"], "full_outer")
    checked = both.where(F.col("source_rows").isNotNull())
    diff = checked.where(~F.col("stage_rows").eqNullSafe(F.col("source_rows"))
                         & ~(F.col("stage_rows").isNull() & (F.col("source_rows") == 0)))
    r = both.agg(F.count(F.lit(1)).alias("files"), F.count("source_rows").alias("checked_files"),
                 F.sum(F.when(F.col("source_rows").isNotNull(), F.col("stage_rows"))).alias("s"),
                 F.sum("source_rows").alias("src"),
                 F.sum(F.when(F.col("source_rows").isNull(), F.col("stage_rows"))).alias("older")).first()
    n_bad = diff.count()
    sample = None
    if n_bad:
        sample = sample_text(f"{x['b']} {x['f']}: stage {x['stage_rows']} / source {x['source_rows']}"
                             for x in diff.limit(5).collect())
    s, src, older = int(r["s"] or 0), int(r["src"] or 0), int(r["older"] or 0)
    unchecked = int(r["files"]) - int(r["checked_files"])
    note = f"; {unchecked} older file(s) ({older:,} rows) loaded before the checks existed" if unchecked else ""
    return Outcome.check(n_bad == 0, checked=int(r["checked_files"]), failed=n_bad,
                         expected=f"source rows = {src:,}", actual=f"stage rows = {s:,}", sample=sample,
                         message=f"{r['checked_files']} reconciled file(s), {n_bad} not matching; "
                                 f"stage {s:,} vs source {src:,}{note}")


def run_table(dq: "DQRun") -> None:
    for rule in dq.rules_of("RECONCILIATION"):
        if rule.rule_type == "total_records":
            dq._run(rule, lambda: total_records(dq), batch_id=dq.batch_id)
