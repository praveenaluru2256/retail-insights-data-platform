"""RECONCILIATION rules - do the rows in stage add up to the source files?

Per loaded file (after it is archived; the source side is re-read from archive/<system>/YYYY/MM/DD/<file>):
    source_to_stage  source rows with LASTMODIFIEDDATE > watermark (recounted from the file)
                     = stage rows with LH_SOURCE_FILE_PATH = that file  = rows_loaded in execution_log,
                     and rows read = rows loaded + rows filtered
    stage_to_source  the archived file exists, still has the rows that were read, and every stage row of the
                     file points to a real file row (max LH_SOURCE_ROW_NUM <= rows in the file)
    sum_match        SUM(column) of the new source rows = SUM(column) of the file's stage rows (within threshold)

Whole table (once per run):
    total_records    stage rows per (LH_BATCH_ID, LH_SOURCE_FILE_PATH) = execution_log.rows_inserted for that
                     batch and file, for every file in the table, and the totals match. A file that is in one
                     and not in the other also fails.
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
    from retail_insights.framework.stage_load import epoch_seconds
    col = _delta_col(df, delta_column)
    if col is None:
        return df
    epoch = epoch_seconds(col)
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
    from pyspark.sql import functions as F
    stage = (dq.read_table(dq.target_table)
             .groupBy(F.col("LH_BATCH_ID").alias("b"), F.col("LH_SOURCE_FILE_PATH").alias("f"))
             .agg(F.count(F.lit(1)).alias("stage_rows")))
    batches = [r["b"] for r in stage.select("b").distinct().collect()]
    log = (dq.read_table(dq.cfg.table("execution_log"))
           .where((F.col("object_name") == dq.object_name) & (F.col("status") == "SUCCEEDED")
                  & (F.col("rows_inserted") > 0) & F.col("batch_id").isin(batches))
           .groupBy(F.col("batch_id").alias("b"), F.col("source_file").alias("f"))
           .agg(F.sum("rows_inserted").alias("log_rows")))
    both = stage.join(log, ["b", "f"], "full_outer")
    diff = both.where(~F.col("stage_rows").eqNullSafe(F.col("log_rows")))
    r = both.agg(F.count(F.lit(1)).alias("files"), F.sum("stage_rows").alias("s"), F.sum("log_rows").alias("l")).first()
    n_bad = diff.count()
    sample = None
    if n_bad:
        sample = sample_text(f"{x['b']} {x['f']}: stage {x['stage_rows']} / log {x['log_rows']}"
                             for x in diff.limit(5).collect())
    s, l = int(r["s"] or 0), int(r["l"] or 0)
    return Outcome.check(n_bad == 0, checked=int(r["files"]), failed=n_bad,
                         expected=f"execution_log rows = {l:,}", actual=f"stage rows = {s:,}", sample=sample,
                         message=f"{r['files']} file(s) in the table, {n_bad} not matching execution_log; "
                                 f"total stage {s:,} vs log {l:,}")


def run_table(dq: "DQRun") -> None:
    for rule in dq.rules_of("RECONCILIATION"):
        if rule.rule_type == "total_records":
            dq._run(rule, lambda: total_records(dq), batch_id=dq.batch_id)
