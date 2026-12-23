"""Data-quality runner used by every stage notebook.

Rules live in metadata.dq_rules (written by the MERGE block of each stage DDL script, sql/stage/<schema>/<table>.sql).
Every check writes one row to metadata.dq_results.

    dq = DQRun(spark, cfg, ctx, object_name="stores", target_table="retail_insights.stage_workday.stores",
               run_date=RUN_DATE)
    for source_path in waiting:
        df = dq.check_file(source_path, "csv", read)          # HEADER rules, before the load
        if df is None:                                          # bad file: moved to error/ (or kept in raw/)
            break
        result = get_increment_stage(...)                       # load
        archive_file(...)
        dq.reconcile_file(result, archive_rel, read)            # RECONCILIATION rules (re-reads archive/)
    dq.check_loaded()                                           # COLUMN / ROW / TABLE rules + total records
    dq.save()                                                   # -> metadata.dq_results
    dq.raise_if_failed()                                        # ERROR rule failed -> the task fails

Severity: ERROR fails the task after the results are saved (the loaded rows stay in stage); WARN is only logged.

The checks themselves are in:
    tests/schema/header_checks.py      file name, empty file, header columns (before the load)
    tests/schema/column_tests.py       not_null, unique, accepted_values, relationships
    tests/schema/row_table_checks.py   expression (row rules), row_count, row_count_change, freshness
    tests/validation/reconciliation.py source -> stage, stage -> source, sum_match, total_records
"""

from __future__ import annotations

import os
import shutil
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

PASSED, FAILED, SKIPPED = "PASSED", "FAILED", "SKIPPED"
ERROR, WARN = "ERROR", "WARN"
GROUP_ORDER = ["HEADER", "RECONCILIATION", "COLUMN", "ROW", "TABLE"]


@dataclass(frozen=True)
class Rule:
    rule_id: str
    object_name: str
    target_table: str
    rule_group: str
    rule_type: str
    severity: str
    column_name: str | None = None
    accepted_values: tuple[str, ...] | None = None
    ref_table: str | None = None
    ref_column: str | None = None
    expression: str | None = None
    threshold: float | None = None
    description: str | None = None

    @property
    def columns(self) -> list[str]:
        return [c.strip() for c in (self.column_name or "").split(",") if c.strip()]

    @classmethod
    def from_row(cls, row: dict) -> "Rule":
        names = cls.__dataclass_fields__
        values = {k: row.get(k) for k in names}
        if values["accepted_values"] is not None:
            values["accepted_values"] = tuple(values["accepted_values"])
        return cls(**values)


@dataclass
class Outcome:
    status: str
    checked: int | None = None
    failed: int | None = None
    expected: str | None = None
    actual: str | None = None
    sample: str | None = None
    message: str | None = None

    @classmethod
    def check(cls, ok: bool, **kw) -> "Outcome":
        return cls(PASSED if ok else FAILED, **kw)

    @classmethod
    def skipped(cls, message: str) -> "Outcome":
        return cls(SKIPPED, message=message)


def sample_text(values) -> str | None:
    vals = [str(v) for v in values][:5]
    return ", ".join(vals) if vals else None


def load_rules(spark: "SparkSession", rules_table: str, object_name: str) -> list[Rule]:
    rows = (spark.table(rules_table)
            .where(f"object_name = '{object_name}' AND is_active")
            .collect())
    return sorted((Rule.from_row(r.asDict()) for r in rows), key=lambda r: r.rule_id)


@dataclass
class LoadedFile:
    archive_rel: str
    source_name: str
    rows_read: int
    rows_loaded: int
    batch_id: int | None
    watermark_before: int


@dataclass
class DQRun:
    spark: "SparkSession"
    cfg: object                       # FrameworkConfig
    ctx: object                       # RunContext
    object_name: str
    target_table: str
    run_date: date = field(default_factory=date.today)
    delta_column: str = "LASTMODIFIEDDATE"
    rules: list[Rule] | None = None   # None = read metadata.dq_rules
    excluded_columns: tuple[str, ...] | None = None   # None = read object_config
    read_table: Callable[[str], "DataFrame"] | None = None   # how tables are read (tests pass their own)

    results: list[dict] = field(default_factory=list)
    loaded: list[LoadedFile] = field(default_factory=list)
    stop_message: str | None = None

    def __post_init__(self) -> None:
        self.read_table = self.read_table or self.spark.table
        if self.rules is None:
            self.rules = load_rules(self.spark, self.cfg.table("dq_rules"), self.object_name)
        if self.excluded_columns is None:
            from retail_insights.macros import get_object
            self.excluded_columns = tuple(get_object(self.spark, self.cfg, self.object_name).excluded_columns or ())
        print(f"DQ: {len(self.rules)} active rule(s) for {self.object_name} in {self.cfg.table('dq_rules')}")

    # ------------------------------------------------------------------ helpers
    def rules_of(self, group: str) -> list[Rule]:
        return [r for r in self.rules if r.rule_group == group]

    def record(self, rule: Rule, outcome: Outcome, *, source_file: str | None = None,
               batch_id: int | None = None) -> Outcome:
        self.results.append({
            "result_id": str(uuid.uuid4()), "run_id": str(self.ctx.run_id), "batch_id": batch_id,
            "rule_id": rule.rule_id, "object_name": rule.object_name, "target_table": rule.target_table,
            "rule_group": rule.rule_group, "rule_type": rule.rule_type, "column_name": rule.column_name,
            "severity": rule.severity, "status": outcome.status,
            "checked_count": outcome.checked, "failed_count": outcome.failed,
            "expected_value": outcome.expected, "actual_value": outcome.actual, "failed_sample": outcome.sample,
            "source_file": source_file, "message": outcome.message,
            "task_key": getattr(self.ctx, "task_key", None),
            "checked_at": datetime.now(timezone.utc).replace(tzinfo=None),
        })
        return outcome

    def _run(self, rule: Rule, fn: Callable[[], Outcome], **where) -> Outcome:
        """Run one check; a check that crashes is recorded as FAILED with the error, never silently passed."""
        try:
            outcome = fn()
        except Exception as e:  # noqa: BLE001
            outcome = Outcome(FAILED, message=f"check could not run: {type(e).__name__}: {e}"[:1000])
        return self.record(rule, outcome, **where)

    @property
    def business_columns(self) -> list[str]:
        from retail_insights.framework.stage import LH_STAGE_COLUMNS
        lh = {c.name for c in LH_STAGE_COLUMNS}
        return [c for c in self.read_table(self.target_table).columns if c not in lh]

    def move_to_error(self, source_path: str) -> str:
        from retail_insights.framework.landing import dated_rel_path
        system, name = os.path.basename(os.path.dirname(source_path)), os.path.basename(source_path)
        rel = dated_rel_path(self.cfg, self.cfg.error_prefix, system, name, self.run_date)
        dest = os.path.join(self.cfg.landing_root.rstrip("/"), rel)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        shutil.move(source_path, dest)
        return rel

    # ------------------------------------------------------------------ 1. before the load
    def check_file(self, source_path: str, file_format: str,
                   read: Callable[[str], "DataFrame"]) -> "DataFrame | None":
        """HEADER rules. Returns the DataFrame to load, or None when the file must not be loaded."""
        from tests.schema import header_checks as hc
        return hc.run(self, source_path, file_format, read)

    # ------------------------------------------------------------------ 2. after each file
    def reconcile_file(self, result: dict, archive_rel: str, read: Callable[[str], "DataFrame"]) -> None:
        """RECONCILIATION rules for one loaded file (source -> stage, stage -> source, sums)."""
        from tests.validation import reconciliation as rc
        f = LoadedFile(archive_rel=archive_rel, source_name=os.path.basename(archive_rel),
                       rows_read=int(result["rows_read"]), rows_loaded=int(result["rows_loaded"]),
                       batch_id=result["batch_id"], watermark_before=int(result["watermark_before"] or 0))
        self.loaded.append(f)
        rc.run_file(self, f, read)

    # ------------------------------------------------------------------ 3. after all files
    @property
    def batch_id(self) -> int | None:
        ids = {f.batch_id for f in self.loaded if f.batch_id}
        return next(iter(ids)) if len(ids) == 1 else (max(ids) if ids else None)

    def loaded_rows(self) -> "DataFrame | None":
        """The rows this run inserted into the stage table (None when nothing was loaded)."""
        from pyspark.sql import functions as F
        files = [f.archive_rel for f in self.loaded if f.rows_loaded]
        if not files:
            return None
        return (self.read_table(self.target_table)
                .where(F.col("LH_SOURCE_FILE_PATH").isin(files) & (F.col("LH_BATCH_ID") == F.lit(self.batch_id))))

    def check_loaded(self) -> None:
        """COLUMN, ROW and TABLE rules on the rows this run loaded, then total_records for the whole table."""
        from tests.schema import column_tests as ct
        from tests.schema import row_table_checks as rt
        from tests.validation import reconciliation as rc
        rows = self.loaded_rows()            # no .cache(): serverless compute does not support it
        ct.run(self, rows)
        rt.run(self, rows)
        rc.run_table(self)

    # ------------------------------------------------------------------ results
    def results_df(self) -> "DataFrame":
        from pyspark.sql import types as T
        s, i, b, ts = T.StringType(), T.IntegerType(), T.LongType(), T.TimestampType()
        schema = T.StructType([T.StructField(n, t) for n, t in [
            ("result_id", s), ("run_id", s), ("batch_id", i), ("rule_id", s), ("object_name", s),
            ("target_table", s), ("rule_group", s), ("rule_type", s), ("column_name", s), ("severity", s),
            ("status", s), ("checked_count", b), ("failed_count", b), ("expected_value", s), ("actual_value", s),
            ("failed_sample", s), ("source_file", s), ("message", s), ("task_key", s), ("checked_at", ts)]])
        rows = [{**r, "batch_id": r["batch_id"] if r["batch_id"] is None else int(r["batch_id"])}
                for r in self.results]
        return self.spark.createDataFrame(rows, schema)

    def save(self) -> None:
        if not self.results:
            return
        self.results_df().writeTo(self.cfg.table("dq_results")).append()
        print(f"DQ: {len(self.results)} result(s) -> {self.cfg.table('dq_results')}  " + self.summary())

    def summary(self) -> str:
        n = {k: sum(1 for r in self.results if r["status"] == k) for k in (PASSED, FAILED, SKIPPED)}
        err = sum(1 for r in self.failures() if r["severity"] == ERROR)
        return f"passed={n[PASSED]} failed={n[FAILED]} (error={err}, warn={n[FAILED] - err}) skipped={n[SKIPPED]}"

    def failures(self) -> list[dict]:
        return [r for r in self.results if r["status"] == FAILED]

    def raise_if_failed(self) -> None:
        errors = [r for r in self.failures() if r["severity"] == ERROR]
        lines = [f"  {r['rule_id']}: {r['message']}" + (f" [{r['source_file']}]" if r["source_file"] else "")
                 for r in errors]
        if self.stop_message:
            lines.insert(0, f"  {self.stop_message}")
        for r in self.failures():
            if r["severity"] == WARN:
                print(f"WARN {r['rule_id']}: {r['message']}")
        if lines:
            raise RuntimeError(f"Data quality failed for {self.target_table} (rows already loaded stay in stage; "
                               f"see metadata.dq_results, run_id {self.ctx.run_id}):\n" + "\n".join(lines))
