# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Data-quality runner used by every stage and bronze notebook (layer = STAGE | BRONZE).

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
    dq.save(run_error)                                          # -> metadata.dq_results + one dq_logs summary row
    dq.finish(run_error)                                        # failures -> execution_error + error_notification,
                                                                #   then the task fails

Severity: ERROR fails the task after the results are saved (the loaded rows stay in stage); WARN is only logged.
The delta column is the table's object_config.delta_column (SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE).

Bronze notebooks use the same runner with layer="BRONZE" and their own checks (tests/validation/bronze_checks.py).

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

from retail_insights.framework.naming import upper_names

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
        """From a dq_rules row (UPPER CASE columns and codes); the checks use lower case rule types."""
        row = {k.lower(): v for k, v in row.items()}
        names = cls.__dataclass_fields__
        values = {k: row.get(k) for k in names}
        if values.get("rule_type"):
            values["rule_type"] = values["rule_type"].lower()
        if values.get("rule_group"):
            values["rule_group"] = values["rule_group"].upper()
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


def load_rules(spark: "SparkSession", rules_table: str, object_name: str, target_table: str | None = None) -> list[Rule]:
    """Active rules of one object; with target_table only that table's rules (stage and bronze share object_name)."""
    df = spark.table(rules_table).where(f"upper(OBJECT_NAME) = '{object_name.upper()}' AND IS_ACTIVE")
    if target_table:
        df = df.where(f"upper(TARGET_TABLE) = '{target_table.upper()}'")
    rows = df.collect()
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
    delta_column: str | None = None   # None = object_config.delta_column
    rules: list[Rule] | None = None   # None = read metadata.dq_rules
    excluded_columns: tuple[str, ...] | None = None   # None = read object_config
    read_table: Callable[[str], "DataFrame"] | None = None   # how tables are read (tests pass their own)
    layer: str = "STAGE"              # STAGE | BRONZE: the object_config row updated, execution_error.layer

    results: list[dict] = field(default_factory=list)
    loaded: list[LoadedFile] = field(default_factory=list)
    stop_message: str | None = None
    files_checked: int = 0
    object_id: int | None = None
    recipients: list[str] = field(default_factory=list)   # object_config.notification_recipients
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc).replace(tzinfo=None))
    run_error: BaseException | None = None

    def __post_init__(self) -> None:
        self.read_table = self.read_table or self.spark.table
        if self.rules is None:
            self.rules = load_rules(self.spark, self.cfg.table("dq_rules"), self.object_name, self.target_table)
        if self.excluded_columns is None or self.delta_column is None:
            from retail_insights.macros import delta_column_of, get_object
            obj = get_object(self.spark, self.cfg, self.object_name, self.layer)
            self.object_id, self.recipients = obj.object_id, list(obj.notification_recipients or [])
            if self.excluded_columns is None:
                self.excluded_columns = tuple(obj.excluded_columns or ())
            if self.delta_column is None:
                self.delta_column = delta_column_of(obj)
        self.delta_column = self.delta_column.upper()
        print(f"DQ: {len(self.rules)} active rule(s) for {self.object_name} in {self.cfg.table('dq_rules')}; "
              f"delta column {self.delta_column}")

    # ------------------------------------------------------------------ helpers
    @property
    def task_key(self) -> str | None:
        """The job task that ran the checks: the notebook context's taskKey; for a job run without it, the task
        naming rule <layer>_<object> (stage_customers, gold_dim_store); NULL for an interactive run."""
        key = getattr(self.ctx, "task_key", None)
        if key:
            return key
        return None if str(self.ctx.run_id).startswith("manual-") else f"{self.layer}_{self.object_name}".lower()

    def execution_id(self) -> str | None:
        """The latest metadata.execution_log row of this object, layer and run (links errors to their load)."""
        if self.object_id is None:
            return None
        try:
            row = self.spark.sql(
                f"SELECT EXECUTION_ID FROM {self.cfg.table('execution_log')} "
                "WHERE RUN_ID = :r AND OBJECT_ID = :o AND upper(LAYER) = upper(:l) ORDER BY START_TS DESC LIMIT 1",
                args={"r": str(self.ctx.run_id), "o": int(self.object_id), "l": self.layer}).first()
        except Exception:  # noqa: BLE001 - best effort
            return None
        return row[0] if row else None

    def rules_of(self, group: str) -> list[Rule]:
        return [r for r in self.rules if (r.rule_group or "").upper() == group.upper()]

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
            "task_key": self.task_key,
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
        self.files_checked += 1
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
        return upper_names(self.spark.createDataFrame(rows, schema),          # dq_results: UPPER CASE metadata
                           "rule_id", "object_name", "target_table", "rule_group", "rule_type", "column_name",
                           "severity", "status", "expected_value", "actual_value", "failed_sample", "source_file",
                           "message", "task_key")

    def save(self, run_error: BaseException | None = None) -> None:
        """Write the results (dq_results) and one summary row for this table and run (dq_logs).

        run_error: the exception that stopped the load, if any (the summary is then FAILED with its message).
        """
        self.run_error = run_error
        if self.results:
            self.results_df().writeTo(self.cfg.table("dq_results")).append()
            print(f"DQ: {len(self.results)} result(s) -> {self.cfg.table('dq_results')}  " + self.summary())
        if self.results or self.stop_message or run_error is not None:
            self.log_df().writeTo(self.cfg.table("dq_logs")).append()

    def dq_status(self) -> str:
        fails = self.failures()
        if self.run_error is not None or self.stop_message or any(r["severity"] == ERROR for r in fails):
            return "FAILED"
        return "PASSED_WITH_WARNINGS" if fails else "PASSED"

    def log_df(self) -> "DataFrame":
        """The dq_logs row: one summary of this table's checks in this run."""
        from pyspark.sql import types as T
        n = {k: sum(1 for r in self.results if r["status"] == k) for k in (PASSED, FAILED, SKIPPED)}
        err = sum(1 for r in self.failures() if r["severity"] == ERROR)
        failed = [f"{r['severity']} {r['rule_id']}: {r['message']}" for r in self.failures()]
        load = [f"load error: {type(self.run_error).__name__}: {self.run_error}"] if self.run_error is not None else []
        message = "; ".join(load + ([self.stop_message] if self.stop_message else []) + failed)[:4000] or None
        s, i, b, ts = T.StringType(), T.IntegerType(), T.LongType(), T.TimestampType()
        schema = T.StructType([T.StructField(c, t) for c, t in [
            ("dq_log_id", s), ("run_id", s), ("batch_id", i), ("object_name", s), ("target_table", s),
            ("delta_column", s), ("files_checked", i), ("rows_loaded", b), ("rules_checked", i), ("passed", i),
            ("failed_error", i), ("failed_warn", i), ("skipped", i), ("dq_status", s), ("message", s),
            ("task_key", s), ("started_at", ts), ("ended_at", ts)]])
        row = {"dq_log_id": str(uuid.uuid4()), "run_id": str(self.ctx.run_id),
               "batch_id": int(self.batch_id) if self.batch_id else None, "object_name": self.object_name,
               "target_table": self.target_table, "delta_column": self.delta_column,
               "files_checked": self.files_checked, "rows_loaded": sum(f.rows_loaded for f in self.loaded),
               "rules_checked": len(self.results), "passed": n[PASSED], "failed_error": err,
               "failed_warn": n[FAILED] - err, "skipped": n[SKIPPED], "dq_status": self.dq_status(),
               "message": message, "task_key": self.task_key, "started_at": self.started_at,
               "ended_at": datetime.now(timezone.utc).replace(tzinfo=None)}
        return upper_names(self.spark.createDataFrame([row], schema),        # dq_logs: UPPER CASE metadata
                           "object_name", "target_table", "delta_column", "dq_status", "message", "task_key")

    def summary(self) -> str:
        n = {k: sum(1 for r in self.results if r["status"] == k) for k in (PASSED, FAILED, SKIPPED)}
        err = sum(1 for r in self.failures() if r["severity"] == ERROR)
        return f"passed={n[PASSED]} failed={n[FAILED]} (error={err}, warn={n[FAILED] - err}) skipped={n[SKIPPED]}"

    def failures(self) -> list[dict]:
        return [r for r in self.results if r["status"] == FAILED]

    def finish(self, run_error: BaseException | None = None) -> None:
        """End of the stage / bronze notebook: record the status, log what failed, then fail the task.

        object_config      last_execution_status = SUCCESS | FAILED (the load crashed) | ERROR (loaded, but an ERROR
                           rule failed or a file was rejected), last_run_id - on the object's row for self.layer

        execution_error    one row per problem: the load error (RUNTIME, unless the load already logged it with its
                           execution_id), the rejected file (FILE_VALIDATION) and each failed ERROR rule (DATA_QUALITY)
        error_notification one row for the failed task (status LOGGED; the job's on-failure email delivers it)
        Nothing is written when everything passed (WARN rules only go to dq_results / dq_logs).
        """
        from retail_insights.framework.errors import ErrorType, Severity, error_trace, log_error
        from retail_insights.framework.notifications import Channel, notify
        from retail_insights.macros import set_last_execution

        status = "FAILED" if run_error is not None else ("ERROR" if self.dq_status() == "FAILED" else "SUCCESS")
        execution_id = self.execution_id()
        common = dict(object_id=self.object_id, object_name=self.object_name, layer=self.layer,
                      execution_id=execution_id)
        lines: list[str] = []
        status_error = None
        try:                                    # object_config last_run_id / last_execution_status (this layer's row)
            set_last_execution(self.spark, self.cfg, self.object_name, layer=self.layer, run_id=self.ctx.run_id,
                               status=status)  # concurrent-write conflicts are retried inside
        except Exception as e:  # noqa: BLE001 - never hide the real outcome behind a status-update error
            # the status could not be written even after retries: record it (execution_error + notification, the
            # task fails below) instead of only printing it, so a stale status (e.g. RELOAD) is never missed
            msg = f"object_config status {status} not written: {type(e).__name__}: {e}"
            status_error = msg
            print(msg)
            lines.append(msg)
            log_error(self.spark, self.cfg, self.ctx, error_type=ErrorType.RUNTIME, error_code="STATUS_NOT_WRITTEN",
                      error_message=msg, severity=Severity.ERROR, **common)

        if run_error is not None:
            lines.append(f"load error: {type(run_error).__name__}: {run_error}")
            if not getattr(run_error, "execution_error_id", None):
                log_error(self.spark, self.cfg, self.ctx, error_type=ErrorType.RUNTIME,
                          error_code=type(run_error).__name__, error_message=f"{type(run_error).__name__}: {run_error}",
                          severity=Severity.CRITICAL, record_payload=error_trace(run_error), **common)
        if self.stop_message:
            lines.append(self.stop_message)
            header = next((r for r in self.failures() if r["rule_group"] == "HEADER" and r["severity"] == ERROR), None)
            log_error(self.spark, self.cfg, self.ctx, error_type=ErrorType.FILE_VALIDATION,
                      error_code=f"FILE_{header['rule_type'].upper()}" if header else "FILE_REJECTED",
                      error_message=self.stop_message, severity=Severity.ERROR,
                      source_file=header["source_file"] if header else None,
                      record_key=header["rule_id"] if header else None,
                      record_payload=(f"EXPECTED {header['expected_value']}; ACTUAL {header['actual_value']}"
                                      if header else None), **common)
        for r in self.failures():
            if r["severity"] != ERROR or r["rule_group"] == "HEADER":
                continue
            lines.append(f"{r['rule_id']}: {r['message']}")
            log_error(self.spark, self.cfg, self.ctx, error_type=ErrorType.DATA_QUALITY,
                      error_code=f"DQ_{r['rule_type'].upper()}", error_message=r["message"] or r["rule_id"],
                      severity=Severity.ERROR, source_file=r["source_file"], record_key=r["rule_id"],
                      record_payload=r["failed_sample"] or (f"EXPECTED {r['expected_value']}; "
                                                            f"ACTUAL {r['actual_value']}"), **common)
        if lines:
            notify(self.spark, self.cfg, self.ctx, channel=Channel.EMAIL, severity="ERROR",
                   recipients=self.recipients,
                   subject=f"{self.layer.title()} load failed: {self.target_table} (run {self.ctx.run_id})",
                   message="\n".join(lines)[:4000], object_id=self.object_id, execution_id=execution_id)
        if run_error is not None:
            raise run_error
        self.raise_if_failed()
        if status_error:                        # data loaded and checked, but the status row is stale: fail visibly
            raise RuntimeError(status_error)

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
            raise RuntimeError(f"Data quality failed for {self.target_table} (rows already loaded stay in the table; "
                               f"see metadata.dq_results, run_id {self.ctx.run_id}):\n" + "\n".join(lines))
