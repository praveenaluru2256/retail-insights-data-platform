"""Unit tests for the metadata framework (no Spark cluster needed: Spark is faked)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from retail_insights.framework import (
    FrameworkConfig, ObjectConfig, RetryExhausted, RunContext, run_object_load, run_with_retry,
    split_sql_statements,
)
from retail_insights.framework.execution import Status

ROOT = Path(__file__).resolve().parents[1]


class FakeSpark:
    """Records spark.sql calls; optionally fails statements that contain a marker."""

    def __init__(self):
        self.calls: list[tuple[str, dict]] = []

    def sql(self, statement: str, args: dict | None = None):
        self.calls.append((" ".join(statement.split()), args or {}))
        return self

    def collect(self):
        return []

    def statements(self, contains: str) -> list[tuple[str, dict]]:
        return [c for c in self.calls if contains in c[0]]


def make_obj(**overrides) -> ObjectConfig:
    base = dict(
        object_id=5, object_name="customers", source_system="retail_pos", source_format="csv",
        landing_subpath="raw/retail_pos/customers", file_name_regex=r"^customers_(\d{8})\.csv$",
        primary_keys=["customer_id"], bronze_table="bronze.customers", silver_table="silver.customers",
        load_order=20, is_active=True, max_retries=2, retry_delay_seconds=1, notify_on_failure=True,
        dq_enabled=True, notification_recipients=["data-team@example.com"],
    )
    base.update(overrides)
    return ObjectConfig(**base)


CFG = FrameworkConfig()
CTX = RunContext(run_id="test-run")


# ----------------------------------------------------------------------------- retry
def test_retry_succeeds_after_transient_failures():
    calls, waits = [], []

    def flaky(attempt):
        calls.append(attempt)
        if attempt < 3:
            raise ValueError("transient")
        return "ok"

    assert run_with_retry(flaky, max_retries=2, delay_seconds=5, sleep=waits.append) == "ok"
    assert calls == [1, 2, 3]
    assert waits == [5, 10]  # exponential backoff


def test_retry_exhausted_raises_with_attempt_count():
    with pytest.raises(RetryExhausted) as info:
        run_with_retry(lambda a: 1 / 0, max_retries=1, delay_seconds=0, sleep=lambda s: None)
    assert info.value.attempts == 2
    assert isinstance(info.value.last_exception, ZeroDivisionError)


def test_no_retry_on_fails_immediately():
    calls = []

    def bad(attempt):
        calls.append(attempt)
        raise KeyError("config")

    with pytest.raises(KeyError):
        run_with_retry(bad, max_retries=3, delay_seconds=0, no_retry_on=(KeyError,), sleep=lambda s: None)
    assert calls == [1]


# ----------------------------------------------------------------------------- config
def test_object_config_from_row_ignores_unknown_columns_and_converts_types():
    row = dict(make_obj().__dict__, created_at=datetime.now(), primary_keys=("customer_id",),
               source_options=None)
    obj = ObjectConfig.from_row(row)
    assert obj.primary_keys == ["customer_id"]
    assert obj.source_options == {}
    assert obj.landing_path(CFG) == "/Volumes/retail_insights/landing/raw_files/raw/retail_pos/customers"


def test_framework_config_from_repo_yaml():
    cfg = FrameworkConfig.from_yaml(ROOT / "config/environments/dev.yaml")
    assert cfg.catalog == "retail_insights"
    assert cfg.table("object_state") == "retail_insights.metadata.object_state"
    assert cfg.qualify("bronze.orders") == "retail_insights.bronze.orders"
    assert cfg.error_prefix == "error"


def test_run_context_ignores_unresolved_job_placeholders():
    ctx = RunContext.from_params(run_id="{{job.run_id}}", job_id="", task_key="bronze_load")
    assert ctx.run_id.startswith("manual-")
    assert ctx.job_id is None and ctx.task_key == "bronze_load"


# ----------------------------------------------------------------------------- sql runner
def test_split_sql_handles_comments_quotes_and_escapes():
    sql = "-- header\nSELECT 'a;b', \"c;d\" ;\nSELECT 'it''s', '\\\\d;' ; \n-- trailing\n"
    assert split_sql_statements(sql) == ["SELECT 'a;b', \"c;d\"", "SELECT 'it''s', '\\\\d;'"]


def test_repo_metadata_sql_files_split_into_expected_statements():
    ddl = split_sql_statements((ROOT / "sql/metadata/01_create_metadata_tables.sql").read_text())
    seed = split_sql_statements((ROOT / "sql/metadata/02_seed_object_config.sql").read_text())
    assert ddl[0].startswith("CREATE SCHEMA IF NOT EXISTS retail_insights.metadata")
    assert len(ddl) == 7 and all(s.startswith("CREATE TABLE IF NOT EXISTS") for s in ddl[1:])  # 6 tables incl. batch_log
    assert len(seed) == 2 and seed[0].startswith("MERGE INTO") and seed[1].startswith("INSERT INTO")


# ----------------------------------------------------------------------------- pipeline
def test_successful_load_logs_execution_and_advances_watermark():
    spark = FakeSpark()

    def work(ex):
        ex.counts.read, ex.counts.inserted = 100, 90
        ex.watermark_after = datetime(2026, 1, 1, 23, 0)

    out = run_object_load(spark, CFG, CTX, make_obj(), layer="BRONZE", work=work,
                          load_type="incremental", load_date=date(2026, 1, 1), sleep=lambda s: None)

    assert out.status == Status.SUCCEEDED and out.attempts == 1
    insert = spark.statements("INSERT INTO retail_insights.metadata.execution_log")
    update = spark.statements("UPDATE retail_insights.metadata.execution_log")
    assert len(insert) == 1 and len(update) == 1
    assert update[0][1]["status"] == "SUCCEEDED" and update[0][1]["rows_inserted"] == 90
    state = spark.statements("MERGE INTO retail_insights.metadata.object_state")
    assert len(state) == 1 and state[0][1]["watermark"] == "2026-01-01 23:00:00"
    assert not spark.statements("error_log") and not spark.statements("notification_log")


def test_failed_load_retries_then_logs_error_marks_failure_and_notifies():
    spark = FakeSpark()

    def work(ex):
        raise RuntimeError("source unavailable")

    out = run_object_load(spark, CFG, CTX, make_obj(max_retries=2), layer="BRONZE", work=work,
                          load_type="incremental", load_date=date(2026, 1, 2), sleep=lambda s: None)

    assert out.status == Status.FAILED and out.attempts == 3
    runs = spark.statements("INSERT INTO retail_insights.metadata.execution_log")
    assert [r[1]["attempt"] for r in runs] == [1, 2, 3]
    finals = spark.statements("UPDATE retail_insights.metadata.execution_log")
    assert {f[1]["status"] for f in finals} == {"FAILED"}
    errors = spark.statements("INSERT INTO retail_insights.metadata.error_log")
    assert [e[1]["severity"] for e in errors] == ["WARNING", "WARNING", "CRITICAL"]
    state = spark.statements("MERGE INTO retail_insights.metadata.object_state")
    assert len(state) == 1 and "last_status = 'FAILED'" in state[0][0]
    assert len(spark.statements("INSERT INTO retail_insights.metadata.notification_log")) == 1


def test_skipped_load_does_not_touch_state():
    spark = FakeSpark()
    out = run_object_load(spark, CFG, CTX, make_obj(), layer="BRONZE",
                          work=lambda ex: ex.skip("no new files"), sleep=lambda s: None)
    assert out.status == Status.SKIPPED and out.message == "no new files"
    assert not spark.statements("object_state")
