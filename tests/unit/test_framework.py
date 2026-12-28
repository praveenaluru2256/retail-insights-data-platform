# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Pure-Python framework rules: batch ids, run identity, processing date."""
from datetime import date

import pytest

from retail_insights.framework.batch import FIRST_BATCH_ID, LAST_BATCH_ID, next_batch_id
from retail_insights.framework.run_context import RunContext, processing_date


class TestBatchIds:
    def test_first_batch_on_empty_log(self):
        assert next_batch_id(None) == FIRST_BATCH_ID == 10001

    def test_next_batch_increments(self):
        assert next_batch_id(10057) == 10058

    def test_old_small_ids_jump_to_five_digits(self):
        assert next_batch_id(12) == FIRST_BATCH_ID

    def test_never_past_five_digits(self):
        with pytest.raises(OverflowError):
            next_batch_id(LAST_BATCH_ID)


class TestRunContext:
    def test_job_run_uses_default_task_key(self):
        ctx = RunContext.from_params(run_id="123456", default_task_key="STAGE_customers")
        assert ctx.run_id == "123456"
        assert ctx.task_key == "stage_customers"

    def test_explicit_task_key_wins(self):
        ctx = RunContext.from_params(run_id="1", task_key="gold_dim_store", default_task_key="x_y")
        assert ctx.task_key == "gold_dim_store"

    def test_unresolved_placeholder_is_a_manual_run(self):
        ctx = RunContext.from_params(run_id="{{job.run_id}}", default_task_key="stage_customers")
        assert ctx.run_id.startswith("manual-")
        assert ctx.task_key is None and ctx.job_id is None

    def test_with_batch_keeps_identity(self):
        ctx = RunContext.from_params(run_id="42").with_batch(10060)
        assert (ctx.run_id, ctx.batch_id) == ("42", 10060)


class TestProcessingDate:
    def test_plain_date_is_kept(self):
        assert processing_date("2026-01-09") == date(2026, 1, 9)

    def test_utc_job_start_is_converted_to_chicago(self):
        # 04:10 UTC on Dec 29 is 22:10 on Dec 28 in Chicago: the delivery belongs to Dec 28
        assert processing_date("2026-12-29T04:10:00Z") == date(2026, 12, 28)

    def test_epoch_millis(self):
        assert processing_date("1798388994000") == date(2026, 12, 27)

    def test_placeholder_means_today(self):
        assert isinstance(processing_date("{{job.start_time.iso_datetime}}"), date)
