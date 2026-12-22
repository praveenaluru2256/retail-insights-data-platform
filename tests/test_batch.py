"""5-digit batch ids (lh_batch_id)."""

import pytest

from retail_insights.framework import RunContext
from retail_insights.framework.batch import FIRST_BATCH_ID, LAST_BATCH_ID, next_batch_id


def test_first_batch_is_10001():
    assert next_batch_id(None) == FIRST_BATCH_ID == 10001


def test_batch_ids_increase_by_one_and_stay_five_digits():
    assert next_batch_id(10001) == 10002
    assert next_batch_id(54321) == 54322
    assert len(str(next_batch_id(99998))) == 5


def test_never_below_10001():
    assert next_batch_id(42) == 10001


def test_running_out_of_five_digit_ids_raises():
    with pytest.raises(OverflowError):
        next_batch_id(LAST_BATCH_ID)


def test_run_context_carries_batch_id_without_changing_run_id():
    ctx = RunContext.from_params(run_id="987654")
    b = ctx.with_batch(10007)
    assert (b.run_id, b.batch_id, ctx.batch_id) == ("987654", 10007, None)


def test_lazy_batch_allocates_only_when_used_and_only_once():
    from retail_insights.framework.batch import Batch, LazyBatch
    calls = []

    def fake_allocate(spark, cfg, ctx):
        calls.append(ctx.run_id)
        return Batch(10003, ctx.run_id, True)

    lazy = LazyBatch(None, None, RunContext.from_params(run_id="r1"), allocator=fake_allocate)
    assert lazy.batch_id is None and calls == []          # no new records -> nothing allocated
    assert lazy() == 10003 and lazy() == 10003            # first object with new files allocates
    assert calls == ["r1"] and lazy.batch_id == 10003     # ... exactly once per run
