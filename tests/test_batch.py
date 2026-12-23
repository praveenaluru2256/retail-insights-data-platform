"""5-digit batch ids (LH_BATCH_ID)."""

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


def test_lazy_batch_release_only_when_new_and_unused(monkeypatch):
    from retail_insights.framework import batch as b
    released = []
    monkeypatch.setattr(b, "release_batch_if_unused", lambda spark, cfg, bid: released.append(bid) or True)
    lazy = b.LazyBatch(None, None, RunContext.from_params(run_id="r"),
                       allocator=lambda s, c, x: b.Batch(10004, x.run_id, True))
    assert lazy.release_if_unused() is False                     # nothing allocated -> nothing to release
    lazy()
    assert lazy.release_if_unused() is True and released == [10004] and lazy.batch_id is None
    again = b.LazyBatch(None, None, RunContext.from_params(run_id="r"),
                        allocator=lambda s, c, x: b.Batch(10004, x.run_id, False))
    again()
    assert again.release_if_unused() is False                   # an existing batch is never released here


def test_delivery_zip_contains_only_that_day(tmp_path):
    import zipfile
    from data_generator.delivery import build_delivery
    zip_path, csv_path, files = build_delivery(1, tmp_path)
    names = zipfile.ZipFile(zip_path).namelist()
    assert names and all(n.startswith("raw/") and n.count("/") == 2 for n in names)     # raw/<system>/<object>.<ext>
    assert "raw/salesforce/customers.csv" in names
    assert len(names) == len(files) and csv_path.exists()
    base = build_delivery(0, tmp_path / "b")[2]                                       # day 0 = baseline
    assert len(base) == 10
