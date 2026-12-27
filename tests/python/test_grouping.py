from collections import Counter
import gc
import os
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime


def rows(table):
    return Counter(tuple(row.values()) for row in table.to_pylist())


def test_grouped_nullable_tuples():
    data = pa.record_batch({
        "k": [1, 1, 2, None, None, 0, 1, 2] * 10001,
        "b": [True, True, False, False, False, None, False, False] * 10001,
        "v": [10, None, 7, 3, 4, 5, 20, None] * 10001,
    })
    with make_runtime(cpu_threads=4, memory_limit="64 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="32 MiB") as session:
            source = session.from_arrow(data)
            builder = source.group_by("k", qe.col("b"))
            del source
            gc.collect()
            query = builder.agg(qe.col("v").sum().alias("s"),
                                qe.col("v").count().alias("n"), qe.count_rows().alias("rows"))
            result = pa.table(query.collect(max_contexts=1))
            assert rows(result) == Counter({
                (None, False, 70007, 20002, 20002): 1,
                (0, None, 50005, 10001, 10001): 1,
                (1, False, 200020, 10001, 10001): 1,
                (1, True, 100010, 10001, 20002): 1,
                (2, False, 70007, 10001, 20002): 1,
            })
            with query.stream(max_contexts=4) as stream:
                retained = pa.RecordBatchReader.from_stream(stream).read_all()
            assert runtime.stats()["working_live_bytes"] == 0
    assert rows(retained) == rows(result)


def test_dirty_null_keys_and_overflow():
    key = pa.Array.from_buffers(pa.int64(), 3,
                                [pa.py_buffer(b"\x04"), pa.py_buffer(struct.pack("<qqq", 111, -222, 0))])
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"k": key, "v": [2**63 - 2, 1, None]}))
        result = q.group_by("k").agg(qe.col("v").sum().alias("s"),
                                    qe.col("v").count().alias("n"), qe.count_rows().alias("rows")).collect()
        assert rows(pa.table(result)) == Counter({(None, 2**63 - 1, 2, 2): 1, (0, None, 0, 1): 1})
        assert rows(pa.table(q.group_by("k").agg().collect())) == Counter({(None,): 1, (0,): 1})
        empty = q.filter(qe.lit(False)).group_by("k").agg(qe.count_rows())
        assert pa.table(empty.collect()).num_rows == 0
        with empty.stream() as stream:
            assert pa.RecordBatchReader.from_stream(stream).read_all().num_rows == 0
        assert pa.table(q.group_by().agg(qe.count_rows()).collect())[0].to_pylist() == [3]
        with pytest.raises(ValueError):
            q.group_by("missing").agg(qe.count_rows())
        with pytest.raises(ValueError):
            q.group_by("k").agg(qe.col("v"))
        with pytest.raises(ValueError):
            q.group_by("k").agg(qe.count_rows().alias("k"))


def test_grouped_stream_growth_budget_and_teardown():
    batch = pa.record_batch({"k": range(98305), "v": [1] * 98305})
    held = []
    with make_runtime(cpu_threads=1, memory_limit="32 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="24 MiB") as session:
            query = session.from_arrow(batch).group_by("k").agg(qe.col("v").sum().alias("s"))
            with pytest.raises(qe.ResourceLimitError):
                query.collect(memory_limit="128 KiB")
            assert runtime.stats()["working_live_bytes"] == 0
            with query.stream(max_contexts=4) as stream:
                held = list(stream)
            assert len(held) >= 4
            assert all(b.num_rows <= 32768 for b in held)
            assert runtime.stats()["working_live_bytes"] == 0
    result = pa.Table.from_batches([pa.record_batch(b) for b in held]).sort_by("k")
    assert result.to_pydict() == {"k": list(range(98305)), "s": [1] * 98305}


def test_sum_of_a_boolean_counts_where_it_is_true():
    data = pa.table({"k": [1, 1, 2, 2, 1], "b": [True, False, None, None, True]})
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(data)
        b = qe.col("b").sum().alias("s")
        assert pa.table(q.select(b).collect()) == pa.table({"s": pa.array([2], pa.int64())})
        assert pa.table(q.group_by("k").agg(b).sort("k").collect()) == pa.table({"k": [1, 2], "s": pa.array([2, None], pa.int64())})
        with pytest.raises(TypeError, match="numeric input"):
            q.select(qe.col("b").avg())


@pytest.fixture
def spill_path(tmp_path):
    return tmp_path.resolve()


def test_external_groups_quota_and_cancel_during_output(spill_path):
    data = pa.table({"k": range(120_000)})
    for quota in (1024, 0):
        with qe.Runtime(spill_directory=spill_path, max_spill_bytes=quota) as rt, qe.Session(rt) as s:
            q = s.from_arrow(data).group_by("k").agg(qe.col("k").sum().alias("s"))
            with q.stream(memory_limit="2 MiB") as stream:
                if quota:
                    with pytest.raises(qe.ResourceLimitError, match="spill"):
                        next(stream)
                else:
                    assert next(stream).num_rows
                    assert rt.stats()["spilled_bytes"] > 0
                    s.cancel()
            assert rt.stats()["spilled_bytes"] == 0
            assert list(spill_path.iterdir()) == []


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("stats", ["exact", "max_inexact", "min_inexact", "no_exact_flags", "missing", "overlap", "null"])
def test_filtered_group_range_certificate(tmp_path, stats):
    from decimal import Decimal

    # With the same working budget only certified ranges can drop interior
    # sums. Re-read the fallback cases with enough memory to check the result.
    n = 384_000
    block = 16_000
    keys = list(range(n))
    if stats == "overlap":
        keys[-1] = 123
    elif stats == "null":
        keys[-1] = None
    path = tmp_path / "ranges.parquet"
    pq.write_table(pa.table({"k": pa.array(keys, pa.int32()),
                             "v": pa.array([1] * n, pa.decimal128(12, 0))}),
                   path, row_group_size=block, store_decimal_as_integer=True,
                   write_statistics=stats != "missing")
    if stats in {"max_inexact", "min_inexact", "no_exact_flags"}:
        # In the Thrift compact Statistics struct, fields 5 and 6 are the
        # little-endian maximum and minimum. Fields 7 and 8 are inline bools.
        data = path.read_bytes()
        length = int.from_bytes(data[-8:-4], "little")
        footer = data[-8 - length:-8]
        bounds = b"\x28\x04" + struct.pack("<i", block - 1) + b"\x18\x04" + bytes(4)
        flags = bounds + b"\x11\x11\x00"
        assert footer.count(flags) == 1
        exact_flags = {"max_inexact": b"\x12\x11", "min_inexact": b"\x11\x12", "no_exact_flags": b""}[stats]
        footer = footer.replace(flags, bounds + exact_flags + b"\x00")
        path.write_bytes(data[:-8 - length] + footer + struct.pack("<I", len(footer)) + data[-4:])

    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        sums = session.scan_parquet(path).group_by("k").agg(qe.col("v").sum().alias("s"))
        query = sums.filter(qe.col("s") > Decimal(1))
        if stats != "exact":
            with pytest.raises(qe.ResourceLimitError):
                query.collect(memory_limit="6 MiB")
        result = query.collect(memory_limit="6 MiB" if stats == "exact" else "128 MiB")
        assert rows(pa.table(result)) == (Counter([(123, 2)]) if stats == "overlap" else Counter())


def test_profile_of_groups_on_disk(spill_path):
    batch = pa.record_batch({"k": [f"supplier-{i:09d}" for i in range(60_000)]})
    with make_runtime(cpu_threads=4, spill_directory=spill_path) as rt, qe.Session(rt) as session:
        query = session.from_arrow(pa.Table.from_batches([batch, batch])).group_by("k").agg(qe.count_rows().alias("n"))
        result = query.collect(memory_limit="8 MiB", max_contexts=4, profile=True)
        assert result.num_rows == 60_000
        profile = result.profile
        op, = [op for op in profile.operators if op["name"] == "GroupBy"]
        assert op["spill_bytes_written"] == profile.total_spilled_bytes == rt.stats()["total_spilled_bytes"] > 0
        assert op["spill_ns"] > 0 and op["spill_bytes_read"] > 0
        assert any(s["name"] == "GroupBy.Merge" and s["rows"] for s in profile.spans)
        assert profile.peak_spilled_bytes == rt.stats()["peak_spilled_bytes"]
        assert profile.peak_working_bytes <= 8 << 20
        del result
        assert rt.stats()["spilled_bytes"] == rt.stats()["working_live_bytes"] == 0
    assert list(spill_path.iterdir()) == []
