"""Ordering through the public query and Arrow stream APIs."""
from datetime import date
from decimal import Decimal
import functools
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("workers", [1, 4])
def test_sort_multiple_keys_offsets_and_stable_ties(workers):
    schema = pa.schema([pa.field("k", pa.int64(), metadata={b"key": b"keep"}),
        pa.field("day", pa.date32()), pa.field("id", pa.int64())],
        metadata={b"source": b"ordering"})
    first = pa.record_batch([[99, 2, None, 1], [date(2000, 1, 1)] * 2 +
        [date(2000, 1, 6), date(2000, 1, 3)], [99, 0, 1, 2]], schema=schema).slice(1)
    second = pa.record_batch([[2, None, 1], [date(2000, 1, 4), date(2000, 1, 2),
        date(2000, 1, 3)], [3, 4, 5]], schema=schema)
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches([first, second])).sort(
            "k", qe.SortKey("day", descending=True))
        assert query.schema.fields[0].metadata == ((b"key", b"keep"),)
        assert query.schema.metadata == ((b"source", b"ordering"),)
        assert pa.table(query.collect()).column("id").to_pylist() == [2, 5, 3, 0, 1, 4]
        stream_query = session.from_arrow(pa.Table.from_batches([first, second])).sort(
            "k", qe.SortKey("day", descending=True))
        assert pa.RecordBatchReader.from_stream(stream_query.stream()).read_all().column("id").to_pylist() == [2, 5, 3, 0, 1, 4]


@pytest.mark.parametrize("values,type_", [
    ([2**63 - 1, None, -(2**63), 2**63 - 1], pa.int64()),
    ([True, None, False, True], pa.bool_()),
    ([date(2000, 1, 2), None, date(1999, 1, 1), date(2000, 1, 2)], pa.date32()),
    ([Decimal("999999999999999999999999999999999999.99"), None,
      Decimal("-999999999999999999999999999999999999.99"),
      Decimal("999999999999999999999999999999999999.99")], pa.decimal128(38, 2)),
])
@pytest.mark.parametrize("descending,first,expected", [
    (False, False, [2, 0, 3, 1]), (False, True, [1, 2, 0, 3]),
    (True, False, [0, 3, 2, 1]), (True, True, [1, 0, 3, 2]),
])
def test_sort_types_null_placement_and_payload(values, type_, descending, first, expected):
    table = pa.table({"key": pa.array(values, type_), "id": range(4)})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(table).sort(qe.SortKey("key", descending=descending, nulls_first=first)).collect())
    assert result.column("id").to_pylist() == expected
    assert result.column("key").to_pylist() == [values[i] for i in expected]


def test_sort_boundaries_groups_and_empty_input():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"x": [4, 3, 2, 1]}))
        assert pa.table(q.sort("x").limit(2).filter(qe.col("x") > 1).collect()).to_pydict() == {"x": [2]}
        assert pa.table(q.limit(2).sort("x").collect()).to_pydict() == {"x": [3, 4]}
        assert pa.table(q.sort("x").select(qe.col("x").sum()).collect()).to_pydict() == {"sum(x)": [10]}
        grouped = session.from_arrow(pa.table({"k": [3, 1, 3, 2], "v": [2, 8, 3, 6]})).group_by("k").agg(
            qe.col("v").sum().alias("total")).sort(qe.SortKey("total", descending=True)).select("k")
        assert pa.table(grouped.collect()).to_pydict() == {"k": [1, 2, 3]}
        empty = q.filter(qe.lit(False)).sort("x").collect()
        assert empty.num_rows == 0
        assert empty.schema == q.schema
        assert pa.table(q.sort("x").sort(qe.SortKey("x", descending=True)).collect()).column("x").to_pylist() == [4, 3, 2, 1]


def test_sort_validates_before_pulling_and_zero_limit_skips_source():
    pulls = []
    schema = pa.schema([("x", pa.int64())])

    def batches():
        pulls.append(True)
        yield pa.record_batch([[3, 1]], schema=schema)

    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches()))
        for keys, error in [
            ((), ValueError), (("missing",), ValueError), ((qe.SortKey("missing"),), ValueError),
            ((1,), TypeError), ((qe.col("x"),), TypeError), ((["x"],), TypeError),
        ]:
            with pytest.raises(error):
                q.sort(*keys)
        assert q.sort("x").limit(0).collect().num_rows == 0
        assert pulls == []
        assert pa.table(q.sort("x").collect()).column("x").to_pylist() == [1, 3]


def test_sort_budget_failure_drains_and_can_retry():
    with make_runtime(cpu_threads=1, memory_limit="16 MiB") as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"x": range(10000)})).sort(qe.SortKey("x", descending=True))
        with pytest.raises(qe.ResourceLimitError):
            q.collect(memory_limit="64 KiB", max_contexts=1)
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert pa.table(q.limit(2).collect(memory_limit="4 MiB")).column("x").to_pylist() == [9999, 9998]


def test_retained_sorted_stream_larger_than_admission_limit():
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="32 MiB") as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.table({"x": range(99999, -1, -1)})).sort("x").select(
            *[(qe.col("x") + i).alias(f"v{i}") for i in range(64)])
        with q.stream(memory_limit="32 MiB", max_contexts=1) as stream:
            retained = list(stream)
        assert sum(batch.num_rows for batch in retained) == 100000
        assert runtime.stats()["held_bytes"] > 32 * 1024**2
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
    result = pa.Table.from_batches([pa.record_batch(batch) for batch in retained])
    assert result.column("v0").to_pylist() == list(range(100000))
    assert result.column("v63")[-1].as_py() == 100062


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_sort_parquet_narrow_decimals_and_sink(tmp_path):
    import pyarrow.parquet as pq

    source, destination = tmp_path / "input.parquet", tmp_path / "sorted.parquet"
    data = pa.table({"amount": pa.array([Decimal("3.25"), None, Decimal("-2.50"),
        Decimal("1.00")], pa.decimal128(9, 2)), "id": [0, 1, 2, 3]})
    pq.write_table(data, source, use_dictionary=False, compression="zstd", store_decimal_as_integer=True)
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.scan_parquet(source).sort("amount")
        assert pa.table(q.collect()).column("id").to_pylist() == [2, 3, 0, 1]
        q.write_parquet(destination)
    assert pq.read_table(destination).to_pydict() == {
        "amount": [Decimal("-2.50"), Decimal("1.00"), Decimal("3.25"), None], "id": [2, 3, 0, 1]}


def test_sort_does_not_publish_partial_results_before_source_error():
    schema = pa.schema([("x", pa.int64())])

    def batches():
        yield pa.record_batch([[3, 1]], schema=schema)
        raise ValueError("sort input failed")

    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches())).sort("x")
        with q.stream() as stream:
            reader = pa.RecordBatchReader.from_stream(stream)
            with pytest.raises(pa.ArrowInvalid, match="sort input failed"):
                reader.read_next_batch()
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_sort_stable_ties_across_runs_and_partial_merge_quanta():
    count = 70001
    keys = [None if i % 11 == 0 else i % 5 for i in range(count)]
    batch = pa.record_batch({"key": pa.array(keys, pa.int64()), "id": range(count)})
    batches = [batch.slice(0, 30001), batch.slice(30001)]
    expected = sorted(range(count), key=lambda i: (keys[i] is None, keys[i] or 0))
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches(batches)).sort("key")
        assert pa.table(query.collect()).column("id").to_pylist() == expected


@pytest.mark.parametrize("cardinality", [11, 301])
def test_compound_string_order_with_ties_and_late_keys(cardinality):
    size = 5001
    values = ["", "a", "a\0", "a\0b", "á", None] + [f"type-{i}" for i in range(cardinality)]
    keys = [(i % 4, values[(i // 4) % len(values)], i % 3) for i in range(size)]
    source = pa.table(dict(zip(("x", "s", "z"), zip(*keys)), ordinal=range(size)))
    expected = sorted(range(size), key=lambda i: (-keys[i][0], keys[i][1] is not None,
                                                  keys[i][1] or "", -keys[i][2]))
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches(source.to_batches(max_chunksize=1001)))
        result = pa.table(query.sort(qe.SortKey("x", descending=True, nulls_first=True), qe.SortKey("s", nulls_first=True), qe.SortKey("z", descending=True, nulls_first=True)).collect())
        assert result["ordinal"].to_pylist() == expected


@pytest.mark.parametrize("descending", [False, True])
@pytest.mark.parametrize("first", [False, True])
def test_topk_stable_cutoff_and_budget(descending, first):
    keys = [None if i % 11 == 0 else (i % 13) - 6 for i in range(8193)]
    data = pa.table({"k": keys, "row": range(len(keys))})
    data = pa.Table.from_batches(data.slice(1).to_batches(max_chunksize=251))
    expected = sorted(range(1, len(keys)), key=lambda i: (
        (keys[i] is not None) if first else (keys[i] is None),
        -(keys[i] or 0) if descending else (keys[i] or 0)))
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        def query():
            return session.from_arrow(data).sort(qe.SortKey("k", descending=descending, nulls_first=first))
        for k in (0, 23, 2048, 2049, len(keys)):
            assert pa.table(query().limit(k).collect())["row"].to_pylist() == expected[:k]
        with pytest.raises(qe.ResourceLimitError):
            query().limit(2048).collect(memory_limit="32 KiB")
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


def test_topk_above_one_run_fits_working_budget():
    # The full row index alone would need 2 MiB.
    data = pa.record_batch({"k": range(131072)})
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(data).sort(qe.SortKey("k", descending=True))
        result = pa.table(q.limit(2049).collect(memory_limit="1 MiB", max_contexts=1))
        assert result["k"].to_pylist() == list(range(131071, 129022, -1))


@pytest.mark.parametrize("workers", [1, 8])
def test_external_sort_stable_multipass_and_cleanup(tmp_path, workers):
    # A large single source batch also exercises partitioning the incoming row index.
    n = 600_000
    ids = pa.array(range(n))
    table = pa.table({"key": pa.array([i % 17 for i in range(n)]), "id": ids})
    with qe.Runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        with pytest.raises(qe.ResourceLimitError):
            next(session.from_arrow(table).sort("key").stream(memory_limit="4 MiB"))
    directory = tmp_path / "runs"
    with qe.Runtime(cpu_threads=workers, spill_directory=directory) as runtime, qe.Session(runtime) as session:
        stream = session.from_arrow(table).sort("key").stream(memory_limit="4 MiB", profile=True)
        result = pa.table(stream)
        profile = stream.profile
        op = next(o for o in profile.operators if o["name"] == "Sort")
        assert op["spill_bytes_written"] == profile.total_spilled_bytes == runtime.stats()["total_spilled_bytes"]
        assert op["spill_bytes_read"] > 0 and op["spill_ns"] > 0
        assert profile.peak_spilled_bytes == runtime.stats()["peak_spilled_bytes"]
        assert result.equals(table.sort_by([("key", "ascending"), ("id", "ascending")]))
        stats = runtime.stats()
        assert stats["peak_working_bytes"] <= 4 * 1024**2
        assert stats["total_spilled_bytes"] > stats["peak_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert list(directory.iterdir()) == []


def test_external_sort_quota_and_invalid_directory(tmp_path):
    path = tmp_path / "regular-file"
    path.touch()
    with pytest.raises((ValueError, OSError), match="spill"):
        qe.Runtime(spill_directory=path)
    with qe.Runtime(spill_directory=tmp_path, max_spill_bytes="1 KiB") as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.table({"x": range(400_000)})).sort("x")
        with pytest.raises(qe.ResourceLimitError, match="spill"):
            next(q.stream(memory_limit="8 MiB"))
        assert runtime.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == [path]


def test_spilled_limit_preserves_every_supported_type(tmp_path):
    from datetime import UTC, datetime

    repeats = 1024
    values = {
        "bool": ([True, False, None], pa.bool_()),
        "int8": ([-128, 1, None], pa.int8()),
        "int16": ([-32768, 1, None], pa.int16()),
        "uint8": ([255, 1, None], pa.uint8()),
        "uint16": ([65535, 1, None], pa.uint16()),
        "uint32": ([2**32-1, 1, None], pa.uint32()),
        "uint64": ([2**64-1, 1, None], pa.uint64()),
        "i32": ([3, -4, None], pa.int32()),
        "i64": ([2**50, -7, None], pa.int64()),
        "float": ([3.5, -0.0, None], pa.float32()),
        "double": ([float("nan"), -0.0, None], pa.float64()),
        "date": ([date(2000, 1, 1), date(1999, 1, 2), None], pa.date32()),
        "ts": ([datetime(2020, 1, 1), datetime(1980, 1, 1), None], pa.timestamp("us")),
        "utc": ([datetime(2020, 1, 1, tzinfo=UTC), datetime(1980, 1, 1, tzinfo=UTC), None],
                pa.timestamp("us", tz="UTC")),
        "decimal": ([Decimal("1.23"), Decimal("-4.56"), None], pa.decimal128(25, 2)),
        "text": (["å\x00x", "", None], pa.string()),
        "binary": ([b"\x00\xff", b"", None], pa.binary()),
    }
    batch = pa.record_batch({k: pa.array(v * repeats, t) for k, (v, t) in values.items()}).slice(1)
    table = pa.Table.from_batches([batch] * 64).append_column("ordinal", pa.array(range(batch.num_rows * 64)))

    def result(directory, limit):
        with qe.Runtime(spill_directory=directory) as runtime, qe.Session(runtime) as session:
            q = session.from_arrow(table).sort(qe.SortKey("double", descending=True, nulls_first=True), qe.SortKey("float", nulls_first=True), qe.SortKey("binary", nulls_first=True), qe.SortKey("utc", descending=True, nulls_first=True)).limit(100_000)
            out = pa.table(q.stream(memory_limit=limit)).combine_chunks()
            # Compare the bits of NaNs and signed zeros using their integer view.
            index = out.schema.get_field_index("double")
            out = out.set_column(index, "double", out.column(index).chunk(0).view(pa.int64()))
            return out, runtime.stats()

    reference, _ = result(None, "128 MiB")
    actual, stats = result(tmp_path, "8 MiB")
    assert actual.equals(reference)
    assert stats["total_spilled_bytes"] > 0
    assert stats["spilled_bytes"] == 0
    assert list(tmp_path.iterdir()) == []


def test_cancel_during_external_merge(tmp_path):
    with qe.Runtime(spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.table({"x": range(400_000)})).sort(qe.SortKey("x", descending=True))
        with q.stream(memory_limit="8 MiB") as stream:
            assert next(stream).num_rows > 0
            assert runtime.stats()["spilled_bytes"] > 0
            session.cancel()
        assert runtime.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


def test_cancel_during_run_generation(tmp_path):
    import threading

    entered, release = threading.Event(), threading.Event()
    batch = pa.record_batch({"x": range(4096)})
    with qe.Runtime(spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        def batches():
            # On a busy machine many batches are read before the first spill counts. So this has no last batch until then.
            while not runtime.stats()["spilled_bytes"]:
                yield batch
            entered.set()
            assert release.wait(10)

        source = pa.RecordBatchReader.from_batches(batch.schema, batches())
        with session.from_arrow(source).sort("x").stream(memory_limit="8 MiB") as stream:
            try:
                assert entered.wait(10)
                session.cancel()
            finally:
                release.set()
            with pytest.raises(qe.CancelledError):
                next(stream)
        assert runtime.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


def test_external_sort_large_imported_binary_rows(tmp_path):
    # Imported buffers are outside the working budget; the row index alone fits.
    keys = list(reversed(range(10)))
    values = [bytes([key]) * 2**20 for key in keys]
    table = pa.table({"key": keys, "payload": values})
    with qe.Runtime(spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(table).sort("key").stream(memory_limit="8 MiB"))
        assert result.equals(table.take(list(reversed(range(10)))))
        assert runtime.stats()["peak_working_bytes"] <= 8 * 2**20
        assert runtime.stats()["spilled_bytes"] == 0


@pytest.mark.parametrize("workers", [1, 8])
@pytest.mark.parametrize("with_price", [False, True])
def test_external_sort_mixed_keys_across_runs(tmp_path, workers, with_price):
    n = 180_000
    text = ["", "é", "é\x00", None]
    prices = [Decimal("0.02"), None, Decimal("-9.11")]
    table = pa.table({
        "text": [text[i % 4] for i in range(n)],
        "price": pa.array([prices[i % 3] for i in range(n)], pa.decimal128(20, 2)),
        "id": range(n),
    })
    expected = sorted(range(n), key=lambda i: (
        text[i % 4] is not None, text[i % 4] or "",
        (prices[i % 3] is not None, -(prices[i % 3] or 0)) if with_price else ()))
    with qe.Runtime(cpu_threads=workers, spill_directory=tmp_path) as rt, qe.Session(rt) as session:
        source = session.from_arrow(table)
        query = (source.sort(qe.SortKey("text", nulls_first=True), qe.SortKey("price", descending=True, nulls_first=True))
                 if with_price else source.sort(qe.SortKey("text", nulls_first=True)))
        actual = pa.table(query.stream(memory_limit="1 MiB"))
        assert actual.equals(table.take(expected))
        assert rt.stats()["total_spilled_bytes"] > rt.stats()["peak_spilled_bytes"] > 0
        assert rt.stats()["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("rows,offset", [(100, 500), (32, 2016), (32, 2017),
                                          (100, 8192), ((1 << 64) - 1, 8188)])
def test_stable_sort_with_offset(rows, offset):
    keys = [None if i % 8 == 0 else i % 5 for i in range(8193)]
    table = pa.table({"k": keys, "id": range(len(keys))})
    expected = sorted(range(len(keys)), key=lambda i: (keys[i] is not None, -(keys[i] or 0)))
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        ordered = session.from_arrow(table.to_reader(max_chunksize=221)).sort(
            qe.SortKey("k", descending=True, nulls_first=True))
        assert pa.table(ordered.limit(rows, offset).stream())["id"].to_pylist() == expected[offset:offset+rows]


def test_offset_heap_fits_budget_that_cannot_hold_full_index():
    data = pa.record_batch({"k": range(131072)})
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        ordered = session.from_arrow(data).sort(qe.SortKey("k", descending=True))
        result = pa.table(ordered.limit(100, 500).collect(memory_limit="1 MiB"))
        assert result["k"].to_pylist() == list(range(130571, 130471, -1))
        with pytest.raises(qe.ResourceLimitError):
            ordered.collect(memory_limit="1 MiB")


@pytest.mark.parametrize("rows,offset", [(1300, 32), (128, 1900)])
def test_offset_applies_after_merging_spilled_topk_runs(tmp_path, rows, offset):
    # A 128 KiB grant admits at most 1024 indexed rows per run. Feed small
    # batches so a run ends before the larger offset. Ties cross run boundaries.
    n = 32768
    keys = [(i * 19) % 31 for i in range(n)]
    table = pa.table({"key": keys, "id": range(n)})
    expected = sorted(range(n), key=keys.__getitem__)[offset:offset + rows]
    with qe.Runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as session:
        query = session.from_arrow(table.to_reader(max_chunksize=128)).sort("key").limit(rows, offset)
        actual = pa.table(query.stream(memory_limit="128 KiB"))
        assert actual["id"].to_pylist() == expected
        assert rt.stats()["total_spilled_bytes"] > rt.stats()["peak_spilled_bytes"] > 0
        assert rt.stats()["spilled_bytes"] == 0


def _reference_order(columns, keys):
    """Row numbers in key order: nulls as placed, NaN largest, -0.0 equal to 0.0, ties in source order."""
    import math

    order = list(range(len(columns["id"])))
    # Stable passes from the last key to the first. A reversed pass keeps ties in order too.
    for name, descending, nulls_first in reversed(keys):
        values = columns[name]
        null_rank = 0 if nulls_first != descending else 2

        def rank(row):
            value = values[row]
            if value is None:
                return (null_rank,)
            if isinstance(value, float):
                return (1, math.isnan(value), 0.0 if math.isnan(value) else value)
            return (1, value)

        order.sort(key=rank, reverse=descending)
    return order


@functools.cache
def _sort_fixture(rows):
    import random
    import struct

    rng = random.Random(20260112)
    some = lambda make, nulls=10: [None if nulls and rng.randrange(nulls) == 0 else make() for _ in range(rows)]
    stems = ["", "a", "a\x00", "abcdefg", "abcdefgh", "abcdefg\x00", "shared prefix that is long ", "ü"]
    text = lambda: rng.choice(stems) + "".join(rng.choice("ab\x00é") for _ in range(rng.randrange(4)))
    # Every NaN is one value, whatever its sign and payload bits.
    other_nans = [struct.unpack("d", struct.pack("Q", bits))[0] for bits in (0xFFF8000000000001, 0x7FF8000000000123)]
    floats = [0.0, -0.0, float("nan"), float("inf"), float("-inf"), 5e-324, -5e-324, 1.5, -1.5] + other_nans
    columns = {
        "id": list(range(rows)),
        "wide": some(lambda: rng.getrandbits(64) - 2**63),
        "unsigned": some(lambda: rng.getrandbits(64)),
        "narrow": some(lambda: rng.randrange(-3, 4), nulls=0),
        "real": some(lambda: rng.choice(floats) if rng.randrange(3) else rng.uniform(-9, 9)),
        "single": some(lambda: struct.unpack("f", struct.pack("f", rng.choice(floats[:5] + [rng.uniform(-9, 9)])))[0]),
        "text": some(text),
        "large_text": some(text, nulls=0),
        "bytes": some(lambda: text().encode()),
        "money": some(lambda: Decimal(rng.randrange(-10**30, 10**30)).scaleb(-2)),
        "small_money": some(lambda: Decimal(rng.randrange(-500, 500)).scaleb(-2)),
        "day": some(lambda: date.fromordinal(730000 + rng.randrange(-400, 400))),
        "flag": some(lambda: rng.random() < 0.5),
    }
    types = {"id": pa.int64(), "wide": pa.int64(), "unsigned": pa.uint64(), "narrow": pa.int32(),
             "real": pa.float64(), "single": pa.float32(), "text": pa.string(), "large_text": pa.large_string(),
             "bytes": pa.binary(), "money": pa.decimal128(38, 2), "small_money": pa.decimal128(9, 2),
             "day": pa.date32(), "flag": pa.bool_()}
    arrays = {name: pa.array(values, types[name]) for name, values in columns.items()}
    # Nulls that hide different stored values must still tie.
    stored = [rng.randrange(-5, 5) for _ in range(rows)]
    valid = [rng.randrange(3) != 0 for _ in range(rows)]
    bitmap = bytearray((rows + 7) // 8)
    for row, keep in enumerate(valid):
        bitmap[row // 8] |= keep << (row % 8)
    arrays["masked"] = pa.Array.from_buffers(pa.int64(), rows, [pa.py_buffer(bytes(bitmap)), pa.array(stored, pa.int64()).buffers()[1]])
    columns["masked"] = [value if keep else None for value, keep in zip(stored, valid)]
    return columns, pa.table(arrays)


@functools.cache
def _integer_key_fixture(rows):
    import datetime
    import random

    rng = random.Random(20261209)

    def some(values, nulls=8):
        # A few values each, so rows tie on one key and the next key decides.
        return [None if nulls and rng.randrange(nulls) == 0 else rng.choice(values) for _ in range(rows)]
    spread = lambda low, high, count=20: [low, high] + [rng.randrange(low, high + 1) for _ in range(count)]
    columns = {
        "id": list(range(rows)),
        # 40 and 24 bits fill a word exactly. With a null flag the pair is one bit too wide.
        "bits40": some(spread(0, 2**40 - 1), nulls=0),
        "bits24": some(spread(-2**23, 2**23 - 1), nulls=0),
        "bits24_nulls": some(spread(-2**23, 2**23 - 1)),
        "tiny": some(spread(-3, 3)),
        "day": some([date.fromordinal(730000 + n) for n in spread(-400, 400)]),
        "flag": some([False, True]),
        "stamp": some([datetime.datetime(1970, 1, 1) + datetime.timedelta(microseconds=n) for n in spread(0, 2**50)], nulls=0),
        # Values on both sides of the sign bit, and the whole range of 64 bits.
        "unsigned": some(spread(2**63 - 1000, 2**63 + 1000)),
        "extremes": some(spread(-2**63, 2**63 - 1)),
        "constant": [7] * rows,
        "all_null": [None] * rows,
        "money": some([Decimal(n).scaleb(-2) for n in spread(-500, 500)]),
        "text": some(["", "a", "ab", "b"]),
    }
    types = {"id": pa.int64(), "bits40": pa.int64(), "bits24": pa.int32(), "bits24_nulls": pa.int32(), "tiny": pa.int8(),
             "day": pa.date32(), "flag": pa.bool_(), "stamp": pa.timestamp("us"), "unsigned": pa.uint64(),
             "extremes": pa.int64(), "constant": pa.int32(), "all_null": pa.int32(), "money": pa.decimal128(9, 2),
             "text": pa.string()}
    arrays = {name: pa.array(values, types[name]) for name, values in columns.items()}
    # Nulls that hide different stored values must still tie.
    stored = [rng.randrange(-5, 5) for _ in range(rows)]
    valid = [rng.randrange(3) != 0 for _ in range(rows)]
    bitmap = bytearray((rows + 7) // 8)
    for row, keep in enumerate(valid):
        bitmap[row // 8] |= keep << (row % 8)
    arrays["masked"] = pa.Array.from_buffers(pa.int64(), rows, [pa.py_buffer(bytes(bitmap)), pa.array(stored, pa.int64()).buffers()[1]])
    columns["masked"] = [value if keep else None for value, keep in zip(stored, valid)]
    return columns, pa.table(arrays)


def test_sort_by_several_integer_keys_matches_a_stable_comparison_sort():
    import itertools
    import random

    # Fewer rows than the counting sort for keys of few values takes, so every order here is the key sort's.
    rows = 2000
    columns, table = _integer_key_fixture(rows)
    batches = pa.Table.from_batches([b for at in range(0, rows, 331) for b in table.slice(at, 331).to_batches()])
    rng = random.Random(5)
    names = [name for name in columns if name != "id"]
    placed = lambda name: (name, rng.random() < 0.5, rng.random() < 0.5)
    orders = [[placed(a), placed(b)] for a, b in itertools.permutations(names, 2)]
    orders += [[placed(name) for name in rng.sample(names, rng.randrange(3, 7))] for _ in range(40)]
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", batches)
        for keys in orders:
            order = ", ".join(f"{name} {'DESC' if descending else 'ASC'} NULLS {'FIRST' if first else 'LAST'}"
                              for name, descending, first in keys)
            result = pa.table(session.sql(f"SELECT id FROM t ORDER BY {order}").collect())
            assert result.column("id").to_pylist() == _reference_order(columns, keys), keys


@pytest.mark.parametrize("workers", [1, 4])
def test_sort_matches_a_stable_comparison_sort_for_every_key_type(workers):
    # 70,000 rows take more than one step of the key sort, in batches that end mid-run.
    import random

    rows = 70_000
    columns, table = _sort_fixture(rows)
    batches = pa.Table.from_batches([b for at in range(0, rows, 9973) for b in table.slice(at, 9973).to_batches()])
    rng = random.Random(7)
    names = [name for name in columns if name != "id"]
    orders = [[(name, bool(i & 1), bool(i & 2))] for i, name in enumerate(names)]
    orders += [[(name, rng.random() < 0.5, rng.random() < 0.5) for name in rng.sample(names, rng.randrange(2, 5))]
               for _ in range(12)]
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        session.register("t", batches)
        for keys in orders:
            order = ", ".join(f"{name} {'DESC' if descending else 'ASC'} NULLS {'FIRST' if first else 'LAST'}"
                              for name, descending, first in keys)
            result = pa.table(session.sql(f"SELECT id FROM t ORDER BY {order}").collect())
            expected = _reference_order(columns, keys)
            assert result.column("id").to_pylist() == expected, keys
        # The other columns travel with their rows, nulls included.
        carried = pa.table(session.sql(f"SELECT narrow, wide, small_money, money, text FROM t ORDER BY {order}").collect())
        for name in carried.column_names:
            assert carried.column(name).to_pylist() == [columns[name][row] for row in expected], name


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_sorted_rows_keep_decimals_stored_in_fewer_bytes(tmp_path):
    import random
    import pyarrow.parquet as pq

    rng = random.Random(11)
    rows = 6000

    def decimals(digits, scale):
        # Negative values need their sign carried into the wider value.
        return pa.array([None if rng.random() < 0.1 else Decimal(rng.randrange(-10**digits + 1, 10**digits)).scaleb(-scale)
                         for _ in range(rows)], pa.decimal128(digits, scale))
    ids = list(range(2 * rows))
    rng.shuffle(ids)
    tables = [pa.table({"id": ids[i * rows:(i + 1) * rows], "small": decimals(9, 2), "medium": decimals(18, 4),
                        "large": decimals(38, 6)}) for i in range(2)]
    # A Parquet scan keeps the first two columns in 4 and 8 bytes, and a table in memory keeps every
    # decimal in 16. Sorted together by a shuffled id, one output batch takes rows of both.
    path = tmp_path / "scanned.parquet"
    pq.write_table(tables[0], path, use_dictionary=False, store_decimal_as_integer=True)
    expected = pa.concat_tables(tables).sort_by("id")
    both = "(SELECT id, small, medium, large FROM scanned UNION ALL SELECT id, small, medium, large FROM held)"
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("scanned", str(path))
        session.register("held", tables[1])
        actual = pa.table(session.sql(f"SELECT * FROM {both} t ORDER BY id").collect())
        assert actual.to_pydict() == expected.to_pydict()
        # The same rows through an operator that reads the sorted batches.
        ranked = pa.table(session.sql(f"SELECT *, row_number() OVER (ORDER BY id) AS n FROM {both} t").collect())
        ranked = ranked.sort_by("id")
        assert ranked.drop(["n"]).to_pydict() == expected.to_pydict()
        assert ranked["n"].to_pylist() == list(range(1, 2 * rows + 1))
        # The scan alone, where every batch stores the column narrow.
        alone = pa.table(session.sql("SELECT * FROM scanned ORDER BY id").collect())
        assert alone.to_pydict() == tables[0].sort_by("id").to_pydict()


@pytest.mark.parametrize("mode", ["collect", "stream"])
def test_parallel_sort_materialize_strings_and_nulls(mode):
    import random

    rng = random.Random(20260401)
    rows = 100_000  # Spans 4 output chunks of 32,768 rows.
    keys = [None if i % 19 == 0 else rng.randrange(-500, 500) for i in range(rows)]
    stems = ["", "x", "a\x00b", "prefix-é-", "z" * 200]
    texts = [None if i % 13 == 0 else stems[i % len(stems)] + str(i % 97) for i in range(rows)]
    large_texts = [None if i % 11 == 0 else stems[(i + 2) % len(stems)] + str(i % 53) for i in range(rows)]
    bins = [None if t is None else t.encode("utf-8") for t in texts]
    table = pa.table({
        "k": pa.array(keys, pa.int64()),
        "id": pa.array(range(rows), pa.int64()),
        "s": pa.array(texts, pa.string()),
        "ls": pa.array(large_texts, pa.large_string()),
        "b": pa.array(bins, pa.binary()),
    })
    # Slice and split into multiple uneven batches to exercise non-zero column offsets.
    sliced = table.slice(7)
    batches = pa.Table.from_batches(
        [b for at in range(0, len(sliced), 7919) for b in sliced.slice(at, 7919).to_batches()]
    )
    expected = sliced.sort_by([("k", "ascending"), ("id", "ascending")])
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        q = session.from_arrow(batches).sort("k")
        if mode == "collect":
            actual = pa.table(q.collect())
        else:
            actual = pa.table(q.stream())
        assert actual.equals(expected)
        assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_parallel_sort_narrow_decimals_internal_and_public(tmp_path):
    import random
    import pyarrow.parquet as pq

    rng = random.Random(20260402)
    rows = 100_000
    groups = [rng.randrange(0, 2000) for _ in range(rows)]
    keys = [rng.randrange(-10000, 10000) for _ in range(rows)]
    d4 = pa.array(
        [None if i % 17 == 0 else Decimal(rng.randrange(-50000, 50000)).scaleb(-2) for i in range(rows)],
        pa.decimal128(9, 2),
    )
    d8 = pa.array(
        [None if i % 23 == 0 else Decimal(rng.randrange(-10**11, 10**11)).scaleb(-2) for i in range(rows)],
        pa.decimal128(15, 2),
    )
    d16 = pa.array(
        [None if i % 29 == 0 else Decimal(rng.randrange(-10**25, 10**25)).scaleb(-4) for i in range(rows)],
        pa.decimal128(30, 4),
    )
    tbl = pa.table({"id": pa.array(range(rows), pa.int64()), "g": pa.array(groups, pa.int32()),
                    "k": pa.array(keys, pa.int32()), "d4": d4, "d8": d8, "d16": d16})
    path = tmp_path / "decimals.parquet"
    pq.write_table(tbl, path, row_group_size=25000, use_dictionary=False, store_decimal_as_integer=True)

    expected_sorted = tbl.sort_by([("k", "ascending"), ("id", "ascending")])
    # Compute reference group sums for window check.
    sum_d4: dict[int, Decimal | None] = {}
    sum_d8: dict[int, Decimal | None] = {}
    for g, v4, v8 in zip(groups, d4.to_pylist(), d8.to_pylist()):
        if v4 is not None:
            sum_d4[g] = v4 if g not in sum_d4 or sum_d4[g] is None else sum_d4[g] + v4
        elif g not in sum_d4:
            sum_d4[g] = None
        if v8 is not None:
            sum_d8[g] = v8 if g not in sum_d8 or sum_d8[g] is None else sum_d8[g] + v8
        elif g not in sum_d8:
            sum_d8[g] = None

    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("p", str(path))
        # 1. Public collect and stream must canonicalize decimals cleanly across multiple chunks.
        pub_collect = pa.table(session.sql("SELECT id, g, k, d4, d8, d16 FROM p ORDER BY k, id").collect())
        assert pub_collect.equals(expected_sorted)
        pub_stream = pa.table(session.sql("SELECT id, g, k, d4, d8, d16 FROM p ORDER BY k, id").stream())
        assert pub_stream.equals(expected_sorted)

        # 2. Internal Sort -> Window -> canonical projection preserves exact sums and values.
        win = pa.table(session.sql(
            "SELECT id, g, d4, d8, sum(d4) OVER (PARTITION BY g) AS s4, "
            "sum(d8) OVER (PARTITION BY g) AS s8 FROM p"
        ).collect()).sort_by("id")
        assert win["d4"].equals(tbl["d4"])
        assert win["d8"].equals(tbl["d8"])
        assert win["s4"].to_pylist() == [sum_d4[g] for g in groups]
        assert win["s8"].to_pylist() == [sum_d8[g] for g in groups]

        # 3. Internal Sort -> ParquetWrite round-trip preserves exact narrow decimals.
        out_path = tmp_path / "sorted.parquet"
        session.sql("SELECT id, g, k, d4, d8, d16 FROM p ORDER BY k, id").write_parquet(str(out_path))
        roundtrip = pq.read_table(out_path)
        assert roundtrip.equals(expected_sorted)
        assert rt.stats()["working_live_bytes"] == 0
