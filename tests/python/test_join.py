"""Hash join contracts through the Arrow and query APIs."""
import sys

import pyarrow as pa
import pyarrow.compute
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize(("how", "expected"), [
    ("inner", [(10, 11), (10, 12), (40, 11), (40, 12)]),
    ("left", [(10, 11), (10, 12), (20, None), (30, None), (40, 11), (40, 12)]),
    ("semi", [(10,), (40,)]), ("anti", [(20,), (30,)]),
])
def test_composite_join(workers, how, expected):
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.record_batch({"k": [1, 1, None, 1], "b": [True, False, True, True],
                                                  "v": [10, 20, 30, 40]}))
        # Rows with NULL match nothing. There are so many that the join runs on several threads.
        more = 100_000
        right = session.from_arrow(pa.record_batch({"id": [1, None, 1] + [None] * more, "b": [True] * (3 + more),
                                                   "v": [11, 13, 12] + [0] * more}))
        result = pa.table(left.join(right, left_on=["k", "b"], right_on=["id", "b"], how=how).collect())
        names = ["v", "v_right"] if how in ("inner", "left") else ["v"]
        assert sorted(zip(*(result[name].to_pylist() for name in names))) == expected


@pytest.mark.parametrize("how", ["inner", "left", "semi", "anti", "cross"])
def test_empty_inputs(how):
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        full = session.from_arrow(pa.record_batch({"k": [1, 2]}))
        empty = full.filter(qe.lit(False))
        on = None if how == "cross" else "k"
        assert empty.join(full, on=on, how=how).collect().num_rows == 0
        result = pa.table(full.join(empty, on=on, how=how).collect())
        assert result.num_rows == (2 if how in ("left", "anti") else 0)
        if how == "left":
            assert result["k_right"].to_pylist() == [None, None]


@pytest.mark.parametrize(("how", "left_rows", "right_rows"), [
    ("inner", [0, 0, 1], [1, 2, 0]),
    ("left", [0, 0, 1, 2], [1, 2, 0, None]),
    ("semi", [0, 1], None),
    ("anti", [2], None),
    ("cross", [0, 0, 0, 1, 1, 1, 2, 2, 2], [0, 1, 2] * 3),
])
def test_sliced_utf8_join_payloads(how, left_rows, right_rows):
    left = pa.table({"k": [99, 1, 2, 3], "label": ["skip", "é", None, ""]}).slice(1)
    right = pa.Table.from_batches([
        pa.record_batch({"id": [99, 2, 1], "name": ["skip", "", None]}).slice(1),
        pa.record_batch({"id": [99, 1], "name": ["skip", "雪"]}).slice(1),
    ])
    keys = {} if how == "cross" else {"left_on": "k", "right_on": "id"}
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(left).join(session.from_arrow(right), how=how, **keys)
        result = pa.table(query.collect())

    expected = left.take(left_rows)
    if right_rows is not None:
        matched = right.take(pa.array(right_rows, type=pa.int64()))
        for name in matched.column_names:
            expected = expected.append_column(name, matched[name])
    assert result.equals(expected)


def test_utf8_gather_repeats_build_rows_in_probe_order():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.record_batch({"k": [2, 1, 2]}))
        right = session.from_arrow(pa.record_batch({"k": [1, 2], "label": ["", "雪"]}))
        result = pa.table(left.join(right, "k").collect())
    assert result["label"].to_pylist() == ["雪", "", "雪"]


@pytest.mark.parametrize("large_build", [False, True])
def test_gather_sliced_build_payloads_across_row_pages(large_build):
    from decimal import Decimal

    schema = pa.schema([
        pa.field("k", pa.int32(), nullable=False), pa.field("n", pa.int8(), nullable=False),
        ("d", pa.decimal128(26, 2)), ("f", pa.float32()), ("s", pa.string()), ("b", pa.bool_()),
    ])
    batches = []
    start = 0
    for length in (63, 2, 1, 61, 2, 68):
        ids = range(start - 1, start + length)
        columns = [
            list(ids), [i % 100 for i in ids],
            [None if i % 7 == 0 else Decimal(10**21 + i).scaleb(-2) for i in ids],
            [None if i % 5 == 0 else i / 4 for i in ids],
            [None if i % 3 == 0 else f"雪{i}" for i in ids],
            [None if i % 4 == 0 else bool(i & 1) for i in ids],
        ]
        batches.append(pa.record_batch(columns, schema=schema).slice(1))
        start += length
    if large_build:
        padding = pa.record_batch([
            pa.repeat(pa.scalar(value, field.type), 65536)
            for field, value in zip(schema, [-1, 0, None, None, None, None])
        ], schema=schema)
        batches.extend([padding] * 16)
    build = pa.Table.from_batches(batches)
    ids = [128, 0, 127, 64, 63, 196, 65, 66, 126, 64, 400]
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        probe = session.from_arrow(pa.table({"key": pa.array(ids, pa.int32())}))
        result = pa.table(probe.join(session.from_arrow(build), left_on="key", right_on="k",
                                     how="left").collect())
    expected = build.take(pa.array(ids[:-1] + [None]))
    for name in build.column_names:
        assert result.schema.field(name).nullable
        assert result[name].equals(expected[name])


def test_q21_residual_and_downstream_stages():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        orders = session.from_arrow(pa.record_batch({"k": [1, 2, 3], "supplier": [10, 20, 30]}))
        lines = session.from_arrow(pa.record_batch({"k": [1, 1, 2, 3], "supplier": [10, 11, 20, None]}))
        other = qe.col("supplier") != qe.col("supplier_right")
        assert pa.table(orders.join(lines, "k", how="anti", filter=other).collect())["k"].to_pylist() == [2, 3]
        semi = orders.join(lines, "k", how="semi", filter=other)
        query = semi.join(lines, "k").filter(qe.col("supplier_right") > 9).group_by("k").agg(
            qe.count_rows().alias("n")).sort("n").limit(1)
        assert pa.table(query.collect()).to_pydict() == {"k": [1], "n": [2]}


def test_bind_before_pull_and_suffix_collisions():
    schema = pa.schema([("k", pa.int64()), ("b", pa.bool_())])
    calls = []

    def batches():
        calls.append(1)
        yield pa.record_batch([[1], [True]], schema=schema)

    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session, qe.Session(runtime) as other:
        left = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches()))
        right = session.from_arrow(pa.record_batch([[1], [True]], schema=schema))
        for kwargs in [{}, {"on": "missing"}, {"on": "k", "how": "cross"},
                       {"on": "k", "left_on": "k"}, {"left_on": ["k", "b"], "right_on": "k"},
                       {"left_on": "k", "right_on": "b"}, {"on": "k", "suffix": ""},
                       {"on": "k", "how": "unknown"}, {"on": "k", "filter": qe.col("missing")}]:
            with pytest.raises(ValueError):
                left.join(right, **kwargs)
        with pytest.raises(ValueError):
            left.join(other.from_arrow(pa.record_batch({"k": [1]})), "k")
        with pytest.raises(TypeError):
            left.join(right, "k", filter=qe.col("k"))
        assert left.join(right, "k").limit(0).collect().num_rows == 0
        assert calls == []
        assert left.join(right, "k", how="semi", suffix="").collect().num_rows == 1


@pytest.mark.parametrize("finish", ["all", "close", "cancel"])
def test_stream_large_cartesian_product(finish):
    batch = pa.record_batch({"k": range(512)})
    with make_runtime(cpu_threads=4, memory_limit="2 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="2 MiB") as session:
            left = session.from_arrow(batch)
            query = left.join(left, how="cross")
            with query.stream() as stream:
                first = next(stream)
                if finish == "cancel":
                    session.cancel()
                    with pytest.raises(qe.CancelledError):
                        next(stream)
                elif finish == "all":
                    retained = [first, *stream]
                    assert all(b.num_rows <= 32768 for b in retained)
                    assert sum(b.num_rows for b in retained) == 512**2
                    assert runtime.stats()["held_bytes"] > 2 * 1024**2
            assert runtime.stats()["active_reserved_bytes"] == 0
            assert runtime.stats()["working_live_bytes"] == 0
            assert pa.record_batch(first)["k_right"][:4].to_pylist() == [0, 1, 2, 3]


def test_build_budget_failure_then_reuse_session():
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"k": range(20000)}))
        join = q.join(q, "k")
        with pytest.raises(qe.ResourceLimitError):
            join.collect(memory_limit="256 KiB")
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert runtime.stats()["working_live_bytes"] == 0
        assert pa.table(join.select(qe.col("k_right").sum()).collect())[0][0].as_py() == 199990000


def test_consecutive_composite_build_keys_fit_under_budget():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        probe = session.from_arrow(pa.record_batch({
            "a": [None, -4, -3, -2, -2, 100000], "b": [2, 0, 3, None, 2, 3],
        }))
        build = session.from_arrow(pa.record_batch({
            "u": range(-4, 31996), "v": [i % 5 for i in range(32000)],
        }))
        query = probe.join(build, left_on=["a", "b"], right_on=["u", "v"], how="semi")
        assert pa.table(query.collect(memory_limit="1 MiB")).to_pydict() == {
            "a": [-4, -2], "b": [0, 2],
        }


def test_grouped_join_skips_unreferenced_string_payload():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.record_batch({"k": [1, None, 2] * 400}))
        right = session.from_arrow(pa.record_batch({
            "id": [1, 1, 2], "unused": ["a" * 4096] * 3, "value": [None, 2, 5],
        }))
        joined = left.join(right, left_on="k", right_on="id", how="left")
        result = pa.table(joined.group_by("k").agg(qe.col("value").sum().alias("s"))
                          .collect(memory_limit="1 MiB"))
    assert dict(zip(result["k"].to_pylist(), result["s"].to_pylist())) == {
        None: None, 1: 800, 2: 2000,
    }


@pytest.mark.parametrize("how", ["inner", "left", "semi", "anti"])
def test_residual_spans_duplicate_chain(how):
    count = 44_001  # Three rows can each meet all of them, which is work for four threads.
    last = count - 1
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.record_batch({"k": [1, 2, 1], "v": [last - 1, 0, last]}))
        right = session.from_arrow(pa.record_batch({"k": [1] * count, "v": range(count)}))
        query = left.join(right, "k", how=how, filter=qe.col("v") < qe.col("v_right"))
        result = pa.table(query.collect())
        assert result["v"].to_pylist() == {
            "inner": [last - 1], "left": [last - 1, 0, last],
            "semi": [last - 1], "anti": [0, last],
        }[how]
        if how == "left":
            assert result["v_right"].to_pylist() == [last, None, None]


def test_nested_right_build_and_parallel_probe_order():
    # More than one SwissTable minibatch and one upstream batch. Nulls appear
    # in the probe while the right child builds another join.
    n = 37001
    probe = pa.record_batch({"k": [None if i % 13 == 0 else i for i in range(n)], "i": range(n)})
    dim = pa.record_batch({"k": range(n), "j": range(n)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(probe)
        right = session.from_arrow(dim).join(session.from_arrow(pa.record_batch({"j": [7, 2048, 36000]})), "j")
        rows = pa.table(left.join(right, "k").collect()).to_pydict()
        assert rows["i"] == [7, 2048, 36000]
        assert rows["j_right"] == [7, 2048, 36000]


def test_source_failure_after_build_drains():
    schema = pa.schema([("k", pa.int64())])

    def broken():
        yield pa.record_batch([[1]], schema=schema)
        raise ValueError("probe read failed")

    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.RecordBatchReader.from_batches(schema, broken()))
        right = session.from_arrow(pa.record_batch({"k": [1]}))
        with pytest.raises(ValueError, match="probe read failed"):
            left.join(right, "k").collect()
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_decimal_and_date_key_payloads_and_arrow_metadata():
    from datetime import date
    from decimal import Decimal

    schema = pa.schema([
        pa.field("d", pa.decimal128(32, 2)),
        pa.field("day", pa.date32()),
        pa.field("v", pa.bool_(), nullable=False, metadata={b"flag": b"payload"}),
    ], metadata={b"source": b"left"})
    batch = pa.record_batch([[Decimal("-123456789012345678901.23"), Decimal("1.00"), None],
                             [date(1970, 1, 1), date(1969, 1, 1), date(2000, 1, 1)],
                             [True, False, True]], schema=schema)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(batch)
        result = pa.table(q.join(q, ["d", "day"], how="left", suffix="_r").collect())
    assert result.schema.metadata == schema.metadata
    assert result.schema.field("v_r").metadata == schema.field("v").metadata
    assert result.schema.field("v_r").nullable
    assert result["v_r"].to_pylist() == [True, False, None]
    assert result["d_r"].to_pylist() == batch["d"].to_pylist()


@pytest.mark.parametrize("precision", [9, 18])
def test_parquet_narrow_decimal_join_and_sink(tmp_path, precision):
    import os
    from decimal import Decimal
    import pyarrow.parquet as pq

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")
    data = pa.table({"k": pa.array([Decimal("-2.50"), None, Decimal("3.25")], pa.decimal128(precision, 2)),
                     "id": [1, 2, 3]})
    source, dest = tmp_path / "values.parquet", tmp_path / "pairs.parquet"
    pq.write_table(data, source, row_group_size=1, store_decimal_as_integer=True,
                   use_dictionary=False, compression="zstd")
    with make_runtime(cpu_threads=4, io_threads=1) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(source)
        query = scan.join(scan, "k", how="left")
        query.sink_parquet(dest)
        with query.stream() as stream:
            streamed = pa.RecordBatchReader.from_stream(stream).read_all()
        # Probe several build batches at once, then mix the private Parquet
        # width with an Arrow decimal128 batch of the same logical type.
        extra = session.from_arrow(pa.table({"k": pa.array([Decimal("-9.75")], data["k"].type),
                                            "id": [4]}))
        for right, last in ((scan, None), (scan.union_all(extra), Decimal("-9.75"))):
            left = session.from_arrow(pa.table({"id": [3, 0, 1, 2, 4]}))
            actual = pa.table(left.join(right, on="id", how="left").collect())["k"]
            assert actual.to_pylist() == [Decimal("3.25"), None, Decimal("-2.50"), None, last]
    assert streamed.equals(pq.read_table(dest))
    assert streamed["id_right"].to_pylist() == [1, None, 3]
    assert streamed["k_right"].to_pylist() == data["k"].to_pylist()


@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64(), pa.date32()])
@pytest.mark.parametrize("composite", [False, True])
def test_integer_join_slices_range_and_duplicates(dtype, composite):
    low = -(1 << 31) if dtype != pa.int64() else -(1 << 63)
    high = -(low + 1)
    left = pa.table({
        "k": pa.array([0] + [low] * 1024 + [7, None, 7, 42, high], dtype),
        "b": pa.array([0] * 1025 + [2, 2, 1, 3, 2], dtype),
        "i": range(1030),
    }).slice(1)
    right = pa.table({
        "k": pa.array([0, 7, 7, 7, None], dtype),
        "b": pa.array([0, 1, 2, 1, 2], dtype),
        "j": [99, 10, 11, 12, 13],
    }).slice(1)
    keys = ["k", "b"] if composite else ["k"]
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(left).join(session.from_arrow(right), keys).collect())
    assert result["i"].to_pylist() == ([1025, 1027, 1027] if composite else [1025] * 3 + [1027] * 3)
    assert result["j"].to_pylist() == ([11, 10, 12] if composite else [10, 11, 12] * 2)


def test_semi_build_discards_unused_payload():
    batch = pa.record_batch({"k": range(1024), "unused": ["x" * 1024] * 1024})
    right = pa.Table.from_batches([batch] * 16)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.record_batch({"k": [1, None, 1024]}))
        # Filtering materializes the selected UTF-8 column in the working budget.
        build = session.from_arrow(right).filter(qe.col("k") < 900)
        result = left.join(build, "k", how="semi").collect(memory_limit="5 MiB")
        assert pa.table(result)["k"].to_pylist() == [1]


def test_parallel_integer_partitions_preserve_duplicate_order():
    # Each batch spans every partition, including a duplicate at each end of
    # the signed domain. One key differs only in its second 64-bit component.
    lo, hi = -(1 << 63), (1 << 63) - 1
    keys = [lo, hi, 0, -1] + list(range(1, 32769))
    right = pa.Table.from_batches([
        pa.record_batch({"k": keys, "b": [tag] * len(keys), "v": range(base, base + len(keys))})
        for tag, base in [(lo, 0), (hi, 40000), (lo, 80000)]
    ])
    left = pa.table({"k": [hi, lo, 0, -1], "b": [lo, hi, lo, hi]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        result = session.from_arrow(left).join(session.from_arrow(right), ["k", "b"]).collect()
    assert pa.table(result)["v"].to_pylist() == [1, 80001, 40000, 2, 80002, 40003]


@pytest.mark.parametrize("how", ["inner", "left", "semi"])
def test_parallel_probe_keeps_order_when_later_ranges_finish_first(how):
    # Contexts probe 4,096-row ranges. Even ranges match 40 build rows per probe
    # row and emit many batches; odd ranges match at most one and finish first,
    # so their output has to wait for the ranges before them.
    n = 50_000
    copies = lambda key: 40 if key < 500 else key % 2
    build_keys = [key for key in range(1000) for _ in range(copies(key))]
    build = pa.table({"k": build_keys, "j": range(len(build_keys))})
    first = {}
    for position, key in enumerate(build_keys):
        first.setdefault(key, position)
    keys = [i % 500 if (i // 4096) % 2 == 0 else 500 + i % 500 for i in range(n)]
    probe = pa.table({"k": keys, "i": range(n)})
    expected_i, expected_j = [], []
    for i, key in enumerate(keys):
        matches = range(first[key], first[key] + copies(key)) if copies(key) else []
        if how == "semi":
            if matches:
                expected_i.append(i)
        elif matches:
            expected_i.extend([i] * len(matches))
            expected_j.extend(matches)
        elif how == "left":
            expected_i.append(i)
            expected_j.append(None)
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        joined = session.from_arrow(probe).join(session.from_arrow(build), "k", how=how)
        result = pa.table(joined.collect(max_contexts=8))
        assert result["i"].to_pylist() == expected_i
        if how != "semi":
            assert result["j"].to_pylist() == expected_j
        assert runtime.stats()["working_live_bytes"] == 0


def test_mixed_batch_gather_keeps_payloads_and_nulls():
    from decimal import Decimal

    right = pa.table({
        "k": pa.array([8, 2, 7, 1], pa.int32()),
        "flag": [False, True, True, None],
        "value": [0.0, -0.25, 0.0, 8.5],
        "amount": pa.array([None, Decimal("-1.01"), None, Decimal("100000000000000000000.00")],
                           pa.decimal128(32, 2)),
        "label": ["skip", "", "skip", "雪"],
    })
    right = pa.Table.from_batches([b.slice(1) for b in right.to_batches(max_chunksize=2)])
    left = pa.table({"k": pa.array([1, 3, 2, 1], pa.int32())})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(left).join(session.from_arrow(right), "k", how="left").collect())
    matched = right.take(pa.array([1, None, 0, 1]))
    assert result.select(["flag", "value", "amount", "label"]).equals(matched.drop(["k"]))


def test_integer_build_null_keys_after_unfiltered_batch():
    build = pa.Table.from_batches([
        pa.record_batch({"k": keys, "v": values})
        for keys, values in [
            ([7, 5], [10, 11]),
            ([None, 7], [12, 13]),
            ([7, 5], [14, 15]),
        ]
    ])
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        probe = session.from_arrow(pa.table({"k": [5, 7]}))
        result = pa.table(probe.join(session.from_arrow(build), "k").collect())
    assert result["v"].to_pylist() == [11, 15, 10, 13, 14]


@pytest.mark.parametrize("middle,tail", [(4, 4), (1, 4), (4, 1)])
def test_composite_slot_run_boundaries(middle, tail):
    keys = [(leading, trailing) for leading, n in ((1, 4), (3, middle), (4, tail))
            for trailing in [0, 1, 1, 2][:n]]
    build = pa.table({"a": [a for a, _ in keys], "b": [b for _, b in keys], "v": range(len(keys))})
    build = pa.Table.from_batches(build.to_batches(max_chunksize=3))
    probes = [(4, 2), (3, 1), (1, 1), (2, 0), (3, 2), (4, 1)]
    left = pa.table({"a": [a for a, _ in probes], "b": [b for _, b in probes]})
    expected = [v for pair in probes for v in ([i for i, key in enumerate(keys) if key == pair] or [None])]
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        result = session.from_arrow(left).join(session.from_arrow(build), ["a", "b"], how="left").collect()
    assert pa.table(result)["v"].to_pylist() == expected


@pytest.mark.parametrize("workers", [1, 8])
def test_compact_integer_build_with_holes_and_duplicates(workers):
    # Dense near INT64_MAX, with a hole and duplicate across the build midpoint.
    low = 2**63 - 65536
    keys = [low + i for i in range(65536)]
    keys[32768] = low + 3
    keys[32769] = None
    build = pa.record_batch({"k": keys, "v": range(len(keys))})
    probe = pa.record_batch({"k": [-2**63, None, low + 3, low + 32768, 2**63 - 1]})
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(probe).join(session.from_arrow(build), "k", how="left")
        result = pa.table(q.collect(memory_limit="3 MiB" if workers == 1 else "16 MiB"))
        assert result["v"].to_pylist() == [None, None, 3, 32768, None, 65535]
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize(("contexts", "batches_in"), [(8, 6), (16, 2)])
def test_shared_join_replays_small_batches_in_order(contexts, batches_in):
    schema = pa.schema([("k", pa.int64()), ("v", pa.int32()), ("flag", pa.bool_())])
    data = pa.record_batch([[9, 1, 3, None, 3, 5, 1], [0, 10, None, 20, 30, 50, 11],
                            [False, True, None, False, False, True, False]], schema=schema)
    batches = [data.slice(1, 2), data.slice(3, 0), data.slice(3, 2), data.slice(5)]
    reader = pa.RecordBatchReader.from_batches(schema, batches)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        shared = session.from_arrow(reader)
        result = shared.join(shared, "k", how="semi").collect(profile=True, max_contexts=contexts)
        join, = [op for op in result.profile.operators if op["name"] == "HashJoin"]
        assert join["build_rows"] == join["probe_rows"] == 6
        # Each reader gets either the three nonempty batches or one combined batch.
        assert join["batches_in"] == batches_in
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
    assert pa.table(result).to_pydict() == {
        "k": [1, 3, 3, 5, 1], "v": [10, None, 30, 50, 11], "flag": [True, None, False, True, False],
    }


@pytest.mark.parametrize(("limit", "spills"), [("32 MiB", False), ("4 MiB", True)])
def test_shared_replay_with_spillable_probe(tmp_path, limit, spills):
    batches = [pa.record_batch({"k": keys}) for keys in ([5, None, 1], [20, 6, 4], [100, 3, 9])]
    reader = pa.RecordBatchReader.from_batches(batches[0].schema, batches)
    build = pa.record_batch({"k": range(4096)})
    with make_runtime(cpu_threads=4, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        shared = session.from_arrow(reader)
        right = session.from_arrow(pa.Table.from_batches([build] * 16))
        probe = shared.join(right, "k", how="semi")
        result = probe.join(shared, "k", how="semi").sort("k").collect(
            max_contexts=16, memory_limit=limit, profile=True
        )
        # The first join takes 16 build batches and one combined probe batch.
        join = next(op for op in result.profile.operators if op["name"] == "HashJoin")
        assert join["batches_in"] == 17
        assert (join["spill_bytes_written"] > 0) == spills
        assert pa.table(result)["k"].to_pylist() == [1, 3, 4, 5, 6, 9, 20, 100]
        assert runtime.stats()["spilled_bytes"] == runtime.stats()["working_live_bytes"] == 0
        assert not list(tmp_path.iterdir())


def test_shared_semi_join_keeps_replay_batch_through_unordered_probe():
    # A reduction allows unordered output. The replay spans several lookup
    # blocks and exceeds a normal 4096-row join output range.
    batch = pa.record_batch({"k": list(range(2048))})
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch] * 3)
    with make_runtime(cpu_threads=4, memory_limit="2 GiB") as runtime, qe.Session(runtime) as session:
        shared = session.from_arrow(reader)
        count = shared.join(shared, "k", how="semi").select(qe.col("k").count().alias("n"))
        result = count.collect(profile=True, max_contexts=16, memory_limit="2 GiB")
        join, = [op for op in result.profile.operators if op["name"] == "HashJoin"]
        assert join["batches_out"] == 1
        assert pa.table(result).to_pydict() == {"n": [6144]}


@pytest.mark.parametrize("cancel", [False, True])
def test_shared_replay_retains_order_across_runs(cancel):
    # One full run of small batches and a short tail. Keep the first output
    # alive while the other run drains or the query is cancelled.
    expected = list(reversed(range(35)))
    batches = [pa.record_batch({"k": [i]}) for i in expected]
    reader = pa.RecordBatchReader.from_batches(batches[0].schema, batches)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        shared = session.from_arrow(reader)
        with shared.join(shared, "k", how="semi").stream(max_contexts=16) as stream:
            first = next(stream)
            assert 1 < first.num_rows < len(batches)
            if cancel:
                session.cancel()
                with pytest.raises(qe.CancelledError):
                    next(stream)
            else:
                tail = [pa.record_batch(b) for b in stream]
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
    keys = pa.record_batch(first)["k"].to_pylist()
    assert keys == expected[:first.num_rows]
    if not cancel:
        assert keys + pa.Table.from_batches(tail)["k"].to_pylist() == expected


def test_shared_join_replay_expression_error_drains():
    schema = pa.schema([("k", pa.int64())])
    batches = [pa.record_batch([[key]], schema=schema) for key in (5, 2, 128)]
    reader = pa.RecordBatchReader.from_batches(schema, batches)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        shared = session.from_arrow(reader)
        probe = shared.select("k", qe.col("k").cast(qe.Type.int8).alias("v"))
        with pytest.raises(ValueError, match="overflow"):
            probe.join(shared, "k", how="semi").collect(max_contexts=16)
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def test_shared_projection_keeps_unused_expressions_lazy():
    from decimal import Decimal

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        rows = session.from_arrow(pa.record_batch({"k": [1, 2]}))
        overflow = qe.lit(Decimal("99999999999999999999999999999999999999")) + Decimal("1")
        projected = rows.select("k", overflow.alias("unused"))
        left = projected.select("unused", "k").select("k")
        right = projected.select("k")
        result = pa.table(left.join(right, "k", how="semi").collect())
    assert result["k"].to_pylist() == [1, 2]


def test_shared_one_shot_filter_below_pruned_projection():
    from decimal import Decimal

    batch = pa.record_batch({"k": [0, 1, 2]})
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        filtered = session.from_arrow(reader).filter(qe.col("k") > 0)
        overflow = qe.lit(Decimal("9" * 38)) + Decimal("1")
        projected = filtered.select("k", overflow.alias("unused"))
        left = projected.select("k")
        right = projected.select("k")
        result = pa.table(left.join(right, "k", how="semi").collect())
    assert result.to_pydict() == {"k": [1, 2]}


def test_shared_projection_preserves_validity_only_count():
    from decimal import Decimal

    values = pa.array([Decimal("9" * 38), None, Decimal("0")], pa.decimal128(38, 0))
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        rows = session.from_arrow(pa.record_batch({"v": values}))
        projected = rows.select((qe.col("v") + Decimal("1")).alias("v"))
        left = projected.select(qe.col("v").count().alias("a"))
        right = projected.select(qe.col("v").count().alias("b"))
        assert pa.table(left.collect()).to_pydict() == {"a": [2]}
        result = pa.table(left.join(right, how="cross").collect())
    assert result.to_pydict() == {"a": [2], "b": [2]}


@pytest.mark.parametrize("workers", [1, 8, 16])
def test_nested_shared_stream_retains_arrow_results(workers):
    batches = [pa.record_batch({"k": [i, None], "v": [f"row-{i}", None]}) for i in range(64)]
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        source = pa.RecordBatchReader.from_batches(batches[0].schema, batches)
        shared = session.from_arrow(source).filter(qe.col("k").is_not_null())
        joined = shared.join(shared, "k", how="semi")
        result = pa.table(joined.join(joined, "k", how="semi").stream())
        assert runtime.stats()["working_live_bytes"] == 0
    assert result.to_pydict() == {"k": list(range(64)), "v": [f"row-{i}" for i in range(64)]}


@pytest.mark.parametrize("stage", ["group", "sort"])
def test_self_join_after_projecting_a_one_shot_stage(stage):
    batches = [pa.record_batch({"k": keys}) for keys in ([3, 1], [2, 3])]
    reader = pa.RecordBatchReader.from_batches(batches[0].schema, batches)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(reader)
        staged = source.group_by("k").agg() if stage == "group" else source.sort("k")
        projected = staged.select("k")
        result = pa.table(projected.join(projected, "k", how="semi").collect())["k"].to_pylist()
    if stage == "group":
        assert sorted(result) == [1, 2, 3]
    else:
        assert result == [1, 2, 3, 3]


def test_shared_projection_charges_retained_arrow_buffers():
    batch = pa.record_batch({"v": ["x" * 8192] * 4})
    source = pa.RecordBatchReader.from_batches(batch.schema, [batch] * 128)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        projected = session.from_arrow(source).select("v", qe.lit(1).alias("one"))
        count = projected.select(qe.col("v").count().alias("n"))
        total = projected.select(qe.col("one").sum().alias("s"))
        with pytest.raises(qe.ResourceLimitError):
            total.join(count, how="cross").collect(memory_limit="1 MiB")
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("workers", [1, 8])
@pytest.mark.parametrize("how", ["right", "full"])
@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64(), pa.float64(), pa.string(), pa.bool_(),
                                   pa.date32(), pa.decimal128(10, 2)])
def test_outer_join_against_duckdb(workers, how, dtype):
    duckdb = pytest.importorskip("duckdb")
    # The first group has passing, rejected and unknown residuals. The
    # second group only has rejected pairs, despite having equal keys.
    values = {pa.string(): ["", "雪"], pa.bool_(): [False, True],
              pa.float64(): [float("nan"), -0.0]}.get(dtype, [1, 2])
    a, b = values
    # So many rows without a partner that the join has work for all threads.
    more = 600
    left = pa.record_batch({"lk": pa.array([a, a, b, None, a] + [None] * more, dtype),
                     "tag": [1, 1, 2, 1, None] + [1] * more, "i": [1, 3, 4, 5, 0, *range(10, 10 + more)]})
    right = pa.record_batch({"rk": pa.array([a, a, a, b, None, a] + [None] * more, dtype),
                      "tag": [1, 1, 1, 2, 1, None] + [1] * more, "j": [2, 4, None, 0, 6, 7, *range(10, 10 + more)]})
    with duckdb.connect(config={"threads": workers}) as db:
        db.register("l", left)
        db.register("r", right)
        expected = db.sql(f"""
            SELECT lk, l.tag, i, rk, r.tag, j FROM l {how} JOIN r
            ON lk = rk AND l.tag = r.tag AND i < j
            ORDER BY i NULLS LAST, j NULLS LAST
        """).to_arrow_table()
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(left).join(session.from_arrow(right), how=how,
            left_on=["lk", "tag"], right_on=["rk", "tag"], filter=qe.col("i") < qe.col("j"))
        query = query.sort("i", "j", nulls_first=False)
        with query.stream() as stream:
            streamed = pa.RecordBatchReader.from_stream(stream).read_all()
        collected = pa.table(query.collect())
        for table in (streamed, collected):
            # Arrow considers NaNs unequal. Compare their normalized encoding.
            for actual, reference in zip(table.columns, expected.columns, strict=True):
                assert actual.type == reference.type
                if pa.types.is_floating(actual.type):
                    actual, reference = actual.cast(pa.string()), reference.cast(pa.string())
                assert actual.equals(reference)


@pytest.mark.parametrize("how", ["right", "full"])
def test_outer_join_unmatched_tail(how):
    size = 40000
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        l = session.from_arrow(pa.record_batch({"k": [1] * size + [size - 1]}))
        r = session.from_arrow(pa.record_batch({"id": range(size)}))
        q = l.join(r, how=how, left_on="k", right_on="id")
        result = pa.table(q.collect())
        assert result["k"].to_pylist() == [1] * size + [size - 1] + [None] * (size - 2)
        assert result["id"].to_pylist() == [1] * size + [size - 1, 0] + list(range(2, size - 1))
        tail = l.limit(0).join(r, how=how, left_on="k", right_on="id")
        assert pa.table(tail.limit(3).collect()).to_pydict() == {"k": [None] * 3, "id": [0, 1, 2]}
        chained = tail.join(l.limit(2), left_on="id", right_on="k").group_by("id").agg(
            qe.count_rows().alias("n")).sort("id").limit(1)
        assert pa.table(chained.collect()).to_pydict() == {"id": [1], "n": [2]}
        with pytest.raises(qe.ResourceLimitError):
            tail.collect(memory_limit="256 KiB")
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        with tail.stream() as stream:
            first = next(stream)
            assert 0 < first.num_rows < size
            session.cancel()
            with pytest.raises(qe.CancelledError):
                next(stream)
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("how", ["right", "full"])
def test_outer_residual_across_output_batches(how):
    size = 140_001  # Two rows can each meet all of them, which is work for eight threads.
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        l = session.from_arrow(pa.record_batch({"k": [1, 1], "v": [size - 2, size]}))
        r = session.from_arrow(pa.record_batch({"k": [1] * size, "v": range(size)}))
        result = pa.table(l.join(r, "k", how=how, filter=qe.col("v") < qe.col("v_right")).collect())
    unmatched_left = [size] if how == "full" else []
    assert result["v"].to_pylist() == [size - 2] + unmatched_left + [None] * (size - 1)
    assert result["v_right"].to_pylist() == [size - 1] + [None] * len(unmatched_left) + list(range(size - 1))


@pytest.mark.parametrize("how", ["right", "full"])
@pytest.mark.parametrize("residual", [False, True])
def test_outer_join_matches_recorded_by_many_contexts(how, residual):
    import random

    # Probe ranges on different contexts match neighbouring build rows, so the
    # contexts record matches in the same words of the matched set at once.
    size = 400_000
    keys = [k for k in range(size) if k % 3]
    random.Random(7).shuffle(keys)
    probe = pa.table({"k": keys, "u": [int(k % 5 != 0) for k in keys]})
    build = pa.table({"id": range(size), "v": [1] * size})
    kept = [k for k in keys if k % 5] if residual else keys
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        joined = session.from_arrow(probe).join(
            session.from_arrow(build), how=how, left_on="k", right_on="id",
            filter=qe.col("u") == qe.col("v") if residual else None)
        result = pa.table(joined.select("k", "id").collect())
    pairs = list(zip(result["k"].to_pylist(), result["id"].to_pylist()))
    assert sorted(k for k, i in pairs if k == i) == sorted(kept)
    assert sorted(i for k, i in pairs if k is None) == sorted(set(range(size)) - set(kept))
    unmatched_probe = sorted(set(keys) - set(kept)) if how == "full" else []
    assert sorted(k for k, i in pairs if i is None) == unmatched_probe
    assert len(pairs) == size + len(unmatched_probe)


@pytest.mark.parametrize("how", ["right", "full", "right_semi", "right_anti"])
@pytest.mark.parametrize("workers", [1, 8])
def test_build_rows_after_probe_keep_order_across_build_batches(how, workers):
    # The build side arrives in many small batches. The build rows emitted
    # after the probe keep build order and fill whole output batches, however
    # the build was cut into batches.
    batches, rows = 200, 100
    size = batches * rows
    build = pa.Table.from_batches([
        pa.record_batch({"id": range(b * rows, (b + 1) * rows),
                         "name": [f"row-{i}" for i in range(b * rows, (b + 1) * rows)]})
        for b in range(batches)])
    keys = [-1] + list(range(0, size, 7))
    matched = keys[1:]
    unmatched = [i for i in range(size) if i % 7]
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        joined = session.from_arrow(pa.table({"k": keys})).join(
            session.from_arrow(build), how=how, left_on="k", right_on="id")
        result = joined.collect(profile=True)
        table = pa.table(result)
        join, = [op for op in result.profile.operators if op["name"] == "HashJoin"]
    if how == "right_semi":
        ids, k = matched, None
    elif how == "right_anti":
        ids, k = unmatched, None
    else:
        lost = [None] if how == "full" else []
        ids = lost + matched + unmatched
        k = [-1] * len(lost) + matched + [None] * len(unmatched)
        assert table["k"].to_pylist() == k
    assert table["id"].to_pylist() == ids
    assert table["name"].to_pylist() == [None if i is None else f"row-{i}" for i in ids]
    assert join["build_rows"] == size
    assert join["batches_out"] <= 10


@pytest.mark.parametrize("how", ["inner", "semi"])
@pytest.mark.parametrize("repeated", [False, True])
def test_large_build_as_scan_filter(tmp_path, how, repeated):
    import os
    import pyarrow.parquet as pq

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")
    # A build of 200,000 keys is filled into the scan's membership filter by
    # several contexts. An inner join with a repeated build key cannot use the
    # filter alone and must still return each pair.
    rows, keep = 600_000, 200_000
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": range(rows), "v": [i % 7 for i in range(rows)]}), path, row_group_size=50_000)
    keys = [i * 3 for i in range(keep)]
    build = pa.table({"k": keys + ([keys[5]] if repeated else [])})
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        joined = session.scan_parquet(path).join(session.from_arrow(build), "k", how=how).select("k", "v")
        result = joined.collect(profile=True)
        table = pa.table(result)
        scan, = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
    expected = sorted(keys + ([keys[5]] if repeated and how == "inner" else []))
    assert sorted(table["k"].to_pylist()) == expected
    assert table["v"].to_pylist() == [k % 7 for k in table["k"].to_pylist()]
    # The filter leaves the scan only the rows whose key is in the build.
    assert scan["rows_out"] == keep
    assert runtime.stats()["working_live_bytes"] == 0


def test_full_join_keeps_probe_rows_outside_parquet_build_range(tmp_path):
    import os
    import pyarrow.parquet as pq

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")
    path = tmp_path / "keys.parquet"
    pq.write_table(pa.table({"k": [None, 1, 2, 3]}), path, row_group_size=1)
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        probe = session.scan_parquet(path)
        build = session.from_arrow(pa.record_batch({"k": [2, 4]}))
        result = pa.table(probe.join(build, "k", how="full").collect())
    assert result.to_pydict() == {"k": [None, 1, 2, 3, None], "k_right": [None, None, 2, None, 4]}


@pytest.mark.parametrize("how", ["right", "full"])
def test_outer_join_gathers_only_projected_columns(how):
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        l = session.from_arrow(pa.record_batch({"k": [0, -1], "wide": ["x" * 4096, ""]}))
        r = session.from_arrow(pa.record_batch({"id": [0] * 2048 + [1]}))
        q = l.join(r, how=how, left_on="k", right_on="id")
        result = pa.table(q.select("id").collect(memory_limit="2 MiB"))
        assert result["id"].to_pylist() == [0] * 2048 + ([None] if how == "full" else []) + [1]
        assert pa.table(q.select("k").collect(memory_limit="2 MiB"))["k"].to_pylist() == (
            [0] * 2048 + ([-1] if how == "full" else []) + [None])


@pytest.mark.parametrize("how", ["semi", "anti"])
def test_membership_probe_projects_sliced_nullable_payload(how):
    keys = [None if i % 997 == 0 else i for i in range(12500)]
    batch = pa.record_batch({"k": pa.array(keys, pa.int64()),
                             "payload": [None if i % 11 == 0 else str(i) for i in range(len(keys))],
                             "flag": [i % 3 == 0 for i in range(len(keys))]}).slice(7)
    matches = set(range(7, 4200)) | set(range(8193, 11000, 5))
    build = pa.table({"key": sorted(matches)})
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        joined = s.from_arrow(batch).join(s.from_arrow(build), left_on="k", right_on="key", how=how)
        got = pa.table(joined.select("flag", "payload").collect()).to_pylist()
        assert got == [{"flag": r["flag"], "payload": r["payload"]} for r in batch.to_pylist()
                       if (r["k"] in matches) == (how == "semi")]


@pytest.mark.parametrize("workers", [1, 8])
@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
@pytest.mark.parametrize("residual", [False, True])
def test_partitioned_join_matches_duckdb(tmp_path, workers, how, residual):
    duckdb = pytest.importorskip("duckdb")

    # One key spans multiple build chunks. The probe has matches in its first
    # and last chunks, an all-false residual, an absent key and a null key.
    n = 64000
    build = pa.table({"k": ["hot"] * n + [None, "cold"], "b": [b"x"] * (n + 2),
                      "v": range(n + 2)})
    probe = pa.table({"k": ["hot", "hot", "hot", None, "absent", "cold"],
                      "b": [b"x"] * 5 + [b"y"], "u": [0, n - 1, n, 1, 2, 0]})
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("p", probe)
        db.register("r", build)
        cols = "u" if how in ("semi", "anti") else "u, v"
        cond = " AND u = v" if residual else ""
        expected = db.sql(f"SELECT {cols} FROM p {how} JOIN r ON p.k=r.k AND p.b=r.b{cond} "
                          f"ORDER BY {cols}").to_arrow_table()

    for directory, limit in [(None, "64 MiB"), (tmp_path.resolve(), "4 MiB")]:
        with make_runtime(cpu_threads=workers, spill_directory=directory) as rt, qe.Session(rt) as s:
            q = s.from_arrow(probe).join(s.from_arrow(build), on=["k", "b"], how=how,
                                         filter=qe.col("u") == qe.col("v") if residual else None)
            out = pa.table(q.select(*expected.column_names).stream(memory_limit=limit))
            assert out.sort_by([(c, "ascending") for c in expected.column_names]).equals(expected)
            if directory:
                stats = rt.stats()
                assert stats["peak_working_bytes"] <= 4 << 20
                assert stats["total_spilled_bytes"] >= stats["peak_spilled_bytes"] > 0
                assert stats["spilled_bytes"] == 0
                assert list(directory.iterdir()) == []


def spill_key_cases():
    from datetime import UTC, date, datetime
    from decimal import Decimal

    return {
        "bool": (pa.bool_(), True, False),
        "int8": (pa.int8(), -128, 127),
        "int16": (pa.int16(), -32768, 32767),
        "uint8": (pa.uint8(), 255, 128),
        "uint16": (pa.uint16(), 65535, 32768),
        "uint32": (pa.uint32(), 2**32-1, 2**31),
        "uint64": (pa.uint64(), 2**64-1, 2**63),
        "int32": (pa.int32(), -8, 4),
        "int64": (pa.int64(), 2**54, -2**54),
        "float": (pa.float32(), float("nan"), -0.0),
        "double": (pa.float64(), float("nan"), -0.0),
        "date": (pa.date32(), date(1960, 1, 2), date(2001, 2, 3)),
        "timestamp": (pa.timestamp("us"), datetime(1960, 1, 2), datetime(2001, 2, 3)),
        "utc": (pa.timestamp("us", tz="UTC"), datetime(1960, 1, 2, tzinfo=UTC),
                datetime(2001, 2, 3, tzinfo=UTC)),
        "decimal": (pa.decimal128(27, 2), Decimal("-123456789012345678901.23"), Decimal("1.23")),
        "large_utf8": (pa.large_string(), "雪", ""),
        "large_binary": (pa.large_binary(), b"\xff", b""),
        "date64": (pa.date64(), date(1960, 1, 2), date(2001, 2, 3)),
        "utf8": (pa.string(), "雪", ""),
        "binary": (pa.binary(), b"\x00\xff", b""),
    }


def test_spilled_composite_key_types(tmp_path):
    cases = spill_key_cases()
    keys = list(cases)
    probe = pa.table({k: pa.array([0.0 if k in ("float", "double") else a, None], t) for k, (t, a, _) in cases.items()})
    batch = pa.record_batch({k: pa.array([b if k in ("float", "double") else a] * 1024, t)
                             for k, (t, a, b) in cases.items()})
    build = pa.Table.from_batches([batch] * 64)
    with make_runtime(cpu_threads=8, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        count = s.from_arrow(probe).join(s.from_arrow(build), on=keys).select(qe.count_rows())
        result = count.collect(memory_limit="8 MiB", profile=True)
        assert pa.table(result)[0][0].as_py() == build.num_rows
        profile = result.profile
        op = next(o for o in profile.operators if o["name"] == "HashJoin")
        assert op["spill_bytes_written"] == profile.total_spilled_bytes == rt.stats()["total_spilled_bytes"]
        assert op["spill_bytes_read"] > 0 and op["spill_ns"] > 0
        assert profile.peak_spilled_bytes == rt.stats()["peak_spilled_bytes"]
        assert rt.stats()["total_spilled_bytes"] > 0
        assert rt.stats()["spilled_bytes"] == 0


def test_join_spill_quota_and_small_build(tmp_path):
    data = pa.table({"k": range(100_000)})
    with make_runtime(cpu_threads=1, spill_directory=tmp_path.resolve(), max_spill_bytes="4 KiB") as rt, qe.Session(rt) as s:
        left = s.from_arrow(pa.record_batch({"k": range(10)}))
        assert left.join(left, on="k").collect().num_rows == 10
        assert left.join(left.limit(0), on="k", how="full").collect().num_rows == 10
        assert rt.stats()["total_spilled_bytes"] == 0
        with pytest.raises(qe.ResourceLimitError, match="spill"):
            next(left.join(s.from_arrow(data), on="k").stream(memory_limit="2 MiB"))
        assert rt.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("phase", ["build", "probe", "output"])
@pytest.mark.parametrize("key_type", [pa.uint64(), pa.int32(), pa.date64()])
def test_cancel_spilled_join(tmp_path, phase, key_type):
    import threading

    entered, release = threading.Event(), threading.Event()
    start = 2**63 if key_type == pa.uint64() else -2048
    batch = pa.record_batch({"k": pa.array(range(start, start + 4096), key_type)})
    data = pa.Table.from_batches([batch] * 64)
    with make_runtime(cpu_threads=8, io_threads=2, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        def batches():
            for _ in range(64):
                yield batch
                if rt.stats()["spilled_bytes"]:
                    entered.set()
                    assert release.wait(15)
                    return

        source = pa.RecordBatchReader.from_batches(batch.schema, batches())
        left = s.from_arrow(source if phase == "probe" else data)
        right = s.from_arrow(source if phase == "build" else data)
        with left.join(right, "k").stream(memory_limit="8 MiB") as stream:
            try:
                if phase == "output":
                    assert next(stream).num_rows > 0
                else:
                    assert entered.wait(15)
                assert rt.stats()["spilled_bytes"] > 0
                s.cancel()
            finally:
                release.set()
            with pytest.raises(qe.CancelledError):
                next(stream)
        stats = rt.stats()
        assert stats["spilled_bytes"] == stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("how", ["inner", "semi"])
def test_spilled_join_with_parquet_probe(tmp_path, how):
    import os
    import pyarrow.parquet as pq

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")

    path = tmp_path / "probe.parquet"
    keys = [None, 11, 201, 299_999, 300_000]
    pq.write_table(pa.table({"k": keys}), path, compression="NONE")
    directory = tmp_path.resolve() / "spill"
    with make_runtime(cpu_threads=2, spill_directory=directory) as rt, qe.Session(rt) as s:
        build = s.from_arrow(pa.record_batch({"k": range(300_000)}))
        query = s.scan_parquet(path).join(build, on="k", how=how).select("k")
        result = pa.table(query.stream(memory_limit="3 MiB"))
        assert sorted(result["k"].to_pylist()) == [11, 201, 299_999]
        assert rt.stats()["peak_spilled_bytes"] > 0 and rt.stats()["spilled_bytes"] == 0
        assert list(directory.iterdir()) == []


@pytest.mark.parametrize("kind", list(spill_key_cases()))
def test_spilled_single_key_against_duckdb(tmp_path, kind):
    duckdb = pytest.importorskip("duckdb")
    dtype, a, b = spill_key_cases()[kind]
    n = 75_000
    build = pa.record_batch({"k": pa.array([a, b, None] * (n // 3), dtype), "v": range(n)})
    probe = pa.record_batch({"k": pa.array([a, 0.0 if kind in ("float", "double") else b, None], dtype),
                             "u": [n - 3, 1, 2]})
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("p", probe)
        db.register("r", build)
        expected = db.sql("SELECT u,v FROM p FULL JOIN r ON p.k=r.k AND u=v ORDER BY u,v").to_arrow_table()
    with make_runtime(cpu_threads=2, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        joined = s.from_arrow(probe).join(s.from_arrow(build), "k", how="full", filter=qe.col("u") == qe.col("v"))
        got = pa.table(joined.select("u", "v").stream(memory_limit="4 MiB"))
        assert got.sort_by([("u", "ascending"), ("v", "ascending")]).equals(expected)
        assert rt.stats()["peak_spilled_bytes"] > 0 and not rt.stats()["spilled_bytes"]


@pytest.mark.parametrize("side", ["build", "probe"])
def test_spilled_join_preserves_source_error(tmp_path, side):
    batch = pa.record_batch({"k": range(4096)})
    table = pa.Table.from_batches([batch] * 32)
    with make_runtime(cpu_threads=2, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as session:
        def fail_after_spill():
            for _ in range(64):
                yield batch
                if rt.stats()["spilled_bytes"]:
                    raise RuntimeError("join input stopped during spill")

        source = pa.RecordBatchReader.from_batches(batch.schema, fail_after_spill())
        left = session.from_arrow(source if side == "probe" else table)
        right = session.from_arrow(source if side == "build" else table)
        with pytest.raises(ValueError, match="join input stopped during spill"):
            next(left.join(right, "k").stream(memory_limit="4 MiB"))
        assert rt.stats()["total_spilled_bytes"] > 0 and rt.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("how", ["inner", "semi", "anti"])
def test_large_membership_filter_preserves_nulls_and_multiplicity(tmp_path, how):
    import os
    import pyarrow.parquet as pq

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")

    # The exact map spans more than a MiB. One key occurs in two build batches.
    low = 2**63 - 10_000_000
    keys = pa.array(range(low, low + 9_000_000, 30), type=pa.int64())
    build = pa.Table.from_batches([
        pa.record_batch({"k": keys}), pa.record_batch({"k": [low, None]}),
    ])
    high = keys[-1].as_py()
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": [None, low - 1, low, low + 1, high, high + 1],
                             "v": [0, 1, 2, 3, 4, 5]}), path, row_group_size=2)
    with make_runtime(cpu_threads=1, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        joined = s.scan_parquet(path).join(s.from_arrow(build), on="k", how=how)
        got = pa.table(joined.select("v").collect(memory_limit="256 MiB"))
        assert got["v"].to_pylist() == {"inner": [2, 2, 4], "semi": [2, 4], "anti": [0, 1, 3, 5]}[how]


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
def test_composite_integer_join_on_short_ordered_runs(how):
    low = 2**63 - 20
    build = pa.Table.from_batches([
        pa.record_batch({"a": [low, low, low], "b": [2, None, 1], "y": [10, 11, 12]}),
        pa.record_batch({"a": [low, low + 5, low + 5], "b": [2, 3, 4], "y": [13, 14, 15]}),
    ])
    probe = pa.table({"a": [low, low + 1, low + 5, low, None, -2**63],
                      "b": [2, 2, 4, None, 3, 1], "x": [1, 2, 3, 4, 5, 6]})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as s:
        joined = s.from_arrow(probe).join(s.from_arrow(build), on=["a", "b"], how=how)
        if how in ("semi", "anti"):
            assert pa.table(joined.select("x").collect())["x"].to_pylist() == (
                [1, 3] if how == "semi" else [2, 4, 5, 6])
        else:
            result = pa.table(joined.select("x", "y").collect()).to_pydict()
            pairs = list(zip(result["x"], result["y"]))
            matched = [(1, 10), (1, 13), (3, 15)]
            if how in ("left", "full"):
                matched = [*matched[:2], (2, None), matched[2], (4, None), (5, None), (6, None)]
            if how in ("right", "full"):
                matched.extend([(None, 11), (None, 12), (None, 14)])
            assert pairs == matched


def test_finished_lookup_releases_build_budget_for_sibling():
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        def lookup(key, name):
            build = s.from_arrow(pa.table({"k": range(250_000), "v": range(250_000)}))
            probe = s.from_arrow(pa.table({"k": [key]}))
            return probe.join(build, on="k").select(qe.col("v").sum().alias(name))

        query = lookup(123, "x").join(lookup(456, "y"), how="cross")
        assert pa.table(query.collect(memory_limit="10 MiB")).to_pydict() == {"x": [123], "y": [456]}


def test_nested_lookups_reuse_completed_probe_workspace():
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        build = s.from_arrow(pa.table({"k": [1, 2], "v": [3, 5]}))
        for _ in range(8):
            probe = s.from_arrow(pa.table({"id": [2, 1]}))
            build = probe.join(build, left_on="id", right_on="k").select("k", "v")
        assert pa.table(build.collect(memory_limit="512 KiB")).to_pydict() == {
            "k": [2, 1], "v": [5, 3],
        }


@pytest.mark.parametrize(("how", "expected"), [("semi", [0, 3]), ("anti", [1, 2, 4, 5])])
def test_short_composite_runs_with_nullable_residual(how, expected):
    build = pa.table({"a": [1, 1, 1, 1, 2, 2], "b": [3, 4, 3, 3, 4, 4],
                      "supplier": [None, 7, 7, 8, 7, None]})
    probe = pa.table({"a": [1, 1, 1, 2, 2, None], "b": [3, 4, 3, 4, 4, 4],
                      "supplier": [7, 7, None, 6, 7, 9], "id": range(6)})
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        other = qe.col("supplier") != qe.col("supplier_right")
        joined = s.from_arrow(probe).join(s.from_arrow(build), on=["a", "b"], how=how, filter=other)
        assert pa.table(joined.select("id").collect())["id"].to_pylist() == expected


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
def test_grace_replay_order_across_workers(tmp_path, how):
    duckdb = pytest.importorskip("duckdb")
    # Duplicate matches cross lookup ranges and frame boundaries. Keep original
    # row IDs so repeated keys cannot hide a missing or repeated match.
    n = 200000
    build = pa.table({"k": [None if i % 503 == 0 else i % 100003 for i in range(n)], "v": range(n)})
    # Many probe rows of one key land in the same partition. Different
    # worker ranges can then hit the same build row of a right or full join.
    keys = [None if i % 211 == 0 else 37 if i % 2 else i % 100019 for i in range(36000)]
    probe = pa.table({"k": keys, "u": range(len(keys))})
    cols = ["u"] if how in ("semi", "anti") else ["u", "v"]
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("p", probe)
        db.register("b", build)
        expected = db.sql(f"SELECT {', '.join(cols)} FROM p {how} JOIN b "
                          f"ON p.k=b.k AND p.u<b.v ORDER BY {', '.join(cols)}").to_arrow_table()
    previous = None
    for workers in (1, 8):
        with make_runtime(cpu_threads=workers, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
            q = s.from_arrow(probe).join(s.from_arrow(build), "k", how=how, filter=qe.col("u") < qe.col("v"))
            actual = pa.table(q.select(*cols).stream(memory_limit="16 MiB"))
            assert actual.sort_by([(c, "ascending") for c in cols]).equals(expected)
            if previous is not None:
                assert actual.equals(previous)
            previous = actual
            stats = rt.stats()
            assert stats["total_spilled_bytes"] > 0 and stats["spilled_bytes"] == 0
            assert stats["peak_working_bytes"] <= 16 << 20 and not list(tmp_path.iterdir())


def test_spilled_join_fills_output_batches(tmp_path):
    # One match per probe row. Each batch is a handoff between threads, so a
    # range of probe rows should fill one.
    n = 700000
    build = pa.table({"k": range(n), "v": range(n)})
    probe = pa.table({"k": range(n - 1, -1, -1)})
    with make_runtime(cpu_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        joined = s.from_arrow(probe).join(s.from_arrow(build), "k").select("v")
        rows = [batch.num_rows for batch in pa.RecordBatchReader.from_stream(joined.stream(memory_limit="64 MiB"))]
        assert sum(rows) == n
        assert rt.stats()["total_spilled_bytes"] > 0
    assert 1024 < max(rows) <= 4096


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti", "right_semi", "right_anti"])
def test_spilled_join_mixes_sparse_and_dense_matches(tmp_path, how):
    duckdb = pytest.importorskip("duckdb")
    # Most keys match once or not at all, so probe ranges grow to several
    # lookups. Key 5 then has more matches than one output batch holds.
    n = 700000
    build = pa.table({"k": [5 if i % 140 == 0 else i for i in range(n)], "v": range(n)})
    probe = pa.table({"k": [5 if i % 9973 == 0 else i * 7 for i in range(150000)], "u": range(150000)})
    cols = {"semi": ["u"], "anti": ["u"], "right_semi": ["v"], "right_anti": ["v"]}.get(how, ["u", "v"])
    tables = "b {} JOIN p" if how.startswith("right_") else "p {} JOIN b"
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("p", probe)
        db.register("b", build)
        expected = db.sql(f"SELECT {', '.join(cols)} FROM {tables.format(how.removeprefix('right_'))} "
                          f"ON p.k = b.k ORDER BY {', '.join(cols)}").to_arrow_table()
    previous = None
    for workers in (1, 8):
        with make_runtime(cpu_threads=workers, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
            query = s.from_arrow(probe).join(s.from_arrow(build), "k", how=how).select(*cols)
            actual = pa.table(query.stream(memory_limit="64 MiB"))
            assert actual.sort_by([(c, "ascending") for c in cols]).equals(expected)
            assert previous is None or actual.equals(previous)
            previous = actual
            stats = rt.stats()
            assert stats["total_spilled_bytes"] > 0 and stats["spilled_bytes"] == 0
            assert stats["peak_working_bytes"] <= 64 << 20 and not list(tmp_path.iterdir())


def test_spilled_join_filters_parquet_probe_before_spill(tmp_path):
    import os

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")
    import pyarrow.parquet as pq

    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": range(300000)}), path)
    build = pa.table({"id": [i % 32 for i in range(180000)]})
    directory = tmp_path / "spill"
    with make_runtime(cpu_threads=8, spill_directory=directory, max_spill_bytes="2 MiB") as rt, qe.Session(rt) as s:
        query = s.scan_parquet(path).join(s.from_arrow(build), left_on="k", right_on="id", how="semi")
        result = pa.table(query.stream(memory_limit="16 MiB"))
        assert sorted(result["k"].to_pylist()) == list(range(32))
        assert rt.stats()["total_spilled_bytes"] > 0 and rt.stats()["spilled_bytes"] == 0
        assert not list(directory.iterdir())


def test_spilled_filter_keeps_unsampled_probe_key(tmp_path):
    import os

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")
    import pyarrow.parquet as pq

    groups = [list(range(8 * i, 8 * i + 8)) for i in range(64)]
    groups[1][3] = -3000
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": [v for group in groups for v in group]}), path, row_group_size=8)
    build = pa.table({"k": [None, 0, -3000, 511] * 45000})
    with make_runtime(cpu_threads=8, spill_directory=tmp_path / "spill") as rt, qe.Session(rt) as s:
        q = s.scan_parquet(path).join(s.from_arrow(build), "k", how="semi")
        assert sorted(pa.table(q.stream(memory_limit="16 MiB"))["k"].to_pylist()) == [-3000, 0, 511]
        assert rt.stats()["total_spilled_bytes"] > 0 and rt.stats()["spilled_bytes"] == 0


def spill_write_tables():
    # Partitions flush many times, with uneven sizes, nulls and strings.
    n = 800000
    build = pa.table({"k": [None if i % 509 == 0 else 7 if i % 11 == 0 else i for i in range(n)],
                      "v": [None if i % 13 == 0 else f"build-{i}" for i in range(n)]})
    probe = pa.table({"k": [None if i % 211 == 0 else i * 3 for i in range(n)],
                      "u": [f"probe-{i}" for i in range(n)]})
    return probe, build


@pytest.mark.parametrize("how", ["inner", "full"])
def test_spilled_join_order_with_parallel_writes(tmp_path, how):
    duckdb = pytest.importorskip("duckdb")
    probe, build = spill_write_tables()
    with duckdb.connect() as db:
        db.register("p", probe)
        db.register("b", build)
        expected = db.sql(f"SELECT u, v FROM p {how} JOIN b ON p.k = b.k ORDER BY u, v").to_arrow_table()
    previous = None
    for workers, io_threads in ((1, 1), (8, 1), (8, 4), (8, 8)):
        with make_runtime(cpu_threads=workers, io_threads=io_threads, spill_directory=tmp_path.resolve()) as rt, \
                qe.Session(rt) as s:
            query = s.from_arrow(probe).join(s.from_arrow(build), "k", how=how).select("u", "v")
            actual = pa.table(query.stream(memory_limit="64 MiB"))
            assert actual.sort_by([("u", "ascending"), ("v", "ascending")]).equals(expected)
            assert previous is None or actual.equals(previous)
            previous = actual
            stats = rt.stats()
            assert stats["total_spilled_bytes"] > 0 and stats["spilled_bytes"] == 0
            assert stats["peak_working_bytes"] <= 64 << 20 and not list(tmp_path.iterdir())


@pytest.mark.parametrize("how", ["right", "full", "right_semi", "right_anti"])
def test_spilled_join_emits_build_rows_on_several_contexts(tmp_path, how):
    # The native join test checks that their order does not depend on the contexts.
    n = 200000  # Enough build rows to spill.
    build = pa.table({"k": [None if i % 509 == 0 else i for i in range(n)],
                      "v": [None if i % 13 == 0 else f"build-{i}-" + "x" * 20 for i in range(n)]})
    # Some long runs of build rows match, some do not, and one key repeats.
    probe = pa.table({"k": [None if i % 211 == 0 else 7 if i % 1009 == 0 else i * 3 % (n * 3 // 4) for i in range(n)]})
    matched = set(probe["k"].to_pylist()) - {None}
    keys = build["k"].to_pylist()
    kept = [i for i, k in enumerate(keys) if (k in matched) == (how == "right_semi")]
    for workers in (1, 8):
        with make_runtime(cpu_threads=workers, io_threads=4, spill_directory=tmp_path.resolve()) as rt, \
                qe.Session(rt) as s:
            left, right = s.from_arrow(probe), s.from_arrow(build.append_column("id", pa.array(range(n))))
            query = left.join(right, "k", how=how)
            names = ["id", "v"] if how.startswith("right_") else ["k", "id", "v"]
            actual = pa.table(query.select(*names).stream(memory_limit="16 MiB"))
            rows = actual if how.startswith("right_") else actual.filter(pa.compute.is_null(actual["k"]))
            rows = rows.filter(pa.compute.is_valid(rows["id"])).sort_by("id")
            assert rows["id"].to_pylist() == kept
            assert rows["v"].to_pylist() == build["v"].take(kept).to_pylist()
            stats = rt.stats()
            assert stats["total_spilled_bytes"] > 0 and stats["spilled_bytes"] == 0
            assert stats["peak_working_bytes"] <= 16 << 20 and not list(tmp_path.iterdir())


@pytest.mark.parametrize("kind,how", [("int64", "right"), ("int64", "full"), ("string", "right")])
def test_spilled_join_emits_narrow_build_rows_with_wide_nulls(tmp_path, kind, how):
    # Each kept build row also writes a null for every column of the other side:
    # 9 bytes for an integer, 5 for a string. The rows of one partition would
    # exceed the limit together.
    n, wide = 80000, 240 if kind == "int64" else 480
    value = {"int64": pa.array([1, 2], pa.int64()), "string": pa.array(["a", "b"])}[kind]
    probe = pa.table({"k": pa.array([5, n + 5], pa.int64()), **{f"c{i}": value for i in range(wide)}})
    build = pa.table({"k": pa.array(range(n), pa.int64()), "id": pa.array(range(n), pa.int64())})
    with make_runtime(cpu_threads=4, io_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        query = s.from_arrow(probe).join(s.from_arrow(build), "k", how=how)
        ids, matched, rows = [], 0, 0
        for batch in query.stream(memory_limit="8 MiB"):
            batch = pa.record_batch(batch)
            rows += batch.num_rows
            matched += batch.num_rows - batch.column("c0").null_count
            assert batch.column(f"c{wide - 1}").null_count == batch.column("c0").null_count
            ids += batch.column("id").drop_null().to_pylist()
        assert sorted(ids) == list(range(n))
        assert (rows, matched) == ((n + 1, 2) if how == "full" else (n, 1))
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0 and stats["spilled_bytes"] == 0
        assert stats["peak_working_bytes"] <= 8 << 20 and not list(tmp_path.iterdir())


def test_spilled_join_emits_short_build_rows_together_beside_long_ones(tmp_path):
    # A few long values must not make a batch of every short row near them.
    n = 160000
    build = pa.table({"k": pa.array(range(n), pa.int64()),
                      "s": ["x" * (256 << 10) if i % 30000 == 5 else f"text-{i}" for i in range(n)]})
    probe = pa.table({"k": pa.array(range(0, n, 7), pa.int64())})
    with make_runtime(cpu_threads=8, io_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        query = s.from_arrow(probe).join(s.from_arrow(build), "k", how="right_anti")
        batches = [pa.record_batch(batch) for batch in query.stream(memory_limit="16 MiB")]
        assert rt.stats()["total_spilled_bytes"] > 0
    actual = pa.Table.from_batches(batches).sort_by("k")
    assert actual.equals(build.filter(pa.array([i % 7 != 0 for i in range(n)])))
    assert len(batches) < n // 100


@pytest.mark.parametrize("workers", [1, 8])
@pytest.mark.parametrize("side", ["probe", "build"])
@pytest.mark.parametrize("how", ["inner", "left", "anti"])
def test_spilled_join_gathers_short_pairs_together_beside_long_ones(tmp_path, how, side, workers):
    # The same for the matches and for the probe rows without one. Four long
    # values lie together, and they must not share a batch.
    n, size = 160000, 100 << 10

    def texts(name):
        return ["x" * size if side == name and i % 8001 < 4 else f"{name}-{i}" for i in range(n)]

    probe = pa.table({"k": pa.array(range(n), pa.int64()), "u": texts("probe")})
    build = pa.table({"k": pa.array(range(0, 2 * n, 2), pa.int64()), "s": texts("build")})  # The even keys match.
    with make_runtime(cpu_threads=workers, io_threads=4, spill_directory=tmp_path.resolve()) as rt, \
            qe.Session(rt) as s:
        columns = ["k", "u"] if how == "anti" else ["k", "u", "s"]
        query = s.from_arrow(probe).join(s.from_arrow(build), "k", how=how).select(*columns)
        batches = [pa.record_batch(batch) for batch in query.stream(memory_limit="16 MiB")]
        assert rt.stats()["total_spilled_bytes"] > 0
    actual = pa.Table.from_batches(batches).sort_by("k")
    odd, even = pa.array([i % 2 == 1 for i in range(n)]), pa.array([i % 2 == 0 for i in range(n)])
    expected = {"inner": probe.filter(even), "left": probe, "anti": probe.filter(odd)}[how]
    assert actual.select(["k", "u"]).equals(expected)
    if how != "anti":
        matches = actual if how == "inner" else actual.filter(even)
        assert matches["s"].to_pylist() == build["s"].to_pylist()[:n // 2]
    if how == "left":
        assert actual.filter(odd)["s"].null_count == n // 2
    assert len(batches) < n // 100
    share = (16 << 20) // 16 // workers
    assert all(batch.num_rows == 1 or batch.nbytes <= share for batch in batches)


@pytest.mark.parametrize("how", ["semi", "anti"])
def test_spilled_semi_join_ignores_the_size_of_other_build_columns(tmp_path, how):
    # DISTINCT needs the text, so it reaches the join, which never copies it.
    n = 160000
    probe = pa.table({"k": pa.array(range(0, 2 * n, 2), pa.int64())})
    build = pa.table({"k": pa.array(range(n), pa.int64()), "s": [f"build-{i}" for i in range(n)]})
    with make_runtime(cpu_threads=8, io_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        query = s.from_arrow(probe).join(s.from_arrow(build).distinct(), "k", how=how)
        batches = [pa.record_batch(batch) for batch in query.stream(memory_limit="16 MiB")]
        assert rt.stats()["total_spilled_bytes"] > 0
    keys = sorted(key for batch in batches for key in batch.column("k").to_pylist())
    assert keys == (list(range(0, n, 2)) if how == "semi" else list(range(n, 2 * n, 2)))
    assert len(batches) < n // 100


WIDE = pa.schema([("k", pa.int64()), ("s", pa.string())])


@pytest.mark.parametrize("case", ["left", "full", "anti with a filter", "semi with a filter", "right_semi", "inner",
                                  "right_anti", "right with a filter", "semi of a wide probe"])
def test_spilled_join_sizes_batches_by_the_columns_that_they_copy(tmp_path, case):
    # One side has 200 rows with a long text. No result holds that text, so its
    # rows must not come one by one. A sort by the text and a filter keep it in
    # the input of the join. Each of the 8 threads can hold three to four batches
    # of computed texts at once. With 150 KB in a batch, all of them take less
    # than a third of the limit, however the threads are scheduled.
    n, few = 160000, 200
    wide = pa.table([pa.array(range(few), pa.int64()), pa.array(["x" * (150 << 10)] * few)], schema=WIDE)
    many = pa.table({"k": pa.array(range(n), pa.int64())})
    repeated = pa.table({"k": pa.array([i % few for i in range(n)], pa.int64())})
    text = qe.col("s") != "y"
    with make_runtime(cpu_threads=8, io_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        def source(table, rows):
            return s.from_arrow(pa.Table.from_batches(table.to_batches(max_chunksize=rows)))

        short, again = source(many, 2000), source(repeated, 2000)
        rest = source(pa.table([pa.array(range(few, n), pa.int64()), pa.array(["z"] * (n - few))], schema=WIDE), 2000)
        both = qe.union_all([source(wide, 1), rest])
        mixed = source(many.append_column("s", pa.array(["z" if i % 800 else "x" * (150 << 10) for i in range(n)])), 800)
        # Computed texts count toward the limit, so these rows spill.
        long = source(wide, 1).select("k", qe.col("s").concat("x").alias("s"))
        padded = source(many.append_column("t", pa.array(["y" * 100] * n)), 1000).select(
            "k", qe.col("t").concat("x").alias("t"))
        nothing = short.filter(qe.col("k") < 0)
        # The query, its rows, and the most batches. Each partition and each
        # chunk of wide rows ends one.
        query, rows, most = {
            "left": lambda: (short.join(long, "k", how="left").filter(qe.col("s").is_null()).select("k"), n - few, 1000),
            "full": lambda: (short.join(long, "k", how="full").filter(qe.col("s").is_null()).select("k"), n - few, 1000),
            "anti with a filter": lambda: (short.join(long, "k", how="anti", filter=text), n - few, 1000),
            # The filter does read the text of 200 pairs.
            "semi with a filter": lambda: (short.join(both, "k", how="semi", filter=text), n, 1000),
            "right_semi": lambda: (again.join(long.sort("s"), "k", how="right_semi").select("k"), few, 60),
            "inner": lambda: (again.join(long.sort("s"), "k").select("k"), n, 1000),
            "right_anti": lambda: (nothing.join(long.sort("s"), "k", how="right_anti").select("k"), few, 60),
            "right with a filter": lambda: (
                nothing.join(long, "k", how="right", filter=text).select("k", "k_right"), few, 60),
            "semi of a wide probe": lambda: (
                mixed.join(padded, "k", how="semi", filter=text & (qe.col("t") != "y")).select("k"), n, 2000),
        }[case]()
        batches = [pa.record_batch(batch).num_rows for batch in query.stream(memory_limit="16 MiB")]
        assert rt.stats()["total_spilled_bytes"] > 0
    assert sum(batches) == rows
    assert len(batches) <= most, len(batches)


@pytest.mark.parametrize("how", ["semi", "anti", "inner"])
def test_spilled_join_filters_pairs_that_did_not_fit(tmp_path, how):
    # Each of the first keys meets 40 build rows, too long to share a batch.
    n, hot, size = 160000, 5, 150 << 10
    probe = pa.table({"k": pa.array(range(n), pa.int64()), "v": pa.array([i % 41 for i in range(n)], pa.int64())})
    build = pa.table({"k": pa.array([i % hot if i < 40 * hot else i for i in range(n)], pa.int64()),
                      "w": pa.array([i // hot if i < 40 * hot else 0 for i in range(n)], pa.int64()),
                      "s": ["x" * size if i < 40 * hot else "y" for i in range(n)]})
    with make_runtime(cpu_threads=8, io_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        condition = (qe.col("w") >= qe.col("v")) & (qe.col("s") != "z")
        query = s.from_arrow(probe).join(s.from_arrow(build), "k", how=how, filter=condition)
        rows = [row for batch in query.select("k", *(["w"] if how == "inner" else [])).stream(memory_limit="16 MiB")
                for row in zip(*(column.to_pylist() for column in pa.record_batch(batch).columns))]
        assert rt.stats()["total_spilled_bytes"] > 0
    pairs = {k: [w for w in range(40) if w >= k % 41] for k in range(hot)}
    pairs.update({k: [0] if k % 41 == 0 else [] for k in range(40 * hot, n)})
    if how == "inner":
        expected = [(k, w) for k, found in pairs.items() for w in found]
    else:
        expected = [(k,) for k in range(n) if bool(pairs.get(k)) == (how == "semi")]
    assert sorted(rows) == expected


@pytest.mark.parametrize("how", ["right", "full", "right_anti"])
def test_spilled_join_emits_huge_build_rows_without_a_copy(tmp_path, how):
    # One chunk holds all four rows of 2 MB, because they share a key. Copies of
    # them can wait in later operators, and four do not fit beside the chunk.
    n, huge = 160000, 2000 << 10
    build = pa.table({"k": pa.array([3 if i % 40000 == 6 else i for i in range(n)], pa.int64()),
                      "s": ["x" * huge if i % 40000 == 6 else f"text-{i}" for i in range(n)]})
    parts = [batch for i in range(0, n, 500) for batch in build.slice(i, 500).combine_chunks().to_batches()]
    probe = pa.table({"k": pa.array(range(0, n, 7), pa.int64())})
    with make_runtime(cpu_threads=8, io_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        query = s.from_arrow(probe).join(s.from_arrow(pa.Table.from_batches(parts)), "k", how=how)
        rows = longest = 0
        for batch in query.stream(memory_limit="16 MiB"):
            lengths = pa.compute.utf8_length(pa.record_batch(batch).column("s"))
            rows += batch.num_rows
            longest += pa.compute.sum(pa.compute.equal(lengths, huge)).as_py() or 0
        assert longest == 4
        assert rows == (n - len(probe) if how == "right_anti" else n)
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        # The chunk and less than one more row.
        assert stats["peak_working_bytes"] < 5 * huge


def test_spilled_join_result_keeps_only_its_large_build_rows(tmp_path):
    # Each batch has one kept row of 130 KB between 480 others of its key that
    # have a match. The result must not hold those too: 40 batches are 19 MB.
    schema = pa.schema([("k", pa.int64()), ("m", pa.int64()), ("s", pa.string())])
    n = 160000  # Other keys, so that the join spills. All have a match.
    build = [pa.record_batch([pa.array(range(4, n), pa.int64()), pa.array([1] * (n - 4)), pa.array(["f"] * (n - 4))],
                             schema=schema)]
    build += [pa.record_batch([pa.array([i % 4] * 481, pa.int64()), pa.array([1] * 480 + [0]),
                               pa.array(["m" * 750] * 480 + ["x" * (130 << 10)])], schema=schema) for i in range(40)]
    probe = pa.table({"k": pa.array(range(n), pa.int64()), "one": pa.array([1] * n, pa.int64())})
    with make_runtime(cpu_threads=8, io_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        query = s.from_arrow(probe).join(s.from_arrow(pa.Table.from_batches(build)), "k", how="right_anti",
                                         filter=qe.col("m") == qe.col("one"))
        result = pa.table(query.collect(memory_limit="16 MiB"))
        assert rt.stats()["total_spilled_bytes"] > 0
    assert sorted(result["k"].to_pylist()) == sorted(i % 4 for i in range(40))
    assert pa.compute.unique(pa.compute.utf8_length(result["s"])).to_pylist() == [130 << 10]


@pytest.mark.parametrize("keys", [["i"], ["s"], ["i", "s"]], ids=["int32", "string", "two_keys"])
@pytest.mark.parametrize("how", ["inner", "full", "anti"])
def test_spilled_join_assigns_rows_on_several_contexts(tmp_path, how, keys):
    # The limit leaves 2 MiB for each of 8 contexts, and partitions split again.
    duckdb = pytest.importorskip("duckdb")
    n = 200000

    def table(name, step, null):
        values = [None if i % null == 0 else 7 if i % 1009 == 0 else i * step for i in range(n)]
        return pa.table({"i": pa.array(values, pa.int32()),
                         "s": [None if v is None or v % 401 == 0 else f"key-{v}" for v in values],
                         name: [f"{name}-{i}" for i in range(n)]})

    probe, build = table("u", 3, 211), table("v", 1, 509)
    columns = ["u"] if how == "anti" else ["u", "v"]
    with duckdb.connect() as db:
        db.register("p", probe)
        db.register("b", build)
        on = " AND ".join(f"p.{key} = b.{key}" for key in keys)
        expected = db.sql(f"SELECT {', '.join(columns)} FROM p {how} JOIN b ON {on} ORDER BY ALL").to_arrow_table()
    for workers in (1, 8):
        with make_runtime(cpu_threads=workers, io_threads=4, spill_directory=tmp_path.resolve()) as rt, \
                qe.Session(rt) as s:
            query = s.from_arrow(probe).join(s.from_arrow(build), keys, how=how).select(*columns)
            actual = pa.table(query.stream(memory_limit="16 MiB"))
            assert actual.sort_by([(c, "ascending") for c in columns]).equals(expected)
            stats = rt.stats()
            assert stats["total_spilled_bytes"] > 0 and stats["spilled_bytes"] == 0
            assert stats["peak_working_bytes"] <= 16 << 20 and not list(tmp_path.iterdir())


def test_spilled_build_filters_its_probe_scan(tmp_path):
    # Several contexts add build keys to one filter; a lost key would drop rows.
    import os
    import pyarrow.parquet as pq

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")

    n = 600000
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": range(n), "u": range(n)}), path, row_group_size=50000)
    build = pa.table({"k": [None if i % 509 == 0 else i * 7919 % n for i in range(0, n, 2)],
                      "v": [f"build-{i}" for i in range(0, n, 2)]})
    expected = sorted(k for k in build["k"].to_pylist() if k is not None)
    spill = tmp_path / "spill"
    spill.mkdir()
    for workers in (1, 8):
        with make_runtime(cpu_threads=workers, io_threads=4, spill_directory=spill.resolve()) as rt, \
                qe.Session(rt) as s:
            query = s.scan_parquet(path).join(s.from_arrow(build), "k").select("u", "v")
            actual = pa.table(query.stream(memory_limit="32 MiB"))
            assert sorted(actual["u"].to_pylist()) == expected
            assert rt.stats()["total_spilled_bytes"] > 0 and rt.stats()["spilled_bytes"] == 0


def test_parallel_spill_writes_stop_at_the_quota(tmp_path):
    probe, build = spill_write_tables()
    for quota in ("64 KiB", "3 MiB", "9 MiB"):
        with make_runtime(cpu_threads=8, io_threads=4, spill_directory=tmp_path.resolve(),
                          max_spill_bytes=quota) as rt, qe.Session(rt) as s:
            with pytest.raises(qe.ResourceLimitError, match="spill"):
                s.from_arrow(probe).join(s.from_arrow(build), "k").collect(memory_limit="64 MiB")
            stats = rt.stats()
            assert stats["spilled_bytes"] == stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0
            assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("side", ["build", "probe"])
def test_cancel_parallel_spill_writes(tmp_path, side):
    import threading

    probe, build = spill_write_tables()
    spilling = threading.Event()
    with make_runtime(cpu_threads=8, io_threads=4, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        def batches(table):
            for batch in table.to_batches(max_chunksize=8192) * 50:
                yield batch
                if rt.stats()["spilled_bytes"]:
                    spilling.set()

        def source(name, table):
            return pa.RecordBatchReader.from_batches(table.schema, batches(table)) if name == side else table

        joined = s.from_arrow(source("probe", probe)).join(s.from_arrow(source("build", build)), "k", how="semi")
        with joined.stream(memory_limit="64 MiB") as stream:
            assert spilling.wait(15)
            s.cancel()
            with pytest.raises(qe.CancelledError):
                while True:
                    next(stream)
        stats = rt.stats()
        assert stats["spilled_bytes"] == stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("workers", [1, 8])
def test_recursive_spill_keeps_left_hits_between_build_chunks(tmp_path, workers):
    # These distinct integer keys share every recursive bucket. The final
    # bucket must replay its probe against several chunks of the hot build.
    n = 360000
    build = pa.table({"k": [1] * (n - 1) + [5009], "v": range(n)})
    keys = [9332] * 5000
    keys[10], keys[2011], keys[4012], keys[-1] = 1, 1, 5009, None
    wanted = list(range(len(keys)))
    wanted[10], wanted[2011], wanted[4012] = 0, n - 2, n - 1
    probe = pa.table({"k": keys, "wanted": wanted, "id": range(len(keys))})
    with make_runtime(cpu_threads=workers, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        q = s.from_arrow(probe).join(s.from_arrow(build), "k", how="left",
                                     filter=qe.col("wanted") == qe.col("v"))
        actual = pa.table(q.select("id", "v").stream(memory_limit="16 MiB")).sort_by("id")
        matches = [None] * len(keys)
        matches[10], matches[2011], matches[4012] = 0, n - 2, n - 1
        assert actual.to_pydict() == {"id": list(range(len(keys))), "v": matches}
        stats = rt.stats()
        assert stats["total_spilled_bytes"] >= 3 * n * 16
        assert stats["peak_working_bytes"] <= 16 << 20
        assert stats["spilled_bytes"] == 0 and not list(tmp_path.iterdir())


@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64()])
@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
def test_late_duplicate_across_uneven_build_batches(dtype, how):
    low = -(1 << (dtype.bit_width - 1))
    high = -(low + 1)
    schema = pa.schema([("k", dtype), ("payload", pa.int64())])
    keys = [*range(-260, 257), None, low, high, -4]
    build = pa.table({"k": keys, "payload": range(len(keys))}, schema=schema)
    build = pa.Table.from_batches([
        *build.slice(0, 257).to_batches(max_chunksize=1),
        *build.slice(257).to_batches(max_chunksize=129),
    ])
    left_keys = [high, -4, low, None, 259]
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.table({"k": pa.array(left_keys, dtype)}))
        result = pa.table(left.join(session.from_arrow(build), "k", how=how).collect())
    if how in ("semi", "anti"):
        assert result["k"].to_pylist() == (left_keys[:3] if how == "semi" else left_keys[3:])
        return
    matched = [519, 256, 520, 518]
    expected = matched + ([None, None] if how in ("left", "full") else [])
    if how in ("right", "full"):
        expected += [i for i in range(len(keys)) if i not in matched]
    assert result["payload"].to_pylist() == expected


@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64()])
@pytest.mark.parametrize("last", ["consecutive", "duplicate", "gap", "wrap"])
@pytest.mark.parametrize("spill", [True, False])
def test_staged_integer_sequence_endpoints(dtype, last, spill, tmp_path):
    high = (1 << (dtype.bit_width - 1)) - 1
    low = -high - 1
    tail = {"consecutive": high, "duplicate": high - 1, "gap": high, "wrap": low}[last]
    build_keys = [high - 3, high - 2, high - 1, tail]
    if last == "gap":
        build_keys[2] = high - 2  # Endpoints still bracket four consecutive integers.
    table = pa.table({"k": pa.array(build_keys, dtype), "v": range(4)})
    build = pa.Table.from_batches(table.to_batches(max_chunksize=3))
    probe = pa.table({"k": pa.array([low, high, high - 1], dtype)})
    with make_runtime(cpu_threads=1 if spill else 4, spill_directory=tmp_path if spill else None) as rt, qe.Session(rt) as s:
        result = pa.table(s.from_arrow(probe).join(s.from_arrow(build), "k", how="left").collect())
    expected = {"consecutive": [None, 3, 2], "duplicate": [None, None, 2, 3], "gap": [None, 3, None], "wrap": [3, None, 2]}
    assert result["v"].to_pylist() == expected[last]


def test_unique_composite_runs_fit_under_budget():
    size = 1 << 18
    right = pa.table({"a": [i // 4 for i in range(size)], "b": [i % 4 for i in range(size)],
                      "v": range(size)})
    left = pa.table({"a": [0, size // 4 - 1, 3, None], "b": [3, 2, 7, 2]})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(left).join(session.from_arrow(right), on=["a", "b"], how="left")
        # Measured needs: 5.10 MiB on Linux, 6.86 MiB on Windows (MSVC's standard library).
        limit = "7 MiB" if sys.platform == "win32" else "5376 KiB"
        assert pa.table(query.select("v").collect(memory_limit=limit)).to_pydict() == {
            "v": [3, size - 2, None, None],
        }


def test_sparse_scan_semi_join_rechecks_bitmap_collisions(tmp_path):
    import os

    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("Parquet component")
    import pyarrow.parquet as pq

    period = 1 << 17
    build_keys = [7, 3 * period + 7, *range(10_000, 14_096)]
    probe_keys = [None, 7, period + 7, 2 * period + 7, 3 * period + 7, 8, 7]
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": probe_keys}), path, use_dictionary=False)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        build = session.from_arrow(pa.table({"k": build_keys}))
        query = session.scan_parquet(path).join(build, "k", how="semi")
        assert pa.table(query.collect())["k"].to_pylist() == [7, 3 * period + 7, 7]


@pytest.mark.parametrize("null_index", [None, 0, 7, 8, 63, 64, 4095])
def test_mixed_build_payloads_with_a_single_null(null_index):
    n = 4097
    keys = [i % 2 for i in range(n)]
    batches = [pa.record_batch({"id": [k], "v": pa.array([10 * k], pa.int32()),
                                "flag": [k == 0]}) for k in range(2)]
    if null_index is not None:
        keys[null_index] = 2
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.table({"k": keys})).join(s.from_arrow(pa.Table.from_batches(batches)),
                                                    left_on="k", right_on="id", how="left")
        result = pa.table(q.select("v", "flag").collect())
    assert result.to_pydict() == {"v": [10 * k if k < 2 else None for k in keys],
                                  "flag": [k == 0 if k < 2 else None for k in keys]}


@pytest.mark.parametrize("limit", ["32 MiB", "512 MiB"])
def test_sparse_integer_join_preserves_duplicate_payloads(tmp_path, limit):
    import os
    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    import pyarrow.parquet as pq

    n = 65536
    low = 2**63 - 8 * n
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": [low + 8, None, low + 9, low, -(2**63), low + 8]}), path)
    build = pa.table({"id": [low + 8 * i for i in range(n)] + [None, low + 8],
                      "v": list(range(n)) + [-1, -2]})
    with make_runtime(cpu_threads=2, memory_limit="512 MiB") as rt, qe.Session(rt, query_memory_limit=limit) as session:
        query = session.scan_parquet(path).join(session.from_arrow(build), left_on="k", right_on="id")
        result = pa.table(query.select("v").collect())
        assert rt.stats()["working_live_bytes"] == 0
    assert result["v"].to_pylist() == [1, -2, 0, 1, -2]


def test_stable_sort_after_join_keeps_probe_and_duplicate_order():
    rows = 70000
    probe = pa.table({"k": pa.array([1] * rows), "seq": range(rows)})
    build = pa.table({"k": [1, 1], "tag": [2, 1]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        rows_in_order = session.from_arrow(probe).join(session.from_arrow(build), "k").sort("k")
        result = pa.table(rows_in_order.limit(12, offset=65533).stream())
    assert result["seq"].to_pylist() == [i // 2 for i in range(65533, 65545)]
    assert result["tag"].to_pylist() == [[2, 1][i % 2] for i in range(65533, 65545)]


def test_dense_integer_build_keeps_payload_under_budget():
    rows = 1 << 20
    table = pa.table({"k": pa.array(range(rows), pa.int32()), "v": range(rows)})
    build = pa.Table.from_batches(table.to_batches(max_chunksize=16384))
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        probe = session.from_arrow(pa.table({"k": pa.array([rows - 1, 0, rows], pa.int32())}))
        result = pa.table(probe.join(session.from_arrow(build), "k").collect(memory_limit="8 MiB"))
    assert result["v"].to_pylist() == [rows - 1, 0]


@pytest.mark.parametrize("ordered_build", [True, False])
def test_parallel_dense_slots_join_preserves_duplicate_build_order(ordered_build):
    # Span >= 65536 triggers multi-partition dense slots_ fill; multiple batches
    # exercise parallel deferred key extraction and duplicate chain ordering.
    span = 80_000
    keys = []
    vals = []
    if ordered_build:
        for k in range(span):
            if k % 17 == 0:
                continue  # holes ensure non-consecutive path
            keys.append(k)
            vals.append(k * 10 + 1)
            if k % 500 == 1:
                keys.append(k)
                vals.append(k * 10 + 2)
                keys.append(k)
                vals.append(k * 10 + 3)
    else:
        for k in range(span - 1, -1, -1):
            if k % 17 == 0:
                continue
            keys.append(k)
            vals.append(k * 10 + 1)
        for k in range(1, span, 500):
            if k % 17 == 0:
                continue
            keys.append(k)
            vals.append(k * 10 + 2)
            keys.append(k)
            vals.append(k * 10 + 3)
    build = pa.Table.from_batches(
        pa.table({"k": pa.array(keys, pa.int64()), "v": pa.array(vals, pa.int64())})
        .to_batches(max_chunksize=4096)
    )
    probe_keys = [1, 17, 501, 40_001, 79_501, span + 5]
    probe = pa.table({"k": pa.array(probe_keys, pa.int64()), "p": range(len(probe_keys))})
    with make_runtime(cpu_threads=8, memory_limit="512 MiB") as rt, qe.Session(rt, query_memory_limit="256 MiB") as s:
        res = pa.table(s.from_arrow(probe).join(s.from_arrow(build), "k", how="left").collect())
        assert rt.stats()["working_live_bytes"] == 0
    expected_p = []
    expected_v = []
    by_key: dict[int, list[int]] = {}
    for k, v in zip(keys, vals):
        by_key.setdefault(k, []).append(v)
    for idx, pk in enumerate(probe_keys):
        matches = by_key.get(pk)
        if not matches:
            expected_p.append(idx)
            expected_v.append(None)
        else:
            for v in matches:
                expected_p.append(idx)
                expected_v.append(v)
    assert res["p"].to_pylist() == expected_p
    assert res["v"].to_pylist() == expected_v


def test_parallel_paired_slots_join_with_boundary_duplicates():
    # Composite 2-key build with short runs (<= 8) spanning task boundaries
    # and duplicate (a, b) pairs both inside and across batch boundaries.
    n_keys = 70_000
    a_vals = []
    b_vals = []
    tags = []
    for k in range(n_keys):
        if k % 19 == 0:
            continue
        # Insert 2 rows per key; duplicate (k, 1) around batch/task boundaries
        a_vals.extend([k, k])
        b_vals.extend([1, 2])
        tags.extend([k * 10 + 1, k * 10 + 2])
        if k % 1024 in (0, 1, 1023) or k in (17_500, 35_000, 52_500):
            a_vals.append(k)
            b_vals.append(1)
            tags.append(k * 10 + 9)
    build = pa.Table.from_batches(
        pa.table({"a": pa.array(a_vals, pa.int64()),
                  "b": pa.array(b_vals, pa.int64()),
                  "tag": pa.array(tags, pa.int64())})
        .to_batches(max_chunksize=4096)
    )
    probe_pairs = [(1, 1), (1, 2), (19, 1), (1024, 1), (17_500, 1), (35_000, 1), (52_500, 1), (69_999, 2)]
    probe = pa.table({
        "a": pa.array([p[0] for p in probe_pairs], pa.int64()),
        "b": pa.array([p[1] for p in probe_pairs], pa.int64()),
        "idx": range(len(probe_pairs)),
    })
    with make_runtime(cpu_threads=8, memory_limit="512 MiB") as rt, qe.Session(rt, query_memory_limit="256 MiB") as s:
        res = pa.table(s.from_arrow(probe).join(s.from_arrow(build), on=["a", "b"], how="left").collect())
        assert rt.stats()["working_live_bytes"] == 0
    lookup: dict[tuple[int, int], list[int]] = {}
    for a, b, t in zip(a_vals, b_vals, tags):
        lookup.setdefault((a, b), []).append(t)
    exp_idx, exp_tag = [], []
    for i, pair in enumerate(probe_pairs):
        hits = lookup.get(pair)
        if not hits:
            exp_idx.append(i)
            exp_tag.append(None)
        else:
            for t in hits:
                exp_idx.append(i)
                exp_tag.append(t)
    assert res["idx"].to_pylist() == exp_idx
    assert res["tag"].to_pylist() == exp_tag


@pytest.mark.parametrize("include_nulls", [False, True])
def test_parallel_join_build_and_unordered_scan_with_runtime_filters(tmp_path, include_nulls):
    import os
    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    import pyarrow.parquet as pq

    n_probe = 120_000
    probe_path = tmp_path / f"probe_{include_nulls}.parquet"
    pq.write_table(
        pa.table({"k": pa.array(range(n_probe), pa.int64()),
                  "p": pa.array([i % 7 for i in range(n_probe)], pa.int64())}),
        probe_path,
        row_group_size=8192,
    )
    # Build >= 65536 rows so parallel extract + parallel RuntimeFilter fire
    build_keys = [i * 2 for i in range(70_000)]
    build_vals = list(range(70_000))
    if include_nulls:
        build_keys[1000] = None
        build_keys[40_000] = None
    build = pa.Table.from_batches(
        pa.table({"k": pa.array(build_keys, pa.int64()),
                  "v": pa.array(build_vals, pa.int64())})
        .to_batches(max_chunksize=4096)
    )
    with make_runtime(cpu_threads=8, memory_limit="512 MiB") as rt, qe.Session(rt, query_memory_limit="256 MiB") as s:
        # Unordered aggregation over Parquet scan -> Join -> GroupBy exercises
        # direct_unordered_ scan push, parallel extract, and parallel RuntimeFilter.
        q = (
            s.scan_parquet(probe_path)
            .filter(qe.col("p") < 5)
            .join(s.from_arrow(build), "k")
            .group_by("p")
            .agg(qe.col("v").sum().alias("sv"), qe.count_rows().alias("cnt"))
            .sort("p")
        )
        res = pa.table(q.collect())
        # Empty-survivor direct-unordered scan must still cleanly signal EOF.
        empty = pa.table(
            s.scan_parquet(probe_path)
            .filter(qe.col("p") > 99)
            .join(s.from_arrow(build), "k")
            .group_by("p")
            .agg(qe.count_rows().alias("cnt"))
            .collect()
        )
        assert rt.stats()["working_live_bytes"] == 0
    assert empty.num_rows == 0
    valid_build = {k: v for k, v in zip(build_keys, build_vals) if k is not None}
    exp_sum = {p: 0 for p in range(5)}
    exp_cnt = {p: 0 for p in range(5)}
    for k in range(n_probe):
        p = k % 7
        if p < 5 and k in valid_build:
            exp_sum[p] += valid_build[k]
            exp_cnt[p] += 1
    assert res["p"].to_pylist() == list(range(5))
    assert res["sv"].to_pylist() == [exp_sum[p] for p in range(5)]
    assert res["cnt"].to_pylist() == [exp_cnt[p] for p in range(5)]


@pytest.mark.parametrize("how", ["inner", "semi"])
@pytest.mark.parametrize("build_keys", [[], [None, None, None]])
def test_unordered_parquet_join_aggregate_empty_or_all_null_build(tmp_path, how, build_keys):
    import os
    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    import pyarrow.parquet as pq

    probe_path = tmp_path / f"probe_{how}_{len(build_keys)}.parquet"
    pq.write_table(
        pa.table({"k": pa.array(range(1024), pa.int64()),
                  "g": pa.array([i % 4 for i in range(1024)], pa.int64())}),
        probe_path,
        row_group_size=256,
    )
    build = pa.table({"k": pa.array(build_keys, pa.int64()),
                      "v": pa.array([1] * len(build_keys), pa.int64())})
    with make_runtime(cpu_threads=4, memory_limit="256 MiB") as rt, qe.Session(rt, query_memory_limit="128 MiB") as s:
        res = (
            s.scan_parquet(probe_path)
            .join(s.from_arrow(build), "k", how=how)
            .group_by("g")
            .agg(qe.count_rows().alias("cnt"))
            .collect(profile=True)
        )
        tbl = pa.table(res)
        scan_ops = [op for op in res.profile.operators if op["name"] == "ParquetScan"]
        scalar = pa.table(
            s.scan_parquet(probe_path)
            .join(s.from_arrow(build), "k", how=how)
            .select(qe.count_rows().alias("cnt"))
            .collect()
        )
        del res
        assert rt.stats()["working_live_bytes"] == 0
    assert tbl.num_rows == 0
    assert scalar["cnt"].to_pylist() == [0]
    assert scan_ops and all(op["rows_in"] == 0 and op["io_reads"] == 0 for op in scan_ops)


@pytest.mark.parametrize("how", ["right_semi", "right_anti"])
@pytest.mark.parametrize("workers", [1, 4])
def test_right_semi_anti_types_and_residual(how, workers):
    import math
    # Strings, composite keys, floats with -0.0 and NaN, decimals, and nested payloads.
    left = pa.table({
        "k": pa.array(["a", "b", None, "a", "d"]),
        "f": pa.array([-0.0, float("nan"), 1.0, 2.0, 3.0]),
        "lv": pa.array([10, 20, 30, 40, 50]),
    })
    right = pa.table({
        "k": pa.array(["a", "c", None, "a", "b"]),
        "f": pa.array([0.0, 1.0, 1.0, 2.0, float("nan")]),
        "rv": pa.array([5, 15, 25, 35, 45]),
        "meta": pa.array([{"n": i} for i in range(5)]),
    })
    def _assert_same_rows(got: pa.Table, want: pa.Table) -> None:
        assert got.schema == want.schema
        assert got.drop(["f"]).equals(want.drop(["f"]))
        gf, wf = got["f"].to_pylist(), want["f"].to_pylist()
        assert len(gf) == len(wf)
        assert all((math.isnan(a) and math.isnan(b)) or a == b for a, b in zip(gf, wf))

    with make_runtime(cpu_threads=workers) as rt, qe.Session(rt) as s:
        rq = s.from_arrow(right)
        q = s.from_arrow(left).join(rq, on=["k", "f"], how=how)
        assert q.schema == rq.schema
        got = pa.table(q.collect())
        # Matching right rows on (k, f): index 0 ("a", 0.0 == -0.0), index 3 ("a", 2.0), index 4 ("b", NaN == NaN).
        want_idx = [0, 3, 4] if how == "right_semi" else [1, 2]
        _assert_same_rows(got, right.take(want_idx))

        # With residual filter lv > rv: index 0 (10 > 5), index 3 (40 > 35), index 4 (20 > 45 is False).
        rqf = s.from_arrow(right)
        qf = s.from_arrow(left).join(
            rqf, on=["k", "f"], how=how, filter=qe.col("lv") > qe.col("rv")
        )
        assert qf.schema == rqf.schema
        got_f = pa.table(qf.collect())
        want_f = [0, 3] if how == "right_semi" else [1, 2, 4]
        _assert_same_rows(got_f, right.take(want_f))
        assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("how", ["right_semi", "right_anti"])
def test_right_semi_anti_parquet_runtime_filter_and_nested_probe(tmp_path, how):
    import os
    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    import pyarrow.parquet as pq

    probe_path = tmp_path / f"probe_{how}.parquet"
    # 4 row groups: [0..255], [256..511], [512..767], [768..1023]
    pq.write_table(
        pa.table({
            "k": pa.array(range(1024), pa.int64()),
            "lv": pa.array([i * 2 for i in range(1024)], pa.int64()),
        }),
        probe_path,
        row_group_size=256,
        write_statistics=True,
    )
    # Build side only touches keys in group 2 ([512..767]), plus an unmatched key and NULL.
    right_tbl = pa.table({
        "k": pa.array([600, None, 2000, 610, 600], pa.int64()),
        "rv": pa.array([1, 2, 3, 4, 5], pa.int64()),
    })
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        res = (
            s.scan_parquet(probe_path)
            .join(s.from_arrow(right_tbl), on="k", how=how)
            .collect(profile=True)
        )
        got = pa.table(res)
        if how == "right_semi":
            assert got.to_pydict() == {"k": [600, 610, 600], "rv": [1, 4, 5]}
        else:
            assert got.to_pydict() == {"k": [None, 2000], "rv": [2, 3]}
        scan_op = next(op for op in res.profile.operators if op["name"] == "ParquetScan")
        # Only row group 2 overlaps [600, 610, 2000] (or pruning keys skip groups 0, 1, 3).
        assert scan_op["row_groups_total"] == 4 and scan_op["row_groups_pruned"] == 3
        del res

        # Outer inner join above right_semi/right_anti must NOT misroute its runtime filter
        # onto the inner join's probe (left) side.
        outer_build = pa.table({"rv": pa.array([1, 2, 3, 5], pa.int64()), "tag": [10, 20, 30, 50]})
        chained = (
            s.scan_parquet(probe_path)
            .join(s.from_arrow(right_tbl), on="k", how=how)
            .join(s.from_arrow(outer_build), on="rv", how="inner")
            .select("k", "rv", "tag")
            .sort("rv")
            .collect()
        )
        got_chain = pa.table(chained)
        if how == "right_semi":
            assert got_chain.to_pydict() == {"k": [600, 600], "rv": [1, 5], "tag": [10, 50]}
        else:
            assert got_chain.to_pydict() == {"k": [None, 2000], "rv": [2, 3], "tag": [20, 30]}

        # Empty and all-null build side with Parquet probe scan.
        for empty_keys, exp_anti_rows in [([], 0), ([None, None], 2)]:
            b = pa.table({"k": pa.array(empty_keys, pa.int64()), "rv": pa.array(range(len(empty_keys)), pa.int64())})
            r = s.scan_parquet(probe_path).join(s.from_arrow(b), on="k", how=how).collect(profile=True)
            assert pa.table(r).num_rows == (0 if how == "right_semi" else exp_anti_rows)
            sc = next(op for op in r.profile.operators if op["name"] == "ParquetScan")
            assert sc["rows_in"] == 0 and sc["io_reads"] == 0
            del r

        # Shared filtered Parquet scan prefix probed by two branches under a join root:
        # SharedPlanner must keep both probe scans unshared so each gets its own runtime
        # filter instead of materializing one unpruned shared scan.
        shared_probe = s.scan_parquet(probe_path).filter(qe.col("lv") >= 0)
        build_a = pa.table({
            "k": pa.array([10, 2000, 20, 2001], pa.int64()),
            "rv": pa.array([1, 2, 3, 5], pa.int64()),
        })
        build_b = pa.table({
            "k": pa.array([900, 3000, 910, 3001], pa.int64()),
            "rv": pa.array([1, 2, 4, 6], pa.int64()),
        })
        branch_a = shared_probe.join(s.from_arrow(build_a), on="k", how=how)
        branch_b = shared_probe.join(s.from_arrow(build_b), on="k", how=how)
        joined = branch_a.join(branch_b, on="rv", how="full").collect(profile=True)
        got_shared = pa.table(joined).sort_by([("rv", "ascending"), ("rv_right", "ascending")])
        if how == "right_semi":
            assert got_shared.to_pydict() == {
                "k": [10, 20, None],
                "rv": [1, 3, None],
                "k_right": [900, None, 910],
                "rv_right": [1, None, 4],
            }
        else:
            assert got_shared.to_pydict() == {
                "k": [2000, 2001, None],
                "rv": [2, 5, None],
                "k_right": [3000, None, 3001],
                "rv_right": [2, None, 6],
            }
        scans = [op for op in joined.profile.operators if op["name"] == "ParquetScan"]
        assert len(scans) == 2
        assert all(op["row_groups_total"] == 4 and op["row_groups_pruned"] == 3 for op in scans)
        del joined
        assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("how", ["right_semi", "right_anti"])
def test_spilled_right_semi_anti_against_duckdb(tmp_path, how):
    duckdb = pytest.importorskip("duckdb")
    n = 60_000
    build = pa.record_batch({
        "k": pa.array([i % 37 if i % 11 else None for i in range(n)], pa.int64()),
        "v": pa.array(range(n), pa.int64()),
    })
    probe = pa.record_batch({
        "k": pa.array([i for i in range(20)] + [None], pa.int64()),
        "u": pa.array([i * 1000 for i in range(20)] + [0], pa.int64()),
    })
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("p", probe)
        db.register("r", build)
        op = "EXISTS" if how == "right_semi" else "NOT EXISTS"
        expected = db.sql(
            f"SELECT r.k, r.v FROM r WHERE {op} (SELECT 1 FROM p WHERE p.k = r.k AND p.u > r.v) ORDER BY r.v"
        ).to_arrow_table()
    with make_runtime(cpu_threads=2, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        joined = s.from_arrow(probe).join(
            s.from_arrow(build), "k", how=how, filter=qe.col("u") > qe.col("v")
        )
        got = pa.table(joined.stream(memory_limit="4 MiB")).sort_by("v")
        assert got.equals(expected)
        assert rt.stats()["peak_spilled_bytes"] > 0 and not rt.stats()["spilled_bytes"]
        assert not list(tmp_path.iterdir())
