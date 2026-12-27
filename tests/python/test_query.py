import gc
import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def inputs():
    return pa.record_batch({"x": pa.array([1, 600, None, 3], type=pa.int64()),
                            "y": pa.array([10, 20, 30, None], type=pa.int64())})


def test_literal_query_and_reuse():
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="2 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="1 MiB") as session:
            q = session.from_arrow(inputs()).filter(qe.col("x") < 512).select(
                (qe.col("x") + qe.col("y")).alias("value"))
            assert pa.table(q.collect()).to_pydict() == {"value": [11, None]}
            assert pa.table(q.collect()).to_pydict() == {"value": [11, None]}
            r = q.select(qe.col("value").sum().alias("sum"),
                         qe.col("value").count().alias("count"), qe.count_rows().alias("rows")).collect()
    assert pa.table(r).to_pydict() == {"sum": [11], "count": [1], "rows": [2]}
    assert r.num_rows == 1


def test_sparse_filtered_table_collect_fits_small_budget():
    x = [1] * 32775
    x[0], x[32767], x[32774] = -1, -2, -3
    schema = pa.schema([pa.field("x", pa.int64(), nullable=False),
                        pa.field("y", pa.int64(), nullable=False)])
    batch = pa.record_batch([pa.array(x), pa.array([10] * len(x))], schema=schema)
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="4 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="64 KiB") as session:
            result = session.from_arrow(batch).filter(qe.col("x") < 0).select(
                (qe.col("x") + qe.col("y")).alias("value")).collect(max_contexts=1)
    assert pa.table(result).to_pydict() == {"value": [9, 8, 7]}
    stats = runtime.stats()
    assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0
    assert stats["imported_logical_bytes"] == 0
    assert 0 < stats["held_bytes"] < 64 * 1024
    assert stats["peak_held_bytes"] >= stats["held_bytes"]
    assert 0 < stats["peak_working_bytes"] <= stats["peak_reserved_bytes"] <= 64 * 1024
    del result
    released = runtime.stats()
    assert released["held_bytes"] == 0
    for key in ("peak_working_bytes", "peak_reserved_bytes", "peak_held_bytes"):
        assert released[key] == stats[key]


@pytest.mark.parametrize("streaming", [False, True], ids=["collect", "stream"])
def test_required_filtered_sum_fits_small_budget(streaming):
    x = [0, 1, 2, 3] * 8192 + [0]
    schema = pa.schema([pa.field("x", pa.int64(), nullable=False),
                        pa.field("y", pa.int64(), nullable=False)])
    batch = pa.record_batch([pa.array(x), pa.array([7] * len(x))], schema=schema)
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="4 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="64 KiB") as session:
            query = session.from_arrow(batch).filter(qe.col("x") < 2).select(
                (qe.col("x") + qe.col("y")).sum().alias("total"))
            if streaming:
                with query.stream(max_contexts=1) as stream:
                    batches = list(stream)
                assert len(batches) == 1
                result = batches[0]
            else:
                result = query.collect(max_contexts=1)
    # Read after closing both owners, including the final partial input batch.
    arrow_result = pa.record_batch(result) if streaming else pa.table(result)
    assert arrow_result.to_pydict() == {"total": [122887]}
    assert runtime.stats()["working_live_bytes"] == 0
    assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("values", [[], [None, None]])
def test_empty_and_all_null_sum(values):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"x": pa.array(values, type=pa.int64())}))
        result = q.select(qe.col("x").sum().alias("x"), qe.col("x").count().alias("n")).collect()
        assert pa.table(result).to_pydict() == {"x": [None], "n": [0]}


def test_overflow_boolean_and_sliced_input():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        batch = pa.record_batch({"x": pa.array([9, 2**63-2, None], type=pa.int64()),
                                 "b": pa.array([False, True, None])}).slice(1)
        result = session.from_arrow(batch).select((qe.col("x") + 1).alias("x"), (qe.col("b") == True).alias("b")).collect()
        assert pa.table(result).to_pydict() == {"x": [2**63-1, None], "b": [True, None]}
        with pytest.raises(ValueError, match=r"integer overflow: a result of \+"):
            session.from_arrow(batch).select(qe.col("x") + 2).collect()
        with pytest.raises(TypeError):
            bool(qe.col("x") < 1)


def test_exact_q6_from_arrow():
    from tpch_fixture import q6_input, q6_filtered
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        selected = q6_filtered(session.from_arrow(q6_input().to_batches()[0]))
        revenue = qe.col("l_extendedprice") * qe.col("l_discount")
        result = selected.select(revenue.sum().alias("revenue"), qe.count_rows().alias("rows")).collect()
        table = pa.table(result)
        assert table.schema.field("revenue").type == pa.decimal128(38, 4)
        assert table.to_pydict() == {"revenue": [Decimal("19.0000")], "rows": [3]}
        empty = selected.filter(qe.col("l_quantity") < Decimal("-1")).select(revenue.sum().alias("revenue")).collect()
        assert pa.table(empty).to_pydict() == {"revenue": [None]}
        grouped = pa.table(selected.group_by("l_shipdate").agg(revenue.sum().alias("revenue")).collect()).sort_by("l_shipdate")
        assert grouped.to_pydict() == {"l_shipdate": [dt.date(1994, 1, 1), dt.date(1994, 12, 31)],
                                      "revenue": [Decimal("5.0000"), Decimal("14.0000")]}
    assert pa.table(result).column("revenue").to_pylist() == [Decimal("19.0000")]


def test_decimal_mixed_scale_cancellation():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(pa.record_batch({
            "x": pa.array([Decimal("18000000000000000000000000000000000000"),
                           Decimal("-18000000000000000000000000000000000000")], type=pa.decimal128(38, 0)),
            "y": pa.array([Decimal("-9000000000000000000000000000000000000.0"),
                           Decimal("9000000000000000000000000000000000000.0")], type=pa.decimal128(38, 1)),
        }))
        result = pa.table(source.select((qe.col("x") + qe.col("y")).alias("xy"),
                                       (qe.col("y") + qe.col("x")).alias("yx")).collect())
        expected = [Decimal("9000000000000000000000000000000000000.0"),
                    Decimal("-9000000000000000000000000000000000000.0")]
        assert result.to_pydict() == {"xy": expected, "yx": expected}
        assert result.schema.field("xy").type == pa.decimal128(38, 1)


def test_decimal_nested_null_propagation():
    maximum = Decimal("99999999999999999999999999999999999999")
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(pa.record_batch({
            "x": pa.array([maximum, Decimal("3")], type=pa.decimal128(38, 0)),
            "y": pa.array([None, Decimal("4")], type=pa.decimal128(38, 0)),
        }))
        product = qe.col("x") * Decimal("2")
        for expression in (product + qe.col("y"), qe.col("y") + product):
            assert pa.table(source.select(expression.alias("z")).collect()).to_pydict() == {
                "z": [None, Decimal("10")]}
        # Nulls also suppress checked work below a comparison and in an aggregate.
        assert pa.table(source.select(((product + qe.col("y")) < Decimal("20")).alias("z")).collect()).to_pydict() == {
            "z": [None, True]}
        assert pa.table(source.select((product + qe.col("y")).sum().alias("z")).collect()).to_pydict() == {"z": [Decimal("10")]}
        with pytest.raises(ValueError):
            source.select(product).collect()


def test_decimal_budget_failure_and_retained_result():
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="4 MiB") as runtime, qe.Session(
            runtime, query_memory_limit="1 MiB") as session:
        source = session.from_arrow(pa.record_batch({"x": pa.array([Decimal("1.00")] * 4096,
                                                                    type=pa.decimal128(15, 2))}))
        query = source.select(((qe.col("x") + Decimal("1")) * Decimal("2")).alias("y"))
        with pytest.raises(qe.ResourceLimitError):
            query.collect(memory_limit="16 KiB", max_contexts=1)
        assert runtime.stats()["active_reserved_bytes"] == runtime.stats()["working_live_bytes"] == 0
        retained = query.collect(max_contexts=1)
        nulls = session.from_arrow(pa.record_batch({"x": pa.array([None, None], type=pa.decimal128(15, 2))}))
        summary = pa.table(nulls.select(qe.col("x").sum().alias("sum"), qe.col("x").count().alias("count")).collect())
        assert summary.to_pydict() == {"sum": [None], "count": [0]}
        grouped = pa.table(source.group_by("x").agg(qe.count_rows().alias("n")).collect())
        assert grouped.to_pydict() == {"x": [Decimal("1.00")], "n": [4096]}
        assert grouped.schema.field("x").type == pa.decimal128(15, 2)
    assert pa.table(retained).to_pydict() == {"y": [Decimal("4.00")] * 4096}


def test_decimal_scales_and_checked_failures():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": pa.array([Decimal("1.25"), None, Decimal("-1.25"), Decimal("0.05")],
                                                          type=pa.decimal128(6, 2))}))
        result = pa.table(query.select((qe.col("x") + Decimal("0.5")).alias("add"),
            (qe.col("x") * Decimal("2.00")).alias("mul"), (qe.col("x") == Decimal("1.2500")).alias("eq")).collect())
        assert result.schema.field("add").type == pa.decimal128(7, 2)
        assert result.schema.field("mul").type == pa.decimal128(10, 4)
        assert result.to_pydict() == {"add": [Decimal("1.75"), None, Decimal("-0.75"), Decimal("0.55")],
            "mul": [Decimal("2.5000"), None, Decimal("-2.5000"), Decimal("0.1000")], "eq": [True, None, False, False]}
        constant = pa.table(query.select(qe.lit(Decimal("0.0500")).alias("d")).collect())
        assert constant.schema.field("d").type == pa.decimal128(4, 4)
        assert constant.column("d").to_pylist() == [Decimal("0.0500")] * 4
        maximum = Decimal("99999999999999999999999999999999999999")
        for expression in (qe.lit(maximum) + Decimal("1"), qe.lit(maximum) * Decimal("2")):
            with pytest.raises(ValueError):
                query.select(expression).collect()
        partials = session.from_arrow(pa.table({"x": pa.array([maximum, maximum,
            Decimal("-99999999999999999999999999999999999999")], type=pa.decimal128(38, 0))}))
        assert pa.table(partials.select(qe.col("x").sum().alias("s")).collect()).to_pydict() == {"s": [maximum]}
        overflow = session.from_arrow(pa.table({"x": pa.array([maximum] * 4, type=pa.decimal128(38, 0))}))
        with pytest.raises(ValueError):
            overflow.select(qe.col("x").sum()).collect()
        filtered = session.from_arrow(pa.table({"x": pa.array([maximum, Decimal("2")], type=pa.decimal128(38, 0)), "keep": [0, 1]}))
        result = filtered.filter(qe.col("keep") == 1).select(((qe.col("x") * Decimal("2")) + Decimal("1")).alias("x")).collect()
        assert pa.table(result).to_pydict() == {"x": [Decimal("5")]}
        poisoned_null = pa.Array.from_buffers(pa.decimal128(38, 0), 1, [pa.py_buffer(b"\0"),
            pa.py_buffer((10**38 - 1).to_bytes(16, "little", signed=True))])
        nulls = session.from_arrow(pa.table({"x": poisoned_null})).select((qe.col("x") * Decimal("2")).alias("x")).collect()
        assert pa.table(nulls).to_pydict() == {"x": [None]}
        for literal in (Decimal("NaN"), Decimal("Infinity"), Decimal("1e38")):
            with pytest.raises(ValueError):
                qe.lit(literal)


def test_date32_ranges_grouping_and_literals():
    dates = [dt.date(1969, 12, 31), dt.date(1994, 1, 1), None,
             dt.date(1994, 12, 31), dt.date(1995, 1, 1), dt.date(1994, 1, 1)]
    batch = pa.record_batch({"day": pa.array([dt.date(2000, 1, 1)] + dates, type=pa.date32()),
                             "value": [0, 9, 5, 7, 8, 10, 2]}).slice(1)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch)
        selected = query.filter(qe.col("day") >= dt.date(1994, 1, 1)).filter(
            qe.col("day") < dt.date(1995, 1, 1))
        result = selected.select(qe.col("day"), qe.col("value")).collect()
        assert pa.table(result).schema.field("day").type == pa.date32()
        assert pa.table(result).to_pydict() == {"day": [dates[1], dates[3], dates[5]], "value": [5, 8, 2]}
        grouped = pa.table(selected.group_by("day").agg(qe.col("value").sum().alias("sum")).collect())
        assert grouped.sort_by("day").to_pydict() == {
            "day": [dt.date(1994, 1, 1), dt.date(1994, 12, 31)], "sum": [7, 8]}
        assert pa.table(query.select((qe.col("day") <= dt.date(1970, 1, 1)).alias("before")).collect()).to_pydict() == {
            "before": [True, False, None, False, False, False]}
        constant = query.select(qe.lit(dt.date(1969, 12, 31)).alias("day")).collect()
        assert pa.table(constant).to_pydict() == {"day": [dt.date(1969, 12, 31)] * 6}
        for expr in (qe.col("day").sum(), qe.col("day") + qe.col("day"), qe.col("day") == 0):
            with pytest.raises(TypeError):
                query.select(expr)
        with pytest.raises(TypeError):
            query.select(qe.col("day") == dt.datetime(1994, 1, 1))
    assert pa.table(result).column("day").to_pylist() == [dates[1], dates[3], dates[5]]


def test_date32_full_storage_range():
    dates = pa.array([-2147483648, -1, 0, 2147483647], type=pa.int32()).cast(pa.date32())
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"day": dates}))
        result = pa.table(query.filter(qe.col("day") < dt.date(1970, 1, 1)).collect())
        assert result.column("day").cast(pa.int32()).to_pylist() == [-2147483648, -1]
        result = pa.table(query.filter(qe.col("day") > dt.date(1970, 1, 1)).collect())
        assert result.column("day").cast(pa.int32()).to_pylist() == [2147483647]
        grouped = session.from_arrow(pa.record_batch({"day": pa.array(
            [dt.date(1970, 1, 1), None, dt.date(1970, 1, 1), None], type=pa.date32())}))
        result = pa.table(grouped.group_by("day").agg(qe.count_rows().alias("rows")).collect()).sort_by("day")
        assert result.to_pydict() == {"day": [dt.date(1970, 1, 1), None], "rows": [2, 2]}


def test_integer_range_comparisons():
    batch = pa.record_batch({"x": pa.array([-2**63, -1, 0, 1, 2**63 - 1, None], type=pa.int64())})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        result = session.from_arrow(batch).select((qe.col("x") <= 0).alias("le"),
            (qe.col("x") >= 0).alias("ge"), (qe.col("x") > 0).alias("gt")).collect()
        assert pa.table(result).to_pydict() == {
            "le": [True, True, True, False, False, None],
            "ge": [False, False, True, True, True, None],
            "gt": [False, False, False, True, True, None]}


def test_boolean_comparisons_of_composed_expressions():
    batch = pa.record_batch({"x": pa.array([99, -2, 0, 3, None, 8], type=pa.int64()),
                             "b": [True, True, False, True, False, None]}).slice(1)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch)
        x, b = qe.col("x"), qe.col("b")
        comparison = x < 1
        result = pa.table(query.select((qe.lit(True) == b).alias("literal"),
            (b == comparison).alias("mixed"), (comparison == (x <= 3)).alias("computed")).collect())
        assert result.to_pydict() == {
            "literal": [True, False, True, False, None],
            "mixed": [True, False, False, None, None],
            "computed": [True, True, False, None, True],
        }
        assert pa.table(query.filter(b == comparison).select(x).collect()).to_pydict() == {"x": [-2]}


def test_multiplication_and_overflow():
    batch = pa.record_batch({
        "x": pa.array([99, 2, None, -3, 4, -(2**62), 2**62 - 1, 2**32], type=pa.int64()),
        "y": pa.array([99, 5, 9, -7, None, 2, 2, -(2**31)], type=pa.int64()),
        "b": [True] * 8,
    }).slice(1)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch)
        product = qe.col("x") * qe.col("y")
        result = query.select(product.alias("product"), (2 * qe.col("x")).alias("twice")).collect()
        assert pa.table(result).to_pydict() == {
            "product": [10, None, 21, None, -(2**63), 2**63 - 2, -(2**63)],
            "twice": [4, None, -6, 8, -(2**63), 2**63 - 2, 2**33],
        }
        assert pa.table(query.select(product.sum().alias("sum")).collect()).to_pydict() == {
            "sum": [29 - 2**63]}
        with pytest.raises(ValueError, match=r"integer overflow: a result of \* does not fit into int64"):
            query.select(product * qe.col("y")).collect()
        with pytest.raises(TypeError):
            query.select(qe.col("b") * qe.col("b"))
    assert pa.table(result).column("product").to_pylist() == [
        10, None, 21, None, -(2**63), 2**63 - 2, -(2**63)]


def test_stream_iteration_and_retained_batches():
    runtime = make_runtime(memory_limit="64 KiB")
    session = qe.Session(runtime, query_memory_limit="32 KiB")
    q = session.from_arrow(inputs()).select((qe.col("x") + 1).alias("x"))
    with q.stream() as stream:
        batches = list(stream)
    session.close(); runtime.close()
    assert pa.record_batch(batches[0]).to_pydict() == {"x": [2, 601, None, 4]}
    del batches
    gc.collect()
    assert runtime.stats()["held_bytes"] == 0


@pytest.mark.parametrize("size", [0, -1, "1MB", "1.5MiB", "MiB", "0 KiB", 2**64])
def test_invalid_sizes(size):
    with pytest.raises((ValueError, OverflowError)):
        make_runtime(memory_limit=size)


@pytest.mark.parametrize("size", [True, 1.2])
def test_invalid_size_types(size):
    with pytest.raises(TypeError):
        make_runtime(memory_limit=size)


def test_runtime_spill_directory_access(tmp_path):
    directory = tmp_path / "runs"
    directory.mkdir()
    link = tmp_path / "link"
    link.symlink_to(directory, target_is_directory=True)
    # Some systems have their temporary directory behind a link. The message names
    # the link and the path that works, also if the link is not the last part.
    for path, resolved in ((link, directory), (link / "below", directory / "below")):
        with pytest.raises(OSError) as error:
            qe.Runtime(spill_directory=path)
        assert f"{link} is a link" in str(error.value)
        assert str(error.value).endswith(str(resolved.resolve()))
    assert not (directory / "below").exists()
    qe.Runtime(spill_directory=(link / "below").resolve()).close()
    # No path to suggest: these links do not lead to a directory.
    (tmp_path / "file").write_text("")
    for name, target in (("broken", "nowhere"), ("to_file", "file")):
        (tmp_path / name).symlink_to(tmp_path / target)
        with pytest.raises(OSError, match=f"{name} is a link$"):
            qe.Runtime(spill_directory=tmp_path / name)
    (directory / "below").rmdir()
    directory.chmod(0o500)
    try:
        import os
        if not os.access(directory, os.W_OK):
            with pytest.raises(OSError, match="spill"):
                qe.Runtime(spill_directory=directory)
    finally:
        directory.chmod(0o700)
    with qe.Runtime(spill_directory=directory, max_spill_bytes=1) as runtime, qe.Session(runtime) as session:
        assert pa.table(session.from_arrow(inputs()).sort("x").limit(1).collect())["x"][0].as_py() == 1
        assert runtime.stats()["total_spilled_bytes"] == 0
        assert list(directory.iterdir()) == []


def test_runtime_non_ascii_spill_directory(tmp_path):
    directory = tmp_path / "café_runs"
    with qe.Runtime(cpu_threads=1, spill_directory=directory) as runtime, qe.Session(runtime) as session:
        assert directory.is_dir()
        assert list(tmp_path.iterdir()) == [directory]
        data = pa.table({"x": list(range(50_000, 0, -1)), "pad": ["a" * 64] * 50_000})
        out = pa.table(session.from_arrow(data).sort("x").stream(memory_limit="2 MiB"))
        assert out["x"][:3].to_pylist() == [1, 2, 3]
        assert runtime.stats()["total_spilled_bytes"] > 0
        assert list(directory.iterdir()) == []
