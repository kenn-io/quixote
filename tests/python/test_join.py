"""Hash join contracts through the Arrow and query APIs."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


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
        join = q.join(q, left_on="k", right_on="k")
        with pytest.raises(qe.ResourceLimitError):
            join.collect(memory_limit="256 KiB")
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert runtime.stats()["working_live_bytes"] == 0
        assert pa.table(join.select(qe.col("k_right").sum()).collect())[0][0].as_py() == 199990000


def test_string_build_budget_failure_releases_buffers():
    build = pa.record_batch({"k": ["skip", "a" * (1 << 19), "ok"]}).slice(1)
    probe = pa.record_batch({"k": ["ok", "skip"]})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        join = session.from_arrow(probe).join(session.from_arrow(build), "k", how="semi")
        with pytest.raises(qe.ResourceLimitError):
            join.collect(memory_limit="256 KiB")
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert pa.table(join.collect())["k"].to_pylist() == ["ok"]


def test_cancel_duplicate_probe_keeps_delivered_batch():
    # One tiny input batch per probe row keeps the producer behind the stream.
    probe = pa.table({"k": ["a"] * 12, "id": range(12)})
    build = pa.record_batch({"k": ["a"] * 5, "v": range(5)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.Table.from_batches(probe.to_batches(max_chunksize=1)))
        with left.join(session.from_arrow(build), "k").stream(memory_limit="2 MiB") as stream:
            first = next(stream)
            session.cancel()
            with pytest.raises(qe.CancelledError):
                next(stream)
        assert pa.record_batch(first)["v"].to_pylist() == [0, 1, 2, 3, 4]
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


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
        result = pa.table(q.join(q, left_on=["d", "day"], right_on=["d", "day"], how="left", suffix="_r").collect())
    assert result.schema.metadata == schema.metadata
    assert result.schema.field("v_r").metadata == schema.field("v").metadata
    assert result.schema.field("v_r").nullable
    assert result["v_r"].to_pylist() == [True, False, None]
    assert result["d_r"].to_pylist() == batch["d"].to_pylist()


@pytest.mark.parametrize("tables", ["a LEFT JOIN b ON a.k = b.k", "b RIGHT JOIN a ON a.k = b.k", "a LEFT JOIN b USING (k)", "b RIGHT JOIN a USING (k)"])
def test_columns_of_rows_without_a_match_keep_their_metadata(tables):
    """Such a join is planned as an anti join, and the columns of b are NULLs from nowhere then."""
    here = pa.schema([pa.field("k", pa.int64(), nullable=False, metadata={"id": "left"}), pa.field("x", pa.float64(), metadata={"unit": "m"})], metadata={"table": "a"})
    there = pa.schema([
        pa.field("k", pa.int64(), nullable=False, metadata={"id": "right"}),
        pa.field("y", pa.int32(), nullable=False, metadata={"unit": "s"}),
        pa.field("plain", pa.string()),
        pa.field("s", pa.struct([pa.field("f", pa.int64(), metadata={"unit": "kg"})]), metadata={"note": "struct"}),
    ], metadata={"table": "b"})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("a", pa.table([[1, 2], [0.5, 1.5]], schema=here))
        session.register("b", pa.table([[1, 3], [7, 8], ["t", "u"], [{"f": 3}, {"f": 4}]], schema=there))
        query = session.sql(f"SELECT * FROM {tables} WHERE b.k IS NULL")
        assert "anti join" in query.explain()
        alone = pa.table(query.collect())
        joined = pa.table(session.sql(f"SELECT * FROM {tables}").collect())
    assert alone.schema.equals(joined.schema, check_metadata=True)
    assert alone.schema.field("y").metadata == {b"unit": b"s"} and alone.schema.field("y").nullable
    assert alone.num_rows == 1 and alone["y"].null_count == alone["s"].null_count == 1 and alone["x"].to_pylist() == [1.5]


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
        query = scan.join(scan, left_on="k", right_on="k", how="left")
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


def test_semi_build_discards_unused_payload():
    batch = pa.record_batch({"k": range(1024), "unused": ["x" * 1024] * 1024})
    right = pa.Table.from_batches([batch] * 16)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.record_batch({"k": [1, None, 1024]}))
        # Filtering materializes the selected UTF-8 column in the working budget.
        build = session.from_arrow(right).filter(qe.col("k") < 900)
        result = left.join(build, "k", how="semi").collect(memory_limit="5 MiB")
        assert pa.table(result)["k"].to_pylist() == [1]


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
    # With a key far away, its index needs more than half of 4 MiB.
    build = pa.record_batch({"k": [*range(4095), 10**12]})
    with make_runtime(cpu_threads=4, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        shared = session.from_arrow(reader)
        right = session.from_arrow(pa.Table.from_batches([build] * 15))  # With 16, a step copies small ones into one.
        probe = shared.join(right, "k", how="semi")
        result = probe.join(shared, "k", how="semi").sort("k").collect(
            max_contexts=16, memory_limit=limit, profile=True
        )
        # The first join takes 15 build batches and one combined probe batch.
        join = next(op for op in result.profile.operators if op["name"] == "HashJoin")
        assert join["batches_in"] == 16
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


def batches(keys, dtype, name, size):
    column = pa.array([b"prefix", *keys, b"suffix"], type=dtype)
    table = pa.table({name: range(len(column)), "k": column}).slice(1, len(keys))
    return pa.Table.from_batches(table.to_batches(max_chunksize=size), schema=table.schema)


@pytest.mark.parametrize("quota", ["4 KiB", "8 MiB"])
def test_spilled_binary_duplicates_and_quota_failure(tmp_path, quota):
    keys = [bytes([i]) * 16384 for i in range(40)]
    build = batches([*keys, keys[3], None, keys[3]], pa.binary(), "b", 5)
    probe = batches([keys[3], keys[-1], None], pa.binary(), "p", 2)
    with (
        make_runtime(cpu_threads=2, spill_directory=tmp_path, max_spill_bytes=quota) as runtime,
        qe.Session(runtime) as session,
    ):
        query = session.from_arrow(probe).join(session.from_arrow(build), "k").select("b")
        if quota == "4 KiB":
            with pytest.raises(qe.ResourceLimitError, match="spill"):
                query.collect(memory_limit="1 MiB")
        else:
            result = pa.table(query.stream(memory_limit="1 MiB"))
            assert sorted(result["b"].to_pylist()) == [4, 40, 41, 43]
            assert runtime.stats()["total_spilled_bytes"] > 0
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("phase", ["build", "probe", "output"])
@pytest.mark.parametrize("key_type", [pa.uint64(), pa.int32(), pa.date64()])
def test_cancel_spilled_join(tmp_path, phase, key_type):
    import threading

    entered, release = threading.Event(), threading.Event()
    start = 2**63 if key_type == pa.uint64() else -2048
    # Keys so far apart need a hash table, which does not fit.
    batch = pa.record_batch({"k": pa.array(range(start, start + 4096 * 100_000, 100_000), key_type)})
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


def spill_write_tables():
    # Partitions flush many times, with uneven sizes, nulls and strings.
    n = 800000
    build = pa.table({"k": [None if i % 509 == 0 else 7 if i % 11 == 0 else i for i in range(n)],
                      "v": [None if i % 13 == 0 else f"build-{i}" for i in range(n)]})
    probe = pa.table({"k": [None if i % 211 == 0 else i * 3 for i in range(n)],
                      "u": [f"probe-{i}" for i in range(n)]})
    return probe, build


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


def test_stable_sort_after_join_keeps_probe_and_duplicate_order():
    rows = 70000
    probe = pa.table({"k": pa.array([1] * rows), "seq": range(rows)})
    build = pa.table({"k": [1, 1], "tag": [2, 1]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        rows_in_order = session.from_arrow(probe).join(session.from_arrow(build), "k").sort("k")
        result = pa.table(rows_in_order.limit(12, offset=65533).stream())
    assert result["seq"].to_pylist() == [i // 2 for i in range(65533, 65545)]
    assert result["tag"].to_pylist() == [[2, 1][i % 2] for i in range(65533, 65545)]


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
        joined = branch_a.join(branch_b, left_on="rv", right_on="rv", how="full").collect(profile=True)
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
