"""Nested Arrow arrays through the query, expression and spill interfaces."""

from decimal import Decimal
import os

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import quixote as qe


def batch():
    # All three levels have a nonzero offset. A null parent hides a live list.
    items = pa.array([100, 99, 10, None, 20, 30], pa.int64()).slice(1)
    lists = pa.ListArray.from_arrays([0, 1, 3, 4, 4, 5], items).slice(1)
    structs = pa.StructArray.from_arrays(
        [lists], names=["xs"], mask=pa.array([False, True, False, False])
    )
    return pa.record_batch({"id": [2, 0, 1], "s": structs.slice(1)})


def test_nested_roundtrip():
    source = batch()
    extra = [
        pa.array(
            [[{"v": "é", "d": Decimal("4.12")}, None], None, []],
            pa.large_list(pa.struct([("v", pa.string()), ("d", pa.decimal128(8, 2))])),
        ),
        pa.array([None, [[1, None], [], None], []], pa.list_(pa.list_(pa.int64()))),
    ]
    source = pa.record_batch([*source.columns, *extra], names=["id", "s", "large", "lists"])
    with qe.Runtime() as rt, qe.Session(rt) as session:
        q = session.from_arrow(source)
        result = pa.table(q.stream()).to_batches()[0]
        assert result.equals(source)
        for before, after in zip(source.columns, result.columns, strict=True):
            assert [b.address if b and b.size else None for b in after.buffers()] == [
                b.address if b and b.size else None for b in before.buffers()
            ]
        pulls = []

        def batches():
            pulls.append(True)
            yield source.slice(0, 0)
            yield source

        q = session.from_arrow(pa.RecordBatchReader.from_batches(source.schema, batches()))
        typ = q.schema.fields[1].type
        assert typ == qe.Type.struct([qe.Field("xs", qe.Type.list_(qe.Type.int64))])
        assert typ.fields[0].type.value_field.name == "item"
        assert typ.fields[0].type.value_type == qe.Type.int64
        assert q.schema.fields[2].type.id == qe.TypeId.LARGE_LIST
        assert not pulls
        assert pa.table(q.union_all(q).collect()).equals(pa.Table.from_batches([source, source]))


def test_nested_limits():
    t = qe.Type.int64
    for _ in range(32):
        t = qe.Type.large_list(t)
    with pytest.raises(ValueError, match="depth"):
        qe.Type.list_(t)
    f = qe.Field("x", qe.Type.int64)
    for fields in ([f, f], [], [qe.Field("", t)]):
        with pytest.raises(ValueError):
            qe.Type.struct(fields)


def test_nested_expressions():
    typ = pa.list_(pa.int64())
    arr = pa.array([[1, None], None, [], [2], [None]], typ)
    source = pa.table(
        {
            "xs": arr,
            "ys": pa.array([[1, None], [], [], None, [1]], typ),
            "n": pa.array([2, 0, None, None, 1], pa.int64()),
        }
    )
    x, y, n = map(qe.col, source.column_names)
    with qe.Runtime() as rt, qe.Session(rt) as session, duckdb.connect(config={"threads": 1}) as db:
        db.register("t", source)
        exprs = [
            x.list_length(),
            x.list_element(0),
            x.list_element(-1),
            x.list_element(10),
            x.list_contains(n),
            x.is_null(),
            x.is_not_null(),
            x == y,
            x != y,
            qe.coalesce(x, y),
            qe.null_if(x, y),
            qe.if_else(n == 1, x, y),
        ]
        q = session.from_arrow(source.to_batches()[0])
        got = pa.table(q.select(*(e.alias(str(i)) for i, e in enumerate(exprs))).collect())
        want = db.sql("""select len(xs), xs[1], xs[-1], xs[11], list_contains(xs,n),
            xs is null, xs is not null, xs=ys, xs<>ys, coalesce(xs,ys),nullif(xs,ys),
            case when n=1 then xs else ys end from t""").fetchall()
        assert list(zip(*(c.to_pylist() for c in got.columns), strict=True)) == want
        with pytest.raises(TypeError):
            x.list_element(True)
        s = session.from_arrow(batch())
        packed = qe.struct_(payload=qe.col("s").struct_field("xs"), key=qe.col("id"))
        assert pa.table(s.select(packed).collect())[0].to_pylist() == [
            {"payload": None, "key": 2},
            {"payload": [], "key": 0},
            {"payload": [30], "key": 1},
        ]
        with pytest.raises((KeyError, ValueError), match="missing"):
            s.select(qe.col("s").struct_field("missing"))
        bad = qe.struct_(v=qe.lit(1) % 0)
        with pytest.raises(ValueError, match="overflow|modulo"):
            q.select(bad).collect()
        masked = qe.if_else(False, bad, qe.struct_(v=n))
        assert pa.table(q.select(masked.struct_field("v")).collect())[0].equals(source["n"])


def test_nested_relations():
    data = batch()
    with qe.Runtime() as rt, qe.Session(rt) as session:
        q = session.from_arrow(data)
        v = qe.col("s")
        assert pa.table(q.filter(qe.col("id") != 0).sort("id").limit(1, offset=1).collect())[
            1
        ].to_pylist() == [None]
        g = q.group_by("id").agg(v.count().alias("c"), v.any_value().alias("v")).sort("id")
        assert pa.table(g.collect()).to_pydict() == {
            "id": [0, 1, 2],
            "c": [1, 1, 0],
            "v": [{"xs": []}, {"xs": [30]}, None],
        }
        w = q.window(
            qe.row_number().alias("n"),
            qe.rank().alias("r"),
            qe.dense_rank().alias("d"),
            v.lag().alias("p"),
            v.lead().alias("f"),
            order_by="id",
        )
        out = pa.table(w.collect())
        assert out["p"].to_pylist() == [None, {"xs": []}, {"xs": [30]}]
        assert out["f"].to_pylist() == [{"xs": [30]}, None, None]
        assert out["n"].to_pylist() == out["r"].to_pylist() == out["d"].to_pylist() == [1, 2, 3]


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti", "cross"])
def test_nested_join(how):
    lhs = pa.table({"i": [0, 1, 2], "a": batch()[1]})
    rhs = pa.table({"j": [1, 2, 3], "b": pa.array([[], [None], None], pa.large_list(pa.int64()))})
    with qe.Runtime() as rt, qe.Session(rt) as session, duckdb.connect(config={"threads": 1}) as db:
        a, b = session.from_arrow(lhs), session.from_arrow(rhs)
        db.register("l", lhs)
        db.register("r", rhs)
        args = {} if how == "cross" else {"left_on": "i", "right_on": "j"}
        out = pa.table(a.join(b, how=how, **args).collect())
        sql = f"select * from l {how} join r" + ("" if how == "cross" else " on i=j")
        rows = list(zip(*(c.to_pylist() for c in out.columns), strict=True))
        assert sorted(rows, key=repr) == sorted(db.sql(sql).fetchall(), key=repr)


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_nested_parquet_preserves_destination(tmp_path):
    path = tmp_path / "existing.parquet"
    with qe.Runtime() as rt, qe.Session(rt) as session:
        session.from_arrow(pa.table({"x": [1]})).sink_parquet(path)
        original = path.read_bytes()
        bad = pa.table({"dates": pa.array([[0], [1]], pa.list_(pa.date64()))})
        with pytest.raises(ValueError, match="midnight|whole days"):
            session.from_arrow(bad).sink_parquet(path, row_group_rows=1, page_rows=1, overwrite=True)
        assert path.read_bytes() == original


@pytest.mark.parametrize("operator", ["sort", "join"])
@pytest.mark.parametrize("cancel", [False, True])
@pytest.mark.parametrize("map_payload", [False, True])
def test_nested_spill(tmp_path, operator, cancel, map_payload):
    n = 160_000
    payload = pa.array(([[], None, [1, None], [2, 3]] * (n // 4)), pa.list_(pa.int64()))
    if map_payload:
        payload = pa.array([[], None, [(1, None)], [(2, 3)]] * (n // 4), pa.map_(pa.int64(), pa.int64()))
    data = pa.table({"k": range(n), "payload": payload})
    with qe.Runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(data)
        if operator == "sort":
            q = q.sort("k", descending=True)
        else:
            probe = data.rename_columns(["i", "p"])
            q = s.from_arrow(probe).join(q, left_on="i", right_on="k").select("k", "p", "payload")
        with q.stream(memory_limit="4 MiB") as stream:
            if cancel:
                assert next(stream).num_rows > 0
                assert rt.stats()["spilled_bytes"] > 0
                s.cancel()
            else:
                out = pa.table(stream)
                if operator == "sort":
                    assert out.equals(data.take(pa.array(range(n - 1, -1, -1))))
                else:
                    assert out.num_rows == n
                    assert out["payload"].equals(out["p"])
                    assert out["p"].equals(data.take(out["k"])["payload"])
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert (
            stats["spilled_bytes"]
            == stats["working_live_bytes"]
            == stats["active_reserved_bytes"]
            == 0
        )
        assert not list(tmp_path.iterdir())


def test_list_offset_width_and_masked_materialization():
    import mmap
    import struct

    # Only the final byte of the boolean child needs a physical page.
    n = 2**31 + 1
    buf = mmap.mmap(-1, (n + 7) // 8)
    buf[-1] = 1
    child = pa.Array.from_buffers(pa.bool_(), n, [None, pa.py_buffer(buf)])

    def lists(t, offsets, values):
        fmt = "q" if pa.types.is_large_list(t) else "i"
        ends = pa.py_buffer(struct.pack(f"={len(offsets)}{fmt}", *offsets))
        return pa.Array.from_buffers(t, len(offsets) - 1, [None, ends], children=[values])

    with qe.Runtime(memory_limit="16 GiB") as rt, qe.Session(rt) as s:
        large = lists(pa.large_list(pa.bool_()), [0, n], child)
        q = s.from_arrow(pa.record_batch({"l": large}))
        col = qe.col("l")
        out = pa.table(
            q.select(col.list_length().alias("n"), col.list_element(-1).alias("last")).collect()
        )
        assert out.to_pydict() == {"n": [n], "last": [True]}
        t = pa.list_(pa.bool_())
        half = child.slice(0, 2**30)
        q = s.from_arrow(
            pa.record_batch(
                {
                    "a": lists(t, [0, 2**30, 2**30], half),
                    "b": lists(t, [0, 0, 2**30], half),
                    "pick": [True, False],
                }
            )
        )
        wide = qe.if_else(qe.col("pick"), qe.col("a"), qe.col("b"))
        empty = qe.if_else(qe.col("pick"), qe.col("b"), qe.col("a"))
        assert pa.table(q.select(qe.if_else(False, wide, empty)).collect())[0].to_pylist() == [
            [],
            [],
        ]
        # Together they have too many elements for 32-bit offsets, so each row gets a batch of its own.
        with q.select(wide.alias("l")).stream(memory_limit="8 GiB") as rows:
            assert [pc.list_value_length(pa.record_batch(batch)["l"]).to_pylist() for batch in rows] == [[2**30], [2**30]]
        probe = s.from_arrow(pa.record_batch({"k": [1], "v": lists(t, [0, 2**30], half)}))
        build = s.from_arrow(pa.record_batch({"j": [1, 1]}))
        # Both rows of the join in one batch would exceed the 32-bit offsets.
        joined = pa.table(probe.join(build, left_on="k", right_on="j").collect())["v"]
        assert [len(chunk) for chunk in joined.chunks] == [1, 1]
        assert pc.list_value_length(joined).to_pylist() == [2**30, 2**30]


def test_required_child_only_checked_in_live_rows():
    fields = [pa.field("v", pa.int64(), nullable=False)]
    with qe.Runtime() as rt, qe.Session(rt) as session:
        for mask in ([True, False], [False, False]):
            arr = pa.StructArray.from_arrays(
                [pa.array([None, 42])], fields=fields, mask=pa.array(mask)
            )
            if mask[0]:
                q = session.from_arrow(pa.record_batch({"s": arr}))
                assert pa.table(q.select(qe.col("s").struct_field("v")).collect())[
                    0
                ].to_pylist() == [None, 42]
            else:
                with pytest.raises(ValueError, match="non-nullable"):
                    session.from_arrow(pa.record_batch({"s": arr}))


def test_union_checks_nested_schema_and_depth_before_pull():
    def no_batches():
        raise AssertionError("unexpected pull")
        yield

    with qe.Runtime() as rt, qe.Session(rt) as session:

        def reader(t):
            return session.from_arrow(
                pa.RecordBatchReader.from_batches(pa.schema([("x", t)]), no_batches())
            )

        with pytest.raises(ValueError, match="type mismatch"):
            reader(pa.list_(pa.int32())).union_all(reader(pa.list_(pa.int64())))
        deep = pa.int64()
        for _ in range(33):
            deep = pa.list_(deep)
        with pytest.raises(ValueError, match="depth"):
            reader(deep)


def test_list_contains_null_and_literal_width():
    with qe.Runtime() as rt, qe.Session(rt) as s:
        arr = pa.array([None, [], [1, None], [2]], pa.large_list(pa.int16()))
        q = s.from_arrow(pa.record_batch({"v": arr}))
        got = pa.table(
            q.select(
                qe.col("v").list_contains(None).alias("n"),
                qe.col("v").list_contains(1).alias("one"),
            ).collect()
        )
        assert got.to_pydict() == {
            "n": [None, False, None, None],
            "one": [None, False, True, False],
        }


def test_group_spills_nested_any_value(tmp_path):
    n = 48_000
    data = pa.table(
        {
            "k": range(n),
            "v": pa.array(
                [[{"s": "abc", "n": None}], None, []] * (n // 3),
                pa.large_list(pa.struct([("s", pa.string()), ("n", pa.int32())])),
            ),
        }
    )
    with qe.Runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        plan = s.from_arrow(data).group_by("k").agg(qe.col("v").any_value().alias("v"))
        out = pa.table(plan.stream(memory_limit="8 MiB"))
        assert out.equals(data.take(out["k"]))
        assert out.num_rows == n
        assert rt.stats()["total_spilled_bytes"] > 0
        assert rt.stats()["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("how", ["left", "right", "full", "semi", "anti"])
@pytest.mark.parametrize("map_payload", [False, True])
def test_keyed_join_spills_nested_payload(tmp_path, how, map_payload):
    n = 100_000
    values = pa.array([[None], [], None, [4]] * (n // 4), pa.list_(pa.int64()))
    if map_payload:
        values = pa.array([[(1, None)], [], None, [(2, 4)]] * (n // 4), pa.map_(pa.int64(), pa.int64()))
    left = pa.table({"i": range(n), "p": values})
    right = pa.table({"j": range(4, n + 4), "v": values})
    with qe.Runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(left).join(s.from_arrow(right), how=how, left_on="i", right_on="j")
        out = pa.table(q.stream(memory_limit="4 MiB"))
        with duckdb.connect(config={"threads": 1}) as ref:
            ref.register("l", left)
            ref.register("r", right)
            expected = ref.sql(f"select * from l {how} join r on i=j").to_arrow_table()
        order = [(key, "ascending") for key in ("i", "j") if key in out.column_names]
        assert out.sort_by(order).equals(expected.sort_by(order))
        assert rt.stats()["total_spilled_bytes"] > 0
        assert rt.stats()["spilled_bytes"] == rt.stats()["working_live_bytes"] == 0
        assert not list(tmp_path.iterdir())


def test_exported_list_child_retains_its_import_lease():
    source = pa.array([[1, None], None, [], [5]], pa.list_(pa.int64()))
    size = sum(b.size for b in source.buffers() if b is not None)
    with qe.Runtime() as rt, qe.Session(rt) as s:
        result = s.from_arrow(pa.record_batch({"x": source})).collect()
        child = pa.table(result)["x"].chunk(0).values
        del result
        assert rt.stats()["imported_logical_bytes"] == size
        assert child.buffers()[1].address == source.values.buffers()[1].address
        assert child.to_pylist() == [1, None, 5]
        del child
        assert rt.stats()["imported_logical_bytes"] == rt.stats()["held_bytes"] == 0


def test_struct_comparisons_and_nested_list_elements():
    typ = pa.large_list(pa.struct([("label", pa.string()), ("x", pa.list_(pa.int64()))]))
    a = pa.array([[{"label": "a", "x": [1, None]}, None], [None], [], None], typ)
    b = pa.array(
        [[{"label": "a", "x": [1, None]}, None], [{"label": None, "x": None}], [], []], typ
    )
    table = pa.table({"a": a, "b": b})
    x, y = qe.col("a"), qe.col("b")
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        db.register("t", table)
        q = s.from_arrow(table)
        out = pa.table(
            q.select(
                (x == y).alias("eq"),
                (x != y).alias("ne"),
                (x.list_element(0) == y.list_element(0)).alias("first"),
                x.list_element(0).struct_field("x").alias("xs"),
            ).collect()
        )
        expected = db.sql("select a=b, a<>b, a[1]=b[1], a[1].x from t").fetchall()
        assert list(zip(*(col.to_pylist() for col in out.columns), strict=True)) == expected


def test_window_on_empty_nested_stream():
    schema = pa.schema([("k", pa.int64()), ("x", pa.list_(pa.struct([("v", pa.string())])))])
    batches = [pa.record_batch([pa.array([], f.type) for f in schema], schema=schema)]
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.RecordBatchReader.from_batches(schema, batches))
        w = q.window(
            qe.row_number().alias("n"),
            qe.col("x").lag().alias("p"),
            qe.col("x").lead().alias("f"),
            order_by="k",
        )
        result = pa.table(w.stream())
        assert result.num_rows == 0
        assert result.schema.types == [
            *schema.types,
            pa.int64(),
            schema.field("x").type,
            schema.field("x").type,
        ]


def test_nested_schema_metadata_is_accounted_until_release():
    def retained_bytes(name, *, profile=False):
        data = pa.record_batch({"x": pa.array([{name: 1}], pa.struct([(name, pa.int64())]))})
        with qe.Runtime() as rt, qe.Session(rt) as s:
            baseline = rt.stats()["metadata_logical_bytes"]
            result = s.from_arrow(data).collect(profile=profile)
            retained = rt.stats()["metadata_logical_bytes"]
            del result
            assert rt.stats()["metadata_logical_bytes"] == baseline
        assert rt.stats()["metadata_logical_bytes"] == baseline
        return retained - baseline

    assert retained_bytes("v" * 257) >= retained_bytes("v") + 256
    assert retained_bytes("v" * 257, profile=True) >= retained_bytes("v", profile=True) + 256


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_dictionary_string_in_packed_filter_and_projection(tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "strings.parquet"
    data = pa.table({"id": [1, 2, 3, 4], "s": ["keep", "drop", None, "keep"]})
    pq.write_table(data, path, use_dictionary=["s"])
    encodings = pq.ParquetFile(path).metadata.row_group(0).column(1).encodings
    assert "RLE_DICTIONARY" in encodings
    with qe.Runtime() as rt, qe.Session(rt) as s:
        packed = qe.struct_(v=qe.col("s"))
        q = s.scan_parquet(path).filter(qe.col("s") == "keep")
        for filtered in (q, q.filter(packed.struct_field("v") == "keep")):
            result = filtered.select("id", packed.alias("p"))
            assert pa.table(result.collect()).to_pydict() == {
                "id": [1, 4], "p": [{"v": "keep"}, {"v": "keep"}]
            }


@pytest.mark.parametrize("typ", [pa.string(), pa.binary(), pa.large_string(), pa.large_binary()])
def test_empty_byte_array_with_nonzero_offset(typ):
    import struct

    width = "q" if typ in (pa.large_string(), pa.large_binary()) else "i"
    offsets = pa.py_buffer(struct.pack(f"=2{width}", 3, 6))
    values = pa.py_buffer(b"abcdef")
    array = pa.Array.from_buffers(typ, 1, [None, offsets, values])
    with qe.Runtime() as rt, qe.Session(rt) as s:
        for position in (0, 1):
            source = pa.record_batch({"x": array.slice(position, 0)})
            assert pa.table(s.from_arrow(source).collect()).equals(pa.Table.from_batches([source]))


@pytest.mark.parametrize("equal", [True, False])
@pytest.mark.parametrize("error_first", [True, False])
def test_null_outer_struct_masks_comparison_error(equal, error_first):
    with qe.Runtime() as rt, qe.Session(rt) as s:
        typ = pa.struct([("v", pa.int64())])
        bad = qe.struct_(v=qe.lit(1) % 0)
        a, b = (bad, qe.col("s")) if error_first else (qe.col("s"), bad)
        expr = a == b if equal else a != b
        for value in (None, {"v": 1}):
            q = s.from_arrow(pa.record_batch({"s": pa.array([value], typ)})).select(expr)
            if value is None:
                assert pa.table(q.collect())[0].to_pylist() == [None]
            else:
                with pytest.raises(ValueError, match="overflow|modulo"):
                    q.collect()


def test_grouped_count_distinct_inside_struct():
    table = pa.table({"k": [0, 1, 0, 0, 2], "v": ["aa", "bb", "aa", "cc", None]})
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        db.register("t", table)
        stats = qe.struct_(n=qe.col("v").count_distinct())
        q = s.from_arrow(table).group_by("k").agg(stats.alias("stats")).sort("k")
        expected = db.sql("select k, struct_pack(n := count(distinct v)) as stats "
                          "from t group by k order by k").fetchall()
        assert list(zip(*(c.to_pylist() for c in pa.table(q.collect()).columns), strict=True)) == expected


def test_stream_nested_batch_validation_scales_with_visible_rows():
    from time import perf_counter

    # Both sources emit the same rows. One has shared child buffers spanning 64 output slices.
    def record(n):
        strings = pa.repeat(pa.scalar("value"), n)
        lists = pa.ListArray.from_arrays(pa.array(range(n + 1), pa.int32()), strings)
        return pa.record_batch({"items": lists, "s": pa.StructArray.from_arrays([strings], names=["v"])})

    block = 32_768
    slices = 64
    small, large = record(block), record(block * slices)
    with qe.Runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        def read(batches):
            reader = pa.RecordBatchReader.from_batches(large.schema, batches)
            start = perf_counter()
            with s.from_arrow(reader).stream() as stream:
                counts = [batch.num_rows for batch in stream]
            elapsed = perf_counter() - start
            assert sum(counts) == block * slices and len(counts) >= slices
            return elapsed

        split_time = min(read([small] * slices) for _ in range(3))
        shared_time = min(read([large]) for _ in range(3))
        assert shared_time < split_time * 5, (shared_time, split_time)


@pytest.mark.parametrize("shape", ["struct", "list", "large_list", "fixed_list", "map"])
def test_group_spills_wide_nested_winners(tmp_path, shape):
    n = 200
    strings = [f"{i:04d}" + "x" * (64 * 1024 - 4) for i in range(n)]
    if shape == "struct":
        values = pa.StructArray.from_arrays([pa.array(strings)], names=["text"])
    elif shape == "list":
        values = pa.array([[text] for text in strings], pa.list_(pa.string()))
    elif shape == "map":
        values = pa.array([[("k", text)] for text in strings], pa.map_(pa.string(), pa.string()))
    elif shape == "fixed_list":
        # Arrow bits expand to scalar records and 64-bit offsets in a saved winner.
        offsets = pa.array(range(0, (n + 1) * 4096, 4096), pa.int32())
        values = pa.ListArray.from_arrays(offsets, pa.repeat(pa.scalar(True), n * 4096))
    else:
        typ = pa.large_list(pa.struct([("data", pa.binary()), ("count", pa.int8())]))
        values = pa.array([[{"data": text.encode(), "count": i % 100}]
                           for i, text in enumerate(strings)], typ)
    # A single imported batch must be split before its winners fill the arena.
    batch = pa.record_batch({"k": range(n), "v": values})
    with qe.Runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        plan = s.from_arrow(batch).group_by("k").agg(qe.col("v").any_value().alias("v"))
        with plan.stream(memory_limit="8 MiB") as stream:
            result = pa.table(stream).sort_by("k")
        with duckdb.connect(config={"threads": 1}) as db:
            db.register("t", batch)
            expected = db.sql("select k, any_value(v) as v from t group by k order by k").to_arrow_table()
            assert result.equals(expected.cast(batch.schema))
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


def test_group_spill_oversized_nested_winner_releases_budget(tmp_path):
    rows = [["x" * (64 * 1024)]] * 100 + [["x" * (9 * 1024**2)]]
    values = pa.array(rows, pa.list_(pa.string()))
    with qe.Runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.record_batch({"k": range(len(rows)), "v": values}))
        grouped = q.group_by("k").agg(qe.col("v").any_value().alias("v"))
        with pytest.raises(qe.ResourceLimitError):
            with grouped.stream(memory_limit="8 MiB") as stream:
                list(stream)
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


def test_group_spills_computed_nested_winners(tmp_path):
    text = "x" * (64 * 1024)
    with qe.Runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        data = s.from_arrow(pa.record_batch({"k": range(200)}))
        # The large field is a literal, so the input has no offsets buffer for it.
        value = qe.struct_(text=qe.lit(text), id=qe.col("k"))
        grouped = data.group_by("k").agg(value.any_value().alias("v"))
        with grouped.stream(memory_limit="8 MiB") as stream:
            out = pa.table(stream).sort_by("k")
        assert out["v"].combine_chunks().field("id").equals(pa.array(range(200)))
        assert out["v"].combine_chunks().field("text").equals(pa.repeat(pa.scalar(text), 200))
        assert rt.stats()["total_spilled_bytes"] > 0
        assert not list(tmp_path.iterdir())
