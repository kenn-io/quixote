"""Exercise 64-bit Arrow dates and offsets through the public query API."""
import mmap
import os
import struct
from collections import Counter
from datetime import date

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe


requires_parquet = pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
DAY = 86_400_000


def sample():
    return pa.table({
        "d": pa.array([0, -DAY, None, DAY, -DAY, DAY], pa.date64()),
        "s": pa.array(["unused", "é", "", None, "é", "a"], pa.large_string()),
        "b": pa.array([b"unused", b"\xff", None, b"", b"\xff", b"a"], pa.large_binary()),
    }).slice(1)


def test_interchange_and_dates():
    ms = [None, -1, -DAY, 0, 11016 * DAY + 123]
    with qe.Runtime() as rt, qe.Session(rt) as s:
        source = pa.record_batch({"d": pa.array([42, *ms], pa.date64()).slice(1)})
        q = s.from_arrow(source)
        out = pa.table(q.stream())[0].chunk(0)
        assert out.type == pa.date64()
        assert out.buffers()[1].address == source[0].buffers()[1].address
        assert out.cast(pa.int64()).to_pylist() == ms
        d = qe.col("d")
        cols = [d.year(), d.month(), d.day(), d.cast(qe.Type.date32),
                d.date_trunc("day").cast(qe.Type.int64),
                d.date_add_days(1).cast(qe.Type.int64), d.date_diff_days(d.date_trunc("year")),
                d.cast(qe.Type.timestamp("us")).cast(qe.Type.int64)]
        got = pa.table(q.select(*(v.alias(str(i)) for i, v in enumerate(cols))).collect())
        dates = [None, date(1969, 12, 31), date(1969, 12, 31), date(1970, 1, 1), date(2000, 2, 29)]
        assert got[3].to_pylist() == dates
        for i, component in enumerate(("year", "month", "day")):
            assert got[i].to_pylist() == [getattr(v, component) if v else None for v in dates]
        assert got[4].to_pylist() == [None, -DAY, -DAY, 0, 11016 * DAY]
        assert got[5].to_pylist() == [v + DAY if v is not None else None for v in ms]
        assert got[6].to_pylist() == [None, 364, 364, 0, 59]
        assert got[7].to_pylist() == [v * 1000 if v is not None else None for v in ms]
        for typ in (qe.Type.timestamp("us"), qe.Type.date32):
            extreme = s.from_arrow(pa.record_batch({"d": pa.array([2**63-1], pa.date64())}))
            with pytest.raises(ValueError, match="overflow"):
                extreme.select(d.cast(typ)).collect()


@pytest.mark.parametrize("empty", [True, False])
def test_large_offsets(empty):
    table = sample()
    if empty:
        table = table.slice(0, 0)
    with qe.Runtime() as rt, qe.Session(rt) as session:
        q = session.from_arrow(pa.record_batch([c.combine_chunks() for c in table.columns], schema=table.schema))
        assert pa.table(q.collect()).equals(table)
        assert [f.type.id for f in q.schema.fields] == [
            qe.TypeId.DATE64, qe.TypeId.LARGE_UTF8, qe.TypeId.LARGE_BINARY]
        text, blob = qe.col("s"), qe.col("b")
        exprs = [text.cast(qe.Type.utf8).cast(qe.Type.large_utf8()), blob.cast(qe.Type.binary()).cast(qe.Type.large_binary())]
        assert pa.table(q.select(exprs[0].alias("s"), exprs[1].alias("b")).collect()).equals(table.select(["s", "b"]))
        exprs = [text.upper(), text.trim().concat("!"), text.replace("a", "xy"), text.substr(1, 1),
                 text.split_part(",", 1), text.is_in(["é"]), text.length(), text.byte_length(), blob.byte_length()]
        result = pa.table(q.select(*(v.alias(str(i)) for i, v in enumerate(exprs))).collect())
        assert all(c.type == pa.large_string() for c in result.columns[:5])
        if not empty:
            assert result[1].to_pylist() == ["é!", "!", None, "é!", "a!"]
            assert result[2].to_pylist() == ["é", "", None, "é", "xy"]
            assert result[5].to_pylist() == [True, False, None, True, False]
            assert result[7].to_pylist() == [2, 0, None, 2, 1]
            assert result[8].to_pylist() == [1, None, 0, 1, 1]


@pytest.mark.parametrize("binary", [False, True], ids=["utf8", "binary"])
def test_offsets_above_int32(binary):
    end = 2**31 + 1
    dtype = pa.large_binary() if binary else pa.large_string()
    target = qe.Type.binary() if binary else qe.Type.utf8
    empty, ok, tail = (b"", b"ok", b"x") if binary else ("", "ok", "x")
    # The mapping reserves address space. Only the last byte has to be resident.
    memory = mmap.mmap(-1, end)
    memory[-1] = ord("x")

    def values(offsets):
        return pa.Array.from_buffers(dtype, len(offsets) - 1, [
            None, pa.py_buffer(struct.pack(f"={len(offsets)}q", *offsets)), pa.py_buffer(memory)])

    with qe.Runtime() as rt, qe.Session(rt) as session:
        array = values([0, end - 1, end])
        cast = qe.col("v").cast(target)
        try_cast = qe.col("v").try_cast(target)
        q = session.from_arrow(pa.record_batch({"v": array.slice(1)}))
        assert pa.table(q.select(cast).collect())[0].to_pylist() == [tail]
        assert pa.table(q.select(try_cast).collect())[0].to_pylist() == [tail]
        q = session.from_arrow(pa.record_batch({"v": array, "take": [False, True]}))
        with pytest.raises((ValueError, qe.ResourceLimitError), match="32-bit"):
            q.select(cast).collect()
        # try_cast nulls the oversized value while preserving its neighbor.
        assert pa.table(q.select(try_cast).collect())[0].to_pylist() == [None, tail]
        # Null markers and neighbors stay aligned when try_cast nulls a value in a sliced input.
        sliced = pa.Array.from_buffers(dtype, 6, [
            pa.py_buffer(bytes([0b011011])),
            pa.py_buffer(struct.pack("=7q", 0, 0, 0, 0, end - 1, end, end)),
            pa.py_buffer(memory),
        ]).slice(1)
        q_sliced = session.from_arrow(pa.record_batch({"v": sliced}))
        assert pa.table(q_sliced.select(try_cast).collect())[0].to_pylist() == [empty, None, None, tail, None]
        out = q.select(qe.if_else(qe.col("take"), cast, empty).alias("chosen"),
                       qe.coalesce(ok, cast).alias("fallback")).collect()
        assert pa.table(out).to_pydict() == {"chosen": [empty, tail], "fallback": [ok, ok]}
        # A scalar consumer must observe the selected lane's narrowing error
        # even though it never builds a narrow byte array.
        with pytest.raises((ValueError, qe.ResourceLimitError), match="overflow|32-bit"):
            q.select(qe.if_else(True, cast, ok).byte_length()).collect()

        # These two individually representable values overflow only when both
        # are selected for the same narrow output array.
        q = session.from_arrow(pa.record_batch({"v": values([0, 2**30, 2**31])}))
        assert pa.table(q.select(qe.if_else(False, cast, ok)).collect())[0].to_pylist() == [ok, ok]
        with pytest.raises(qe.ResourceLimitError, match="32-bit"):
            q.select(qe.if_else(True, cast, ok)).collect()
        # Cumulative narrow output overflow still raises under try_cast.
        with pytest.raises(qe.ResourceLimitError, match="32-bit"):
            q.select(try_cast).collect()


def test_relations():
    table = sample()
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        db.register("tbl", table)
        q = s.from_arrow(table.to_batches()[0])
        def compare(plan, sql):
            got = pa.table(plan.collect())
            assert Counter(zip(*(c.to_pylist() for c in got.columns), strict=True)) == Counter(db.sql(sql).fetchall())
        for key in table.column_names:
            col = qe.col(key)
            compare(q.sort(key).limit(2, offset=1).select(key), f"select {key} from tbl order by 1 limit 2 offset 1")
            compare(q.group_by(key).agg(col.min().alias("lo"), col.max().alias("hi"), col.count_distinct().alias("n")),
                    f"select {key}, min({key}), max({key}), count(distinct {key}) from tbl group by 1")
            compare(q.window(col.lag().alias("prev"), order_by=key).select(key, "prev"),
                    f"select {key}, lag({key}) over (order by {key}) from tbl")
            rhs = s.from_arrow(table.select([key]).slice(0, 1).to_batches()[0])
            for how in ("inner", "left", "right", "full", "semi", "anti"):
                cols = "tbl.*" if how in ("semi", "anti") else f"tbl.*, rhs.{key}"
                compare(q.join(rhs, on=key, how=how),
                        f"select {cols} from tbl {how} join (select {key} from tbl limit 1) rhs using ({key})")
        for all_rows in (False, True):
            for method, op in ((q.except_, "except"), (q.intersect, "intersect")):
                compare(method(q, all=all_rows), f"select * from tbl {op} {'all' if all_rows else ''} select * from tbl")


@pytest.mark.parametrize("encoding", ["PLAIN", "dictionary", "DELTA_BYTE_ARRAY", "DELTA_LENGTH_BYTE_ARRAY"])
@requires_parquet
def test_parquet(tmp_path, encoding):
    table = sample()
    path, out = tmp_path / "py.parquet", tmp_path / "qe.parquet"
    pq.write_table(table, path, use_dictionary=encoding == "dictionary", write_page_index=True,
                   column_encoding=None if encoding == "dictionary" else {
                       "d": "DELTA_BINARY_PACKED", "s": encoding, "b": encoding})
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        expected = pq.read_table(path)
        assert pa.table(s.scan_parquet(path).collect()).equals(expected)
        s.from_arrow(table).sink_parquet(out, page_rows=1, row_group_rows=2)
        assert pq.read_table(out).equals(expected)
        assert db.read_parquet(str(out)).fetchall() == db.from_arrow(table).fetchall()
        assert pa.table(s.scan_parquet(out).collect()).equals(expected)
        duck = tmp_path / "duck.parquet"
        db.from_arrow(table).write_parquet(str(duck))
        assert pa.table(s.scan_parquet(duck).collect()).equals(pq.read_table(duck))


@pytest.mark.parametrize("ms, message", [(-1, "midnight"), ((2**31) * DAY, "overflow")])
@requires_parquet
def test_parquet_date_rejects_loss(tmp_path, ms, message):
    path = tmp_path / "dates.parquet"
    path.write_bytes(b"original")
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.record_batch({"d": pa.array([0, ms], pa.date64())}))
        with pytest.raises(ValueError, match=message):
            q.sink_parquet(path, overwrite=True)
    assert path.read_bytes() == b"original"
    assert list(tmp_path.iterdir()) == [path]


def test_large_string_predicates_and_conditionals():
    batch = sample().to_batches()[0]
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(batch)
        d, text, blob = qe.col("d"), qe.col("s"), qe.col("b")
        exprs = [text.starts_with("é"), text.ends_with("é"), text.contains("é"), text.like("%é"),
                 text == "é", text >= "é", text <= "a", text != "", text < "é", text > "a",
                 qe.if_else(text.is_null(), "missing", text.lower()), qe.coalesce(blob, b"default"),
                 qe.null_if(blob, b""), d.is_in([date(1969, 12, 31)]), d.is_not_null()]
        out = pa.table(q.select(*(v.alias(str(i)) for i, v in enumerate(exprs))).collect())
        for i in (0, 1, 2, 3, 4, 5, 9):
            assert out[i].to_pylist() == [True, False, None, True, False]
        assert out[6].to_pylist() == [False, True, None, False, True]
        assert out[7].to_pylist() == [True, False, None, True, True]
        assert out[8].to_pylist() == [False, True, None, False, True]
        assert out[10].type == pa.large_string()
        assert out[10].to_pylist() == ["é", "", "missing", "é", "a"]
        assert out[11].type == out[12].type == pa.large_binary()
        assert out[11].to_pylist() == [b"\xff", b"default", b"", b"\xff", b"a"]
        assert out[12].to_pylist() == [b"\xff", None, None, b"\xff", b"a"]
        assert out[13].to_pylist() == [True, None, False, True, False]
        assert out[14].to_pylist() == [True, False, True, True, True]


def test_external_sort_and_cancel(tmp_path):
    n = 100_000
    table = pa.table({
        "d": pa.array([(i % 37 - 18) * DAY for i in range(n)], pa.date64()),
        "s": pa.array([str(i % 31) for i in range(n)], pa.large_string()),
        "b": pa.array([i.to_bytes(4, "big") for i in range(n)], pa.large_binary()),
    })
    with qe.Runtime(cpu_threads=2, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        for cancel in (False, True):
            query = s.from_arrow(table).sort("d", "s", "b")
            with query.stream(memory_limit="3 MiB", profile=True) as stream:
                if cancel:
                    assert next(stream).num_rows > 0
                    assert rt.stats()["spilled_bytes"] > 0
                    s.cancel()
                else:
                    assert pa.table(stream).equals(table.sort_by([(n, "ascending") for n in table.column_names]))
            stats = rt.stats()
            assert stats["total_spilled_bytes"] > 0
            assert stats["spilled_bytes"] == stats["active_reserved_bytes"] == stats["working_live_bytes"] == 0
            assert stats["peak_working_bytes"] <= 3 * 1024**2
            assert not list(tmp_path.iterdir())


@requires_parquet
def test_date_dictionary_across_pages(tmp_path):
    # The first page establishes a dictionary. Later pages reuse its IDs in a different order.
    days = [-3, 5, 18, -1] * 256 + [18, 5, -1, -3] * 256
    t = pa.table({"d": pa.array([d * DAY for d in days], pa.date64())})
    file = tmp_path / "dict.parquet"
    with qe.Runtime() as rt, qe.Session(rt) as s:
        s.from_arrow(t).sink_parquet(file, compression="uncompressed", page_rows=1024, row_group_rows=2048)
        assert "RLE_DICTIONARY" in pq.read_metadata(file).row_group(0).column(0).encodings
        assert pq.read_table(file)[0].cast(pa.int32()).to_pylist() == days
        assert pa.table(s.scan_parquet(file).collect())[0].cast(pa.int32()).to_pylist() == days


def test_composite_keys_and_window():
    table = sample().append_column("id", pa.array(range(5)))
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        db.register("t", table)
        q = s.from_arrow(table.to_batches()[0])
        c = qe.col
        right = q.select(c("d").alias("dr"), c("s").alias("sr"), c("b").alias("br"), c("id").alias("rid"))
        for kind in ("inner", "left", "right", "full", "semi", "anti"):
            query = q.join(right, left_on=["d", "s"], right_on=["dr", "sr"], how=kind,
                           filter=c("b") == c("br"))
            select = "t.id" if kind in ("semi", "anti") else "t.id, r.id"
            cols = ["id"] if kind in ("semi", "anti") else ["id", "rid"]
            rows = pa.table(query.select(*cols).collect())
            expected = db.sql(f"select {select} from t {kind} join t r on t.d=r.d and t.s=r.s and t.b=r.b")
            assert Counter(zip(*(x.to_pylist() for x in rows.columns), strict=True)) == Counter(expected.fetchall())
        cross = q.join(right, how="cross").select("id", "rid").sort("id", "rid")
        assert pa.table(cross.collect()).num_rows == 25
        distinct = q.select("d", "s", "b").distinct()
        assert pa.table(distinct.collect()).num_rows == 4
        assert pa.table(q.union_all(q).collect()).equals(pa.concat_tables([table, table]))
        values = [qe.row_number(), qe.rank(), qe.dense_rank(), c("b").lag(), c("b").lead(),
                  c("s").min(), c("s").max(), c("d").count()]
        names = [f"w{i}" for i in range(len(values))]
        w = q.window(*(v.alias(name) for v, name in zip(values, names, strict=True)),
                     partition_by="d", order_by="id").sort("id").select(*names)
        got = pa.table(w.collect())
        expected = db.sql("""select row_number() over w, rank() over w, dense_rank() over w, lag(b) over w,
            lead(b) over w, min(s) over w, max(s) over w, count(d) over w from t
            window w as (partition by d order by id) order by id""")
        assert list(zip(*(x.to_pylist() for x in got.columns), strict=True)) == expected.fetchall()


@requires_parquet
def test_parquet_bounds_and_offset_metadata(tmp_path):
    values = [f"{i:05d}" for i in range(4096)]
    t = pa.table({"d": pa.array([i * DAY for i in range(4096)], pa.date64()),
                  "s": pa.array(values, pa.large_string()),
                  "b": pa.array([x.encode() for x in values], pa.large_binary())})
    path = tmp_path / "indexed.parquet"
    with qe.Runtime() as rt, qe.Session(rt) as s:
        s.from_arrow(t).sink_parquet(path, compression="uncompressed", row_group_rows=1024, page_rows=128)
        meta = pq.read_metadata(path)
        for i in range(3):
            c = meta.row_group(0).column(i)
            assert c.has_column_index and c.has_offset_index and c.statistics.has_min_max
        for key, sought in [("d", date(1970, 1, 2)), ("s", values[1]), ("b", values[1].encode())]:
            result = s.scan_parquet(path).filter(qe.col(key) == sought).collect(profile=True)
            assert pa.table(result)["s"].to_pylist() == [values[1]]
            assert sum(op["row_groups_pruned"] for op in result.profile.operators) == 3
            assert sum(op["pages_pruned"] for op in result.profile.operators) > 0
        pq.write_table(t, path, store_schema=False)
        assert pa.table(s.scan_parquet(path).collect()).schema.types == [pa.date32(), pa.string(), pa.binary()]


def test_date_cast_units_and_chunked_buffers():
    batch = pa.record_batch({"d": pa.array([-1, 0, None], pa.date32()),
                             "t": pa.array([-1001, -1, None], pa.timestamp("us")),
                             "s": pa.array(["a", "", None], pa.large_string())})
    chunks = pa.Table.from_batches([batch, batch.slice(1), batch.slice(0, 0)])
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(chunks)
        ds, ts = (qe.col(k).cast(qe.Type.date64()).cast(qe.Type.int64) for k in ("d", "t"))
        got = pa.table(q.select(ds.alias("d"), ts.alias("t"), "s").stream())
        assert got["d"].to_pylist() == [-DAY, 0, None, 0, None]
        assert got["t"].to_pylist() == [-2, -1, None, -1, None]
        assert got["s"].equals(chunks["s"])


@pytest.mark.parametrize("direction", ["lag", "lead"])
@pytest.mark.parametrize(("dtype", "values", "default"), [
    (pa.large_string(), ["é", None, "x"], "missing"),
    (pa.large_binary(), [b"\xff", None, b"x"], b"\x00missing"),
    (pa.date64(), [-1, None, DAY + 123], date(1969, 12, 31)),
])
def test_navigation_literal_default(direction, dtype, values, default):
    t = pa.record_batch({"k": [0, 1, 2], "v": pa.array(values, dtype)})
    with qe.Runtime() as rt, qe.Session(rt) as s:
        expr = getattr(qe.col("v"), direction)(default=default)
        result = s.from_arrow(t).window(expr.alias("nav"), order_by="k").sort("k").select("nav")
        out = pa.table(result.collect())[0]
        assert out.type == dtype
        if dtype == pa.date64():
            out, default = out.cast(pa.int64()), -DAY
        expected = [default, *values[:-1]] if direction == "lag" else [*values[1:], default]
        assert out.to_pylist() == expected


@requires_parquet
def test_dictionary_large_values_in_arrow_schema(tmp_path):
    path = tmp_path / "dictionary.parquet"
    indexes = pa.array([1, None, 0, 1], pa.int16())
    columns = {name: pa.DictionaryArray.from_arrays(indexes, pa.array(values, dtype))
               for name, values, dtype in [("s", ["a", "é"], pa.large_string()),
                                           ("b", [b"", b"\xff"], pa.large_binary())]}
    pq.write_table(pa.table(columns), path, use_dictionary=True)
    metadata = pq.read_metadata(path)
    assert b"ARROW:schema" in metadata.metadata
    assert all("RLE_DICTIONARY" in metadata.row_group(0).column(i).encodings for i in range(2))
    with qe.Runtime() as rt, qe.Session(rt) as s:
        got = pa.table(s.scan_parquet(path).collect())
        assert got.equals(pa.table({name: col.dictionary_decode() for name, col in columns.items()}))
