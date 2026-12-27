"""Nested columns in files that PyArrow and DuckDB write or read, and what the footers of our own say about them. How such files are
read, for all types and pages, is in tests/native/parquet_levels_test.cc."""
from decimal import Decimal
import os
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

pytestmark = pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")


def nested_table():
    pairs = pa.map_(pa.string(), pa.list_(pa.int64()))
    item = pa.struct([pa.field("s", pa.large_string(), False), ("d", pa.decimal128(25, 2))])
    struct = pa.struct([("inner", pa.struct([("x", pa.int64())])), ("ls", pa.list_(pa.list_(pa.int64()))),
                        ("m", pa.map_(pa.string(), pa.decimal128(8, 2)))])
    n = 35
    return pa.table({"id": range(n), "a": pa.array(([None, {}, {"inner": {}, "ls": []},
        {"inner": {"x": 2}, "ls": [None, [], [None], [1, None, 2]], "m": [("a", Decimal("0.15"))]},
        {"ls": [[], [2]], "m": []}] * 7), struct),
        "b": pa.array([[], None, [None], [{"s": "é", "d": Decimal("9.01")}, None], [{"s": "a"}]] * 7,
                      pa.large_list(item)),
        "m": pa.array([[], None, [("a", [])], [("x", None)], [("a", [1, None]), ("c", [4])]] * 7, pairs)})


def test_pyarrow_nested_pages(tmp_path):
    data = nested_table()
    path = tmp_path / "arrow.parquet"
    pq.write_table(data, path, row_group_size=11, max_rows_per_page=3)
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.scan_parquet(path)
        got = pa.table(q.collect())
        assert got.equals(data) and got.schema.types == data.schema.types
        q = s.scan_parquet([path, path]).filter(qe.col("id") >= 30).select("b", "m").limit(7)
        expected = pa.concat_tables([data.slice(30), data.slice(30)]).select(["b", "m"]).slice(0, 7)
        assert pa.table(q.collect()).equals(expected)
        q = s.scan_parquet(path).filter(qe.col("m").map_keys().list_contains("c")).select(
            qe.col("a").struct_field("ls").list_length().alias("n"))
        assert pa.table(q.collect())["n"].to_pylist() == [2] * 7


def test_a_null_struct_has_no_null_in_a_required_field(tmp_path):
    inner = pa.struct([pa.field("x", pa.int8(), nullable=False), ("y", pa.int8())])
    kind = pa.struct([pa.field("a", pa.int32(), nullable=False), pa.field("s", inner, nullable=False),
                      pa.field("l", pa.list_(pa.field("item", pa.int32(), nullable=False)), nullable=False)])
    values = [{"a": 1, "s": {"x": 1, "y": None}, "l": [1, 2]}, None, {"a": 2, "s": {"x": 2, "y": 3}, "l": []}]
    data = pa.table({"v": pa.array(values, kind)})
    path, again = tmp_path / "required.parquet", tmp_path / "again.parquet"
    pq.write_table(data, path)
    with qe.Runtime() as rt, qe.Session(rt) as s:
        got = pa.table(s.scan_parquet(path).collect())
    assert got["v"].type == kind and got["v"].to_pylist() == values
    # PyArrow writes a null in such a field for an error, even below a NULL struct.
    pq.write_table(got, again)
    assert pq.read_table(again).equals(data)


def test_quixote_nested_sink(tmp_path):
    data = nested_table().slice(2, 31)
    path = tmp_path / "query.parquet"
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        s.from_arrow(data).sink_parquet(path, row_group_rows=7, page_rows=2)
        got = pq.read_table(path)
        assert got.equals(data) and got.schema.types == data.schema.types
        db.register("source_rows", data)
        assert db.sql("select * from read_parquet(?)", params=[str(path)]).fetchall() == db.sql("from source_rows").fetchall()
        duck = tmp_path / "duck.parquet"
        db.sql("copy source_rows to ? (format parquet)", params=[str(duck)])
        assert pa.table(s.scan_parquet(duck).collect()).equals(pq.read_table(duck))


def test_every_type_in_a_list_of_structs(tmp_path):
    values = [
        (pa.bool_(), True), (pa.int8(), -100), (pa.uint8(), 255), (pa.int16(), -300),
        (pa.uint16(), 65535), (pa.int32(), -70000), (pa.uint32(), 2**32-1),
        (pa.int64(), -2**50), (pa.uint64(), 2**64-1), (pa.float32(), -1.25), (pa.float64(), 0.75),
        (pa.string(), "é"), (pa.large_string(), "wide"), (pa.binary(), b"\x00"), (pa.large_binary(), b"\xff"),
        (pa.decimal128(9, 2), Decimal("-123.45")), (pa.decimal128(18, 2), Decimal("12345678910.05")),
        (pa.decimal128(38, 2), Decimal("-1234567890123456789.25")),
        (pa.date32(), 1234), (pa.date64(), 86400000), (pa.timestamp("us"), 123456789),
        (pa.timestamp("us", tz="UTC"), 123456789),
    ]
    columns = {}
    for i, (typ, value) in enumerate(values):
        nested = pa.list_(pa.struct([pa.field("required", typ, nullable=False), ("optional", typ)]))
        columns[f"c{i}"] = pa.array([None, [], [None], [{"required": value, "optional": None}, {"required": value, "optional": value}]], nested)
    data = pa.table(columns)
    ours, arrow, duck = (tmp_path / f"{name}.parquet" for name in ("ours", "arrow", "duck"))
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        s.from_arrow(data).sink_parquet(ours, page_rows=1, row_group_rows=2)
        assert pq.read_table(ours).to_pylist() == data.to_pylist()
        db.register("src", data)
        assert db.sql("select * from read_parquet(?)", params=[str(ours)]).fetchall() == db.sql("from src").fetchall()
        pq.write_table(data, arrow, row_group_size=2)
        db.sql("copy src to ? (format parquet)", params=[str(duck)])
        for source in (ours, arrow, duck):
            got = pa.table(s.scan_parquet(source).collect())
            assert got.to_pylist() == data.to_pylist()
            assert got.schema.types == pq.read_schema(source).types


def test_sorted_map_metadata_and_budget(tmp_path):
    data = pa.table({"s": pa.array([{"lookup": [("x", "y"*4096)]}] * 2048,
        pa.struct([("lookup", pa.map_(pa.string(), pa.large_string(), keys_sorted=True))]))})
    path = tmp_path / "sorted.parquet"
    with qe.Runtime() as rt, qe.Session(rt) as s:
        s.from_arrow(data).sink_parquet(path)
        q = s.scan_parquet(path)
        assert q.schema.fields[0].type.fields[0].type.keys_sorted
        with pytest.raises(qe.ResourceLimitError):
            q.collect(memory_limit="1 MiB")
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0
        assert pa.table(q.collect()).equals(data)


def test_nested_sink_cancel_keeps_destination(tmp_path):
    data = nested_table().to_batches()[0]
    path = tmp_path / "saved.parquet"
    pq.write_table(pa.table({"old": [42]}), path)
    original = path.read_bytes()
    with qe.Runtime() as rt, qe.Session(rt) as session:
        def batches():
            yield data
            session.cancel()
            yield data

        stream = pa.RecordBatchReader.from_batches(data.schema, batches())
        with pytest.raises(qe.CancelledError):
            session.from_arrow(stream).sink_parquet(path, overwrite=True, page_rows=1, row_group_rows=2)
    assert path.read_bytes() == original
    assert list(tmp_path.iterdir()) == [path]


def test_large_zstd_nested_sibling_pages(tmp_path):
    path = tmp_path / "compressed.parquet"
    rows = 16000
    x = pa.array([[f"a-{i:08d}" * 7] for i in range(rows)])
    y = pa.array([{"s": f"b-{rows-i:08d}" * 7} for i in range(rows)])
    data = pa.table({"x": x, "y": y})
    pq.write_table(data, path, compression="zstd", use_dictionary=False, row_group_size=rows,
                   data_page_size=4 << 20, max_rows_per_page=rows)
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        assert pa.table(session.scan_parquet(path).collect()).equals(data)


def test_nested_physical_paths_and_arrow_child_names(tmp_path):
    path = tmp_path / "paths.parquet"
    data = pa.table({
        "a": pa.array([[1]], pa.list_(pa.field("number", pa.int64(), False))),
        "m": pa.array([[("a", 1)]], pa.map_(pa.field("tag", pa.string(), False), pa.field("rank", pa.int64()))),
    })
    with qe.Runtime() as rt, qe.Session(rt) as session:
        session.from_arrow(data).sink_parquet(path)
        schema = pq.ParquetFile(path).schema
        assert [schema.column(i).path for i in range(len(schema))] == [
            "a.list.element", "m.key_value.key", "m.key_value.value"]
        scan = session.scan_parquet(path)
        assert pa.table(scan.collect()).to_pylist() == data.to_pylist()
        a, m = scan.schema.fields
        assert a.type.value_field.name == "number"
        assert m.type.key_field.name == "tag"
        assert m.type.item_field.name == "rank"


def test_nested_float_chunk_statistics(tmp_path):
    nan = float("nan")
    values = [
        [nan, 4.5], None, [0.0, nan, None], [nan],
        [nan, -7.5], [], [-0.0], [nan, nan],
        [nan], [None], [nan], [],
        [0.0], [-0.0], [], None,
    ]
    rows = [[[("x", row)]] if row else row for row in values]
    # The NaN in row 3 sits behind a null struct.
    mask = pa.array([i == 3 for i in range(len(rows))])
    records = {str(typ): pa.StructArray.from_arrays([pa.array(rows, pa.large_list(pa.map_(pa.string(), pa.list_(typ))))], names=["series"], mask=mask)
               for typ in (pa.float32(), pa.float64())}
    path = tmp_path / "float-stats.parquet"
    with qe.Runtime() as rt, qe.Session(rt) as session:
        session.from_arrow(pa.table(records)).sink_parquet(path, row_group_rows=4, page_rows=1)

    with duckdb.connect(config={"threads": 1}) as db:
        counts = db.execute("""
            SELECT stats_nan_count FROM parquet_metadata(?)
            WHERE type IN ('FLOAT', 'DOUBLE') ORDER BY row_group_id, column_id
        """, [str(path)]).fetchall()
    assert counts == [(2,), (2,), (3,), (3,), (2,), (2,), (0,), (0,)]

    metadata = pq.ParquetFile(path).metadata
    expected_bounds = [(-0.0, 4.5), (-7.5, 0.0), None, (-0.0, 0.0)]
    assert metadata.num_row_groups == len(expected_bounds)
    for i, expected in enumerate(expected_bounds):
        for column in (1, 3):
            stats = metadata.row_group(i).column(column).statistics
            assert stats.has_min_max == (expected is not None)
            if expected is not None:
                # hex() distinguishes the sign of zero at either end of a bound.
                assert (stats.min.hex(), stats.max.hex()) == (expected[0].hex(), expected[1].hex())


def test_a_decimal_beyond_its_precision(tmp_path):
    """It is an error, unless a null or a null struct hides it."""
    path = tmp_path / "amounts.parquet"
    with qe.Runtime() as rt, qe.Session(rt) as session:
        for precision, coefficient in ((9, 1 << 32), (9, 1 << 96), (18, -(1 << 64)), (19, 1 << 96), (38, -(10**38)), (38, 10**38)):
            data = b"".join(x.to_bytes(16, "little", signed=True) for x in (coefficient, coefficient, -123, 456))
            amounts = pa.Array.from_buffers(pa.decimal128(precision, 2), 4, [pa.py_buffer(b"\x0d"), pa.py_buffer(data)])
            lists = pa.ListArray.from_arrays(range(5), amounts)
            records = pa.StructArray.from_arrays([lists], names=["amounts"], mask=pa.array([True, False, False, False]))
            session.from_arrow(pa.table({"s": records})).sink_parquet(path, page_rows=1, row_group_rows=2, overwrite=True)
            assert pq.read_table(path)["s"].to_pylist() == [
                None, {"amounts": [None]}, {"amounts": [Decimal("-1.23")]}, {"amounts": [Decimal("4.56")]},
            ]
            original = path.read_bytes()
            for shown in (lists, amounts):
                with pytest.raises(ValueError, match="Parquet decimal value exceeds its precision"):
                    session.from_arrow(pa.table({"amounts": shown})).sink_parquet(path, overwrite=True)
                assert path.read_bytes() == original


def test_nested_leaf_statistics_match_flat_pages(tmp_path):
    # Both files have the same leaf events per page. The repeated file groups
    # each pair of events into a list, so its top-level row count is half as large.
    cases = [
        (pa.bool_(), False, True),
        *[(typ, -42, 71) for typ in (pa.int8(), pa.int16(), pa.int32(), pa.int64())],
        *[(typ, 42, 2**typ.bit_width - 1) for typ in (pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64())],
        (pa.float32(), -1.25, 4.5), (pa.float64(), -2.5, 9.25),
        (pa.string(), "", "é"), (pa.large_string(), "a", "z"), (pa.binary(), b"", b"\xff"),
        (pa.large_binary(), b"A", b"Z"), (pa.binary(), b"a", b"z" * 257),
        (pa.date32(), -42, 100), (pa.date64(), -86400000, 172800000),
        (pa.timestamp("us"), -2345, 3456),
        *[(pa.decimal128(p, 2), Decimal("-12.34"), Decimal("56.78")) for p in (9, 18, 38)],
    ]
    arrays = [pa.array([hi, lo, None, None, lo, hi], typ) for typ, lo, hi in cases]
    names = [f"f{i}" for i in range(len(cases))]
    flat = pa.record_batch(arrays, names=names)
    pairs = pa.ListArray.from_arrays([0, 2, 4, 6], pa.StructArray.from_arrays(arrays, names=names))
    nested = pa.record_batch({"pairs": pairs})
    a, b = tmp_path / "flat.parquet", tmp_path / "pairs.parquet"
    with qe.Runtime() as rt, qe.Session(rt) as session:
        session.from_arrow(flat).sink_parquet(a, row_group_rows=4, page_rows=2)
        session.from_arrow(nested).sink_parquet(b, row_group_rows=2, page_rows=1)

    left, right = pq.read_metadata(a), pq.read_metadata(b)
    assert left.num_row_groups == right.num_row_groups == 2
    for i in range(2):
        for j in range(len(names)):
            f, n = left.row_group(i).column(j), right.row_group(i).column(j)
            assert f.has_column_index == n.has_column_index, cases[j]
            assert f.has_offset_index and n.has_offset_index
            assert f.statistics == n.statistics, cases[j]
    with duckdb.connect(config={"threads": 1}) as db:
        def bounds(path):
            return db.execute("""
                SELECT row_group_id, column_id, page_id, null_page, null_count,
                       min_value, max_value, boundary_order
                FROM parquet_page_index(?) ORDER BY row_group_id, column_id, page_id
            """, [str(path)]).fetchall()

        assert bounds(a) == bounds(b)
