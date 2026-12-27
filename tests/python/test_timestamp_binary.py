"""Microsecond timestamps and opaque bytes across Arrow, query operators and Parquet."""
import itertools
import os
from collections import Counter
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe


def data(tz=None):
    return pa.table({"t": pa.array([None, -1, 0, -1, 2**34], pa.timestamp("us", tz)),
                     "b": [b"", b"a\x00\xff", None, b"\x80", b"\x80"]})


@pytest.mark.parametrize("tz", [None, "UTC"])
def test_query(tz):
    table = data(tz)
    before = datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=UTC if tz else None)
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1, "TimeZone": "UTC"}) as db:
        q = s.from_arrow(table.to_batches()[0])
        t, b = qe.col("t"), qe.col("b")
        assert pa.table(q.collect()).equals(table)
        assert q.schema.fields[0].type == qe.Type.timestamp("us", tz=tz)
        assert q.schema.fields[1].type == qe.Type.binary()
        assert pa.table(s.from_arrow(table).stream()).equals(table)
        raw = q.select(t.cast(qe.Type.int64).alias("micros"))
        assert pa.table(raw.collect())[0].to_pylist() == [None, -1, 0, -1, 2**34]
        scalar = q.filter(t.is_in([before])).select(
            t.year().alias("y"), t.month().alias("m"), t.day().alias("d"),
            b.byte_length().alias("n"), b.is_in([b"a\x00\xff"]).alias("i"),
            qe.if_else(b < b"\x80", b, b"\x00").alias("v"))
        assert pa.table(scalar.collect()).to_pydict() == {
            "y": [1969]*2, "m": [12]*2, "d": [31]*2, "n": [3, 1],
            "i": [True, False], "v": [b"a\x00\xff", b"\x00"]}
        for key, value in [("t", "b"), ("b", "t")]:
            v = qe.col(value)
            groups = q.group_by(key).agg(v.min().alias("lo"), v.max().alias("hi"), v.count().alias("n")).sort(key)
            sql = f"select {key}, min({value}) lo, max({value}) hi, count({value}) n from tbl group by 1 order by 1"
            db.register("tbl", table)
            assert pa.table(groups.collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist()
            win = q.window(v.lag().alias("prev"), v.lead().alias("nxt"), v.min().alias("lo"),
                           v.max().alias("hi"), v.count().alias("n"), partition_by=key, order_by=value)
            sql = f"""select *, lag({value}) over w prev, lead({value}) over w nxt, min({value}) over w lo,
                max({value}) over w hi, count({value}) over w n from tbl
                window w as (partition by {key} order by {value}) order by {key}, {value}"""
            assert pa.table(win.sort(key, value).collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist()
            for how in ["inner", "left", "right", "full", "semi", "anti"]:
                rhs = table.select([key]).slice(1, 2)
                db.register("rhs", rhs)
                joined = q.join(s.from_arrow(rhs), on=key, how=how)
                actual = pa.table(joined.collect())
                columns = "tbl.*" if how in ("semi", "anti") else f"tbl.*, rhs.{key} as {key}_right"
                expected = db.sql(f"select {columns} from tbl {how} join rhs on tbl.{key} = rhs.{key}")
                assert Counter(zip(*(c.to_pylist() for c in actual.columns), strict=True)) == Counter(expected.fetchall())
            for descending, first in [(True, True), (True, False), (False, True), (False, False)]:
                ordered = q.sort(key, descending=descending, nulls_first=first).select(key)
                direction = "desc" if descending else "asc"
                nulls = "first" if first else "last"
                expected = db.sql(f"select {key} from tbl order by {key} {direction} nulls {nulls}")
                assert pa.table(ordered.collect())[0].to_pylist() == expected.to_arrow_table()[0].to_pylist()


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_parquet(tmp_path):
    """From files of PyArrow with each encoding of the bytes into files that PyArrow and DuckDB read, with bounds."""
    encodings = ["PLAIN", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"]
    table = data().append_column("utc", data("UTC")["t"])
    for name in encodings:
        table = table.append_column(name, table["b"])
    path, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1, "TimeZone": "UTC"}) as db:
        for version, codec in itertools.product(["1.0", "2.0"], ["uncompressed", "snappy", "gzip", "lz4", "zstd"]):
            pq.write_table(table, path, data_page_version=version, row_group_size=2, use_dictionary=["b"], column_encoding={e: e for e in encodings},
                           compression="none" if codec == "uncompressed" else codec)
            q = s.scan_parquet(path)
            assert pa.table(q.collect()).equals(table)
            q.sink_parquet(out, compression=codec, row_group_rows=3, page_rows=1, overwrite=True)
            assert pa.table(s.scan_parquet(out).collect()).equals(table)
            assert pq.read_table(out).equals(table)
            assert db.read_parquet(str(out)).to_arrow_table().to_pylist() == table.to_pylist()
            metadata = pq.read_metadata(out)
            for group, rows in enumerate([table.slice(0, 3), table.slice(3)]):
                for i, name in enumerate(table.column_names):
                    values = [v for v in rows[name].to_pylist() if v is not None]
                    stats = metadata.row_group(group).column(i).statistics
                    assert (stats.null_count, stats.min, stats.max) == (rows.num_rows - len(values), min(values), max(values))


def test_type_errors():
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(data())
        for expr in [qe.col("b") == "", qe.col("t") == datetime.now(UTC),
                     qe.col("b").is_in([""]), qe.col("t").is_in([0]), qe.col("b").upper()]:
            with pytest.raises((TypeError, ValueError)):
                q.select(expr).collect()
        for target in [qe.col("t") == qe.col("b"), qe.if_else(True, qe.col("b"), "")]:
            with pytest.raises(TypeError):
                q.select(target)
        for unit in ["m", "", "minutes"]:
            with pytest.raises(ValueError):
                qe.Type.timestamp(unit)
        with pytest.raises((TypeError, ValueError)):
            qe.lit(datetime(2020, 1, 1, tzinfo=ZoneInfo("Europe/Paris")))


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_required_fields_and_budget(tmp_path):
    schema = pa.schema([pa.field("t", pa.timestamp("us", tz="UTC"), nullable=False),
                        pa.field("b", pa.binary(), nullable=False)])
    table = pa.Table.from_arrays([pa.array([-1, 0]), pa.array([b"\xff" * 262144, b""])], schema=schema)
    path = tmp_path / "required.parquet"
    pq.write_table(table, path, compression="none", use_dictionary=False)
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        scan = s.scan_parquet(path)
        with pytest.raises(qe.ResourceLimitError):
            scan.collect(memory_limit="64 KiB")
        assert pa.table(scan.collect()).equals(table)
        dest = tmp_path / "written.parquet"
        scan.sink_parquet(dest)
        assert pq.read_table(dest).equals(table)
        assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("typ,values,bound", [
    (pa.binary(), [b"", b"\x00", b"\x80", b"\xff"], b"\x80"),
    (pa.timestamp("us", "UTC"), [-2, -1, 0, 1], datetime(1970, 1, 1, tzinfo=UTC)),
])
def test_written_bounds_skip_damaged_pages(tmp_path, typ, values, bound):
    path = tmp_path / "bounds.parquet"
    batch = pa.record_batch({"k": pa.array([*values, None, None], typ)})
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        s.from_arrow(batch).sink_parquet(path, row_group_rows=2, page_rows=2)
        metadata = pq.read_metadata(path)
        with path.open("r+b") as f:
            for index in [0, 2]:
                f.seek(metadata.row_group(index).column(0).data_page_offset)
                f.write(b"\xff" * 8)
        scan = s.scan_parquet(path)
        selected = scan.filter(qe.col("k") >= bound)
        assert pa.table(selected.collect())[0].to_pylist() == batch[0].slice(2, 2).to_pylist()
        with pytest.raises(ValueError):
            scan.collect()


@pytest.mark.parametrize("dtype", [pa.date32(), pa.timestamp("us"), pa.timestamp("us", "UTC")])
def test_calendar_truncation_and_extraction(dtype):
    is_date = pa.types.is_date32(dtype)
    units = ["year", "quarter", "month", "week", "day"] if is_date else ["year", "quarter", "month", "week", "day", "hour", "minute", "second"]
    # Includes 1900 (not a leap year), the final microsecond of 1969 and leap day 2000.
    days = [-25508, -1, 0, 11016, None]
    values = days if is_date else [None if d is None else (d + 1) * 86400000000 - 1 for d in days]
    batch = pa.record_batch({"t": pa.array(values, dtype)})
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"TimeZone": "UTC"}) as db:
        q = s.from_arrow(batch)
        t = qe.col("t")
        db.register("dates", batch)
        for unit in units:
            result = pa.table(q.select(getattr(t, unit)().alias("part"), t.date_trunc(unit).alias("start")).collect())
            expected = db.sql(f"select {unit}(t), date_trunc('{unit}', t) from dates").fetchall()
            assert result[1].type == dtype
            if unit in ("hour", "minute", "second"):
                assert result[0].type == pa.int32()
            elif unit in ("quarter", "week"):
                assert result[0].type == pa.int64()
            for row, (part, start) in zip(result.to_pylist(), expected, strict=True):
                assert row["part"] == part
                assert row["start"] == (start.date() if is_date and isinstance(start, datetime) else start)
        for unit in ["millennium", "minute" if is_date else ""]:
            with pytest.raises(ValueError):
                q.select(t.date_trunc(unit))
        if is_date:
            with pytest.raises(TypeError):
                q.select(t.hour())


def test_date_trunc_checks_unrepresentable_lower_boundary():
    with qe.Runtime() as rt, qe.Session(rt) as s:
        for dtype, value in [(pa.date32(), -(1 << 31)), (pa.timestamp("us"), -(1 << 63))]:
            q = s.from_arrow(pa.record_batch({"t": pa.array([value], dtype)}))
            with pytest.raises(ValueError, match="overflow"):
                q.select(qe.col("t").date_trunc("year")).collect()
