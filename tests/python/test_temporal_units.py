"""Timestamps at every Arrow unit and zone, times of day and negative decimal scales."""
import decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        yield s


def table(session, sql):
    return pa.table(session.sql(sql).collect())


@pytest.mark.parametrize("typ", [
    pa.timestamp("s"), pa.timestamp("ms", "UTC"), pa.timestamp("us", "Asia/Tokyo"), pa.timestamp("ns"),
    pa.time32("s"), pa.time32("ms"), pa.time64("us"), pa.time64("ns"), pa.decimal128(2, -2),
])
def test_values_round_trip_and_sort(session, typ):
    # Compare ticks through each type's integer storage; pyarrow cannot make Python
    # datetimes from every unit.
    storage = pa.int32() if typ in (pa.time32("s"), pa.time32("ms")) else pa.int64()
    raw = [30, None, 10, 20]
    if pa.types.is_decimal(typ):
        values = pa.array([None if v is None else decimal.Decimal(v).scaleb(2) for v in raw], typ)
        ticks = lambda column: [None if v is None else int(v.scaleb(-2)) for v in column.to_pylist()]
    else:
        values = pa.array(raw, storage).cast(typ)
        ticks = lambda column: column.cast(storage).to_pylist()
    session.register("t", pa.table({"k": [1, 2, 3, 4], "v": values}))
    out = table(session, "SELECT v FROM t ORDER BY v")
    assert out.schema.field("v").type == typ
    assert ticks(out["v"]) == [10, 20, 30, None]
    assert table(session, "SELECT k FROM t WHERE v = (SELECT max(v) FROM t)")["k"].to_pylist() == [1]


def test_date_parts_and_truncation_use_the_unit(session):
    # 1970-01-02 03:04:05.678 in each unit.
    seconds = 86400 + 3 * 3600 + 4 * 60 + 5
    session.register("t", pa.table({
        "s": pa.array([seconds], pa.timestamp("s")),
        "ms": pa.array([seconds * 1000 + 678], pa.timestamp("ms")),
        "ns": pa.array([(seconds * 1000 + 678) * 1_000_000], pa.timestamp("ns")),
    }))
    for col in ["s", "ms", "ns"]:
        row = table(session, f"SELECT day({col}) AS d, hour({col}) AS h, minute({col}) AS m, second({col}) AS sec, "
                             f"date_trunc('hour', {col}) AS tr FROM t").to_pylist()[0]
        assert (row["d"], row["h"], row["m"], row["sec"]) == (2, 3, 4, 5)
        assert row["tr"].isoformat() == "1970-01-02T03:00:00"


def test_mixed_units_compare_at_the_finer_unit(session):
    session.register("t", pa.table({
        "ms": pa.array([1001], pa.timestamp("ms")),
        "ns": pa.array([1_001_000_001], pa.timestamp("ns")),
    }))
    row = table(session, "SELECT ms < ns AS lt, CAST(ns AS TIMESTAMP(3)) = ms AS eq FROM t").to_pylist()[0]
    assert row == {"lt": True, "eq": True}


def test_sql_temporal_types_and_literals(session):
    session.execute("CREATE TABLE ts (s TIMESTAMP(0), ms TIMESTAMP(3), ns TIMESTAMP(9), tz TIMESTAMP(6) WITH TIME ZONE,"
                    " t TIME, t3 TIME(3))")
    session.execute("INSERT INTO ts VALUES (TIMESTAMP '2023-05-15 13:45:30', '2023-05-15 13:45:30.123',"
                    " TIMESTAMP '1677-09-21 00:12:43.145224192', '2023-05-15 13:45:30+05:30',"
                    " TIME '13:45:31.123456', '12:30:45.500')")
    out = table(session, "SELECT * FROM ts")
    assert [f.type for f in out.schema] == [pa.timestamp("s"), pa.timestamp("ms"), pa.timestamp("ns"),
                                            pa.timestamp("us", "UTC"), pa.time64("us"), pa.time32("ms")]
    ints = {name: out[name].cast(pa.int32() if name == "t3" else pa.int64())[0].as_py() for name in out.column_names}
    assert ints == {"s": 1684158330, "ms": 1684158330123, "ns": -9223372036854775808,
                    "tz": 1684138530000000, "t": 49531123456, "t3": 45045500}
    assert table(session, "SELECT CAST('13:45:31.123456' AS TIME) AS t")["t"].type == pa.time64("us")


def test_out_of_range_and_unsupported_outputs(session, tmp_path):
    with pytest.raises(ValueError, match="out of range"):
        session.execute("SELECT TIMESTAMP '0001-01-01 00:00:00.000000001' AS t")
    session.register("t", pa.table({"v": pa.array([1], pa.timestamp("ms"))}))
    with pytest.raises(NotImplementedError, match="Parquet output does not support timestamp\\(ms\\)"):
        session.execute(f"COPY (SELECT v FROM t) TO '{tmp_path / 'x.parquet'}' (FORMAT PARQUET)")


@pytest.mark.parametrize("values, expected_type", [
    (pa.array(["a", None, "a much longer string than twelve bytes"], pa.string_view()), pa.string()),
    (pa.array([b"\x00", None, b"bytes beyond the inline twelve"], pa.binary_view()), pa.binary()),
    (pa.array([b"abc", None, b"xyz"], pa.binary(3)), pa.binary()),
    (pa.array([1.5, None, -2.0], pa.float16()), pa.float32()),
    (pa.array(["x", None, "y"]).dictionary_encode(), pa.string()),
    (pa.DictionaryArray.from_arrays(pa.array([1, None, 0], pa.int8()), pa.array([7, None], pa.int64())), pa.int64()),
])
def test_other_layouts_import_as_engine_types(session, values, expected_type):
    session.register("t", pa.table({"k": [1, 2, 3], "v": values}))
    out = table(session, "SELECT v FROM t ORDER BY k")
    assert out.schema.field("v").type == expected_type
    assert out["v"].to_pylist() == values.cast(expected_type).to_pylist()


def test_update_and_delete_rewrite_matching_rows(session):
    session.execute("CREATE TABLE t (id INT, v VARCHAR, n BIGINT NOT NULL)")
    session.execute("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, NULL, 30), (NULL, 'd', 40)")
    session.execute("UPDATE t SET id = id + 10, v = 'u' WHERE id = 1")  # a NULL id never matches
    session.execute("DELETE FROM t WHERE v IS NULL")
    assert table(session, "SELECT id, v, n FROM t ORDER BY n").to_pylist() == [
        {"id": 11, "v": "u", "n": 10}, {"id": 2, "v": "b", "n": 20}, {"id": None, "v": "d", "n": 40}]
    with pytest.raises(ValueError, match="non-nullable"):
        session.execute("UPDATE t SET n = NULL WHERE id = 2")
    with pytest.raises(ValueError, match="unknown column in UPDATE"):
        session.execute("UPDATE t SET nope = 1")
    session.execute("DELETE FROM t")
    assert table(session, "SELECT count(*) AS c FROM t").to_pylist() == [{"c": 0}]


def test_hex_byte_literals(session):
    out = table(session, "SELECT X'deadbeef' AS a, from_hex('00ff') AS b, X'' AS c, CAST(X'41' AS VARBINARY(4)) AS d")
    assert out.to_pylist() == [{"a": b"\xde\xad\xbe\xef", "b": b"\x00\xff", "c": b"", "d": b"A"}]
    with pytest.raises(ValueError, match="even number"):
        table(session, "SELECT X'abc' AS a")
