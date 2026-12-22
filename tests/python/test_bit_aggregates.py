"""bit_and, bit_or, bit_xor and count_if through SQL and Python, compared with DuckDB and written results."""
import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

SIGNED = [-1, 6, None, -128, 127, 3, None, None, 5]
UNSIGNED = [255, 6, None, 128, 127, 3, None, None, 5]
# Group 3 holds only nulls and the null group has one row.
ROWS = pa.table({
    "g": pa.array([1, 1, 1, 2, 2, 2, 3, 3, None], pa.int32()),
    **{f"i{bits}": pa.array(SIGNED, type) for bits, type in
       [(8, pa.int8()), (16, pa.int16()), (32, pa.int32()), (64, pa.int64())]},
    **{f"u{bits}": pa.array(UNSIGNED, type) for bits, type in
       [(8, pa.uint8()), (16, pa.uint16()), (32, pa.uint32())]},
    "u64": pa.array([2**64 - 1, 6, None, 2**63, 2**63 + 1, 3, None, None, 5], pa.uint64()),
    "b": [True, False, None, True, True, None, None, None, False],
    "x": [1.5] * 9,
})


@pytest.fixture(scope="module", params=[1, 4])
def engines(request):
    with duckdb.connect(config={"threads": 1}) as duck, make_runtime(cpu_threads=request.param) as runtime, \
            qe.Session(runtime) as session:
        duck.register("t", ROWS)
        session.register("t", ROWS)
        yield session, duck


def check(engines, query):
    session, duck = engines
    actual = pa.table(session.sql(query).collect())
    assert list(zip(*actual.to_pydict().values())) == duck.execute(query).fetchall(), query
    return actual


@pytest.mark.parametrize("column", ["i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64"])
def test_bit_aggregates_match_duckdb(engines, column):
    calls = f"bit_and({column}) AS a, bit_or({column}) AS o, bit_xor({column}) AS x"
    result = check(engines, f"SELECT g, {calls} FROM t GROUP BY g ORDER BY g")
    assert {result.schema.field(name).type for name in "aox"} == {ROWS.schema.field(column).type}
    check(engines, f"SELECT {calls} FROM t")
    check(engines, f"SELECT {calls} FROM t WHERE g = 3")
    check(engines, f"SELECT {calls} FROM t WHERE false")


def test_filter_distinct_and_other_clauses_match_duckdb(engines):
    for query in [
        "SELECT g, bit_xor(i32) FILTER (WHERE i32 > 0) AS a, bit_and(DISTINCT i32) AS b, bit_or(DISTINCT i32) AS c, "
        "sum(i32) AS s, count(DISTINCT i32) AS n FROM t GROUP BY g ORDER BY g",
        "SELECT g, count_if(b) AS a, countif(i32 > 3) AS b, count_if(b) FILTER (WHERE i32 < 100) AS c, "
        "count_if(DISTINCT b) AS d, count_if(i32 IS NULL) AS e FROM t WHERE g <> 3 GROUP BY g ORDER BY g",
        "SELECT g FROM t GROUP BY g HAVING count_if(b) > 0 ORDER BY bit_or(i32)",
        "SELECT g, (SELECT count_if(o.b) FROM t o WHERE o.g = t.g) AS n FROM t WHERE g < 3 ORDER BY g",
        "SELECT g, (SELECT bit_or(o.i32) FROM t o WHERE o.g = t.g + 1) AS n FROM t ORDER BY g, n",
        "SELECT count_if('true') AS a, countif('false') AS b, count_if(b) FILTER (WHERE 'true') AS c FROM t",
    ]:
        check(engines, query)


def test_count_if_of_an_absent_group_is_zero(engines):
    """Groups 2 and 3 have no group two after them, and the null group matches none."""
    result = pa.table(engines[0].sql("SELECT DISTINCT g, (SELECT count_if(o.i32 > 5) FROM t o WHERE o.g = t.g + 1) AS n "
                                     "FROM t ORDER BY g").collect())
    assert result.to_pydict() == {"g": [1, 2, 3, None], "n": [1, 0, 0, 0]}


def test_a_row_the_filter_excludes_cannot_fail(engines):
    """As for sum(). DuckDB evaluates every row first and raises an error."""
    result = pa.table(engines[0].sql("SELECT count_if(10 // (i32 - 6) < 0) FILTER (WHERE i32 <> 6) AS a, "
                                     "bit_or(10 // (i32 - 6)) FILTER (WHERE i32 <> 6 AND i32 > 0) AS b FROM t").collect())
    # 10 // -7, 10 // -134, 10 // 121, 10 // -3 and 10 // -1
    assert result.to_pydict() == {"a": [3], "b": [-1]}


def test_a_parameter_is_an_integer():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"v": [1, 2, 3]}))
        for query in ("SELECT CAST(bit_and(?) AS VARCHAR) FROM t", "SELECT bit_xor(?) + 1.5 FROM t"):
            assert [field.type for field in cur.adbc_prepare(query)] == [pa.int64()], query
        cur.execute("SELECT CAST(bit_and(?) AS VARCHAR) FROM t", parameters=(6,))
        assert cur.fetchall() == [("6",)]
        with pytest.raises(adbc_dbapi.Error):
            cur.adbc_prepare("SELECT bit_and(?) = true FROM t")


def test_count_if_is_zero_when_no_condition_is_true(engines):
    """DuckDB returns null if every condition is null, but zero for the same count(*) FILTER."""
    for where in ("false", "g = 3"):
        result = pa.table(engines[0].sql(f"SELECT count_if(b) AS n, count(*) FILTER (WHERE b) AS m FROM t WHERE {where}").collect())
        assert result.to_pydict() == {"n": [0], "m": [0]}


@pytest.mark.parametrize("call, error", [
    ("bit_and(x)", TypeError), ("bit_or(b)", TypeError), ("bit_xor(DISTINCT i32)", NotImplementedError),
    ("bit_and(i32, 1)", ValueError), ("count_if(i32)", TypeError), ("count_if()", ValueError),
    ("bit_and(i32) OVER ()", NotImplementedError), ("count_if(b) OVER ()", NotImplementedError),
])
def test_invalid_bit_aggregates_are_rejected(engines, call, error):
    with pytest.raises(error):
        engines[0].sql(f"SELECT {call} FROM t")


def test_python_bit_aggregates():
    batch = pa.record_batch({"k": [1, 2, 1], "v": pa.array([12, 1, 10], pa.uint8())})
    v = qe.col("v")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch).group_by("k").agg(v.bit_and(), v.bit_or().alias("o"), v.bit_xor().alias("x"))
        result = pa.table(query.sort("k").collect())
        for frame in (None, qe.rows_between(-1, 0)):
            with pytest.raises(NotImplementedError):
                session.from_arrow(batch).window(v.bit_and().alias("a"), order_by="k", frame=frame)
    assert result.to_pydict() == {"k": [1, 2], "bit_and(v)": [8, 1], "o": [14, 1], "x": [6, 1]}
    assert result.schema.field("x").type == pa.uint8()


def test_bit_aggregates_combine_partial_groups(tmp_path):
    """More groups than fit in memory spill, and each group's parts meet again."""
    t = pa.table({"i": range(40000)})
    columns = """i % 9000 AS g, ((i * 7919) % 251 - 125)::tinyint AS b, ((i * 7919) % 65521 - 30000)::integer AS v,
        ((i * 7919) % 65521)::ubigint * 280000000000000 AS u"""
    query = """SELECT g, bit_and(b) AS a, bit_or(v) AS o, bit_xor(v) AS x, bit_and(u) AS p, bit_or(u) AS q, bit_xor(u) AS r,
        count_if(v > 0) AS n FROM t GROUP BY g ORDER BY g"""
    with duckdb.connect(config={"threads": 1}) as duck, make_runtime(cpu_threads=4, spill_directory=str(tmp_path)) as runtime, \
            qe.Session(runtime) as session:
        duck.register("rows", t)
        values = duck.sql(f"SELECT {columns} FROM rows").to_arrow_table()
        duck.register("t", values)
        session.register("t", values)
        expected = duck.sql(query).fetchall()
        for limit in ("64 MiB", "2 MiB"):
            with session.sql(query).stream(memory_limit=limit) as stream:
                actual = pa.Table.from_batches([pa.record_batch(batch) for batch in stream])
            assert list(zip(*actual.to_pydict().values())) == expected
        assert runtime.stats()["total_spilled_bytes"] > 0
