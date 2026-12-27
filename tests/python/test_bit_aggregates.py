"""Bitwise aggregates from Python, with a parameter, and on disk. tests/sql_templates/aggregates.py has their values."""
import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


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
