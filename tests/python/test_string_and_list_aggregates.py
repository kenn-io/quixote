"""string_agg and list from Python, with a parameter, and on disk. tests/sql_templates/aggregates.py has their values."""

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def test_bound_parameter_as_the_separator():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"s": ["a", "b", "c"]}))
        cur.execute("SELECT string_agg(s, ? ORDER BY s) FROM t", parameters=("; ",))
        assert cur.fetchall() == [("a; b; c",)]


def test_python_ordered_aggregates():
    t = pa.record_batch({"g": [1, 2, 1, 1], "s": ["c", None, "a", "b"], "k": [2, 1, None, 1]})
    s = qe.col("s")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(t)
        grouped = query.group_by("g").agg(
            s.string_agg("-", order_by=qe.SortKey("k", descending=True, nulls_first=True)), s.string_agg(order_by="s").alias("sorted"),
            s.list_agg(order_by=["k", "s"]).alias("all"), qe.count_rows().alias("n"))
        assert pa.table(grouped.sort("g").collect()).to_pydict() == {
            "g": [1, 2], "string_agg(s)": ["a-c-b", None], "sorted": ["a,b,c", None], "all": [["b", "c", "a"], [None]], "n": [3, 1]}
        assert pa.table(query.select(s.string_agg(""), qe.col("k").sum().alias("t")).collect()).to_pydict() == {
            "string_agg(s)": ["cab"], "t": [4]}
        with pytest.raises(TypeError):
            query.select(qe.col("k").string_agg())
        assert set(pa.table(query.window(s.median().alias("w")).collect())["w"].to_pylist()) == {"b"}
        for aggregate in (s.string_agg(), s.list_agg()):
            for frame in (None, qe.rows_between(-1, 0)):
                with pytest.raises(NotImplementedError):
                    query.window(aggregate.alias("w"), order_by="k", frame=frame)


def test_ordered_aggregates_spill_within_the_budget(tmp_path):
    rows = 20000
    t = pa.table({"g": [i % 700 for i in range(rows)], "k": [(i * 7919) % 20011 for i in range(rows)],
                  "s": [f"{i:04x}" * (i % 5) if i % 11 else None for i in range(rows)]})
    grouped = "SELECT g, string_agg(s, ',' ORDER BY k) AS a, list(k ORDER BY s, k DESC) AS l FROM t GROUP BY g ORDER BY g"
    with duckdb.connect(config={"threads": 1}) as db, \
            make_runtime(cpu_threads=1, spill_directory=str(tmp_path)) as runtime, qe.Session(runtime) as session:
        db.register("t", t)
        session.register("t", t)
        expected = db.sql(grouped).to_arrow_table().to_pydict()
        with session.sql(grouped).stream(memory_limit="2 MiB") as stream:
            actual = pa.Table.from_batches([pa.record_batch(batch) for batch in stream]).to_pydict()
        assert actual == expected
        assert runtime.stats()["total_spilled_bytes"] > 0
        # Nested values spill too, though their size is known only from their children.
        nested = pa.table({"g": [i % 500 for i in range(5000)], "id": range(5000),
                           "n": pa.array([[f"{i:0800d}"] for i in range(5000)], pa.list_(pa.string()))})
        db.register("nested", nested)
        session.register("nested", nested)
        spilled = runtime.stats()["total_spilled_bytes"]
        query = "SELECT g, list(n ORDER BY id DESC) AS l FROM nested GROUP BY g ORDER BY g"
        with session.sql(query).stream(memory_limit="4 MiB") as stream:
            actual = pa.Table.from_batches([pa.record_batch(batch) for batch in stream]).to_pydict()
        assert actual == db.sql(query).to_arrow_table().to_pydict()
        assert runtime.stats()["total_spilled_bytes"] > spilled
        with pytest.raises(qe.ResourceLimitError):
            session.sql("SELECT list(k) AS l FROM t").collect(memory_limit="256 KiB")
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
