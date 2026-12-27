"""Quantiles from Python, with a parameter, and on disk. tests/sql_templates/aggregates.py has their values."""
from datetime import datetime

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

NAN = float("nan")


def test_a_small_float_keeps_its_digits():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [0.0, 1e20]}))
        x = qe.col("x")
        result = pa.table(query.select(x.quantile_cont(1e-19).alias("a"), x.quantile_cont(1 / 3000).alias("b"),
                                       x.quantile_disc(1e-30).alias("c"), x.quantile_cont(1e-300).alias("d")).collect())
    assert result.to_pydict() == {"a": [pytest.approx(10.0)], "b": [pytest.approx(1e20 / 3000)], "c": [0.0], "d": [0.0]}


def test_bound_parameter_as_the_fraction():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"v": [1, 2, 3, 4, 5]}))
        query = "SELECT quantile_cont(v, ?), percentile_disc(?) WITHIN GROUP (ORDER BY v DESC) FROM t"
        assert [field.type for field in cur.adbc_prepare(query)] == [pa.float64(), pa.float64()]
        cur.execute(query, parameters=(0.625, 0.2))
        assert cur.fetchall() == [(3.5, 5)]


def test_python_quantiles():
    t = pa.record_batch({"k": ["a", "a", "a", "b", "b"], "v": [3, 1, 10, 4, 8], "w": ["x", "z", "y", None, "q"]})
    v = qe.col("v")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(t)
        grouped = query.group_by("k").agg(v.median(), v.quantile_cont(0.25).alias("low"), v.quantile_disc(0.5).alias("mid"),
                                          qe.col("w").median().alias("word"), v.sum().alias("total"))
        assert pa.table(grouped.sort("k").collect()).to_pydict() == {
            "k": ["a", "b"], "median(v)": [3.0, 6.0], "low": [2.0, 5.0], "mid": [3, 4], "word": ["y", "q"], "total": [14, 12]}
        assert pa.table(query.select((v + 1).median().alias("m"), v.max().alias("top")).collect()).to_pydict() == {
            "m": [5.0], "top": [10]}
        # Any name is free for a key or an output.
        named = session.from_arrow(pa.record_batch({"__collected1": [1, 2, 1], "v": [10, 20, 30]}))
        assert pa.table(named.group_by("__collected1").agg(v.median().alias("m"), v.sum().alias("__collected_1"))
                        .sort("__collected1").collect()).to_pydict() == {
            "__collected1": [1, 2], "m": [20.0, 20.0], "__collected_1": [40, 20]}
        for bad in (-0.1, 1.1, NAN):
            with pytest.raises(ValueError):
                v.quantile_cont(bad)
        with pytest.raises(ValueError):
            query.select(v.median(), "k")


def test_quantiles_stay_within_the_budget(tmp_path):
    """Groups spill. The values of one group must fit in memory together, or the query fails and releases everything."""
    t = pa.table({"g": pa.array([i % 500 for i in range(60000)], pa.int64()),
                  "v": pa.array([(i * 7919) % 60013 for i in range(60000)], pa.int64())})
    query = "SELECT count(*) AS n, sum(m) AS s FROM (SELECT {} median(v) AS m FROM t {}) q"
    with make_runtime(cpu_threads=1, spill_directory=str(tmp_path)) as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        grouped = query.format("g,", "GROUP BY g")
        with duckdb.connect(config={"threads": 1}) as db:
            db.register("t", t)
            expected = db.sql(grouped).to_arrow_table().to_pydict()
        assert pa.table(session.sql(grouped).collect(memory_limit="1 MiB")).to_pydict() == expected
        assert runtime.stats()["total_spilled_bytes"] > 0
        with pytest.raises(qe.ResourceLimitError):
            session.sql(query.format("", "")).collect(memory_limit="400 KiB")  # Of 480 KB of values.
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
