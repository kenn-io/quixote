"""arg_max, first and the statistics of pairs from Python, with parameters, and on disk. tests/sql_templates/aggregates.py has their values."""
from datetime import date
import math

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

NAN = float("nan")


def canonical(rows):
    def cell(value):
        if isinstance(value, float):
            return "nan" if math.isnan(value) else float(f"{value:.11g}") + 0.0
        return value
    return [tuple(cell(v) for v in row) for row in rows]


def test_python_pair_aggregates():
    batch = pa.record_batch({"k": [1, 2, 1, 1], "v": [3, 1, None, 4], "w": [10.0, 5.0, 99.0, 12.0], "s": ["c", "z", "a", "b"]})
    v, w, s = qe.col("v"), qe.col("w"), qe.col("s")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(batch).group_by("k").agg(
            s.arg_max("w"), s.arg_min(qe.col("w")), v.arg_max("w").alias("v"), v.first(order_by=qe.SortKey("w", descending=True)),
            v.regr_slope(w).alias("slope"), v.covar_samp(w).alias("cov")).sort("k").collect())
    assert result.to_pydict() == {"k": [1, 2], "arg_max(s)": ["a", "z"], "arg_min(s)": ["c", "z"], "v": [4, 1],
                                  "first(v)": [None, 1], "slope": [0.5, pytest.approx(NAN, nan_ok=True)], "cov": [1.0, None]}


@pytest.mark.parametrize("call", [
    "first(?)", "first(? ORDER BY v)", "last(? ORDER BY v)", "any_value(? ORDER BY v)", "arg_max(?, v)",
    "arg_min(?, v ORDER BY s) FILTER (WHERE v > 1)",
])
def test_bound_parameters_as_the_returned_value(call):
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"v": [1, 2, 3], "s": ["a", "b", "c"]}))
        # The type comes from where the result is used, as for any_value(?).
        for other, kind, value in (("DATE '2024-01-01'", pa.date32(), date(2025, 6, 7)), ("'text'", pa.string(), "x"),
                                   ("1.5::DOUBLE", pa.float64(), 2.5)):
            query = f"SELECT coalesce({call}, {other}) FROM t"
            assert [field.type for field in cur.adbc_prepare(query)] == [kind], query
            cur.execute(query, parameters=(value,))
            assert cur.fetchall() == [(value,)], query


def test_pair_aggregates_combine_partial_groups(tmp_path):
    # Four rows for each group, in different batches. The strings make the groups outgrow the smaller limit.
    rows = 1200
    t = pa.table({"g": [i % 300 for i in range(rows)], "k": [(i * 7919) % 40009 for i in range(rows)],
                  "s": [f"{i:0200}" for i in range(rows)]})
    t = pa.Table.from_batches(t.to_batches(max_chunksize=100))
    query = "SELECT g, arg_max(s, k) AS a, first(s ORDER BY k) AS b, covar_pop(k, g + k % 7) AS c, " \
            "corr(k, k % 11) AS r FROM t GROUP BY g ORDER BY g"
    with duckdb.connect(config={"threads": 1}) as duck, make_runtime(cpu_threads=4, spill_directory=str(tmp_path)) as runtime, \
            qe.Session(runtime) as session:
        duck.register("t", t)
        session.register("t", t)
        expected = canonical(duck.sql(query).fetchall())
        for limit, spills in (("64 MiB", False), ("1 MiB", True)):
            with session.sql(query).stream(memory_limit=limit) as stream:
                actual = pa.Table.from_batches([pa.record_batch(batch) for batch in stream])
            assert canonical(zip(*actual.to_pydict().values())) == expected
            assert (runtime.stats()["total_spilled_bytes"] > 0) == spills
