"""arg_max, first and the statistics of pairs through SQL and Python, compared with DuckDB and written results."""
from datetime import date
from decimal import Decimal
import math

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

NAN, INF = float("nan"), float("inf")

# Group 3 has no row with both values, group 4 has one, and the null group has two.
ROWS = pa.table({
    "id": pa.array(range(14), pa.int64()),
    "g": pa.array([1, 1, 1, 1, 1, 2, 2, 2, 3, 3, 4, None, None, 2], pa.int32()),
    "v": pa.array([4, None, 9, 1, 7, 3, 5, 8, 2, None, 6, 10, 12, 11], pa.int32()),
    "x": pa.array([0.5, 1.0, NAN, None, -2.0, 1.5, INF, 2.0, None, 4.0, 3.0, -1.0, 0.25, -INF]),
    "y": pa.array([1.0, 2.0, 0.5, 3.0, 2.5, 1.0, 4.0, 9.0, 1.0, None, 2.0, 5.0, 7.0, 1.0]),
    "z": pa.array([1.0, 2.0, 0.5, None, 2.5, 3.0, 3.0, 3.0, None, 4.0, 5.0, 1.0, 2.0, 3.0], pa.float32()),
    "s": ["b", "a", None, "é", "", "p", "q", None, "r", "s", "one", "m", "n", "o"],
    "m": pa.array([Decimal(n) / 100 if n is not None else None
                   for n in [150, 20, 7, None, -5, 1, 2, 3, None, 9, 4, 5, 6, 8]], pa.decimal128(25, 2)),
    "d": pa.array([date(2024, 1, 1 + (n * 5) % 17) for n in range(14)]),
    "b": [True, False, None, True, False, True, None, False, None, None, True, False, True, None],
    "n": pa.array([[1, 2], [], None, [None], [3], [4], [5, 6], None, None, None, [7], [8], [9], []], pa.list_(pa.int64())),
})


def canonical(rows):
    def cell(value):
        if isinstance(value, float):
            return "nan" if math.isnan(value) else float(f"{value:.11g}") + 0.0
        return value
    return [tuple(cell(v) for v in row) for row in rows]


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
    assert canonical(zip(*actual.to_pydict().values())) == canonical(duck.execute(query).fetchall()), query
    return actual


@pytest.mark.parametrize("column", ["id", "v", "x", "z", "s", "m", "d", "b", "n"])
def test_arg_extremes_and_first_of_every_type_match_duckdb(engines, column):
    result = check(engines, f"""SELECT g, arg_max({column}, id) AS a, arg_min({column}, id) AS b, max_by({column}, v) AS c,
        min_by({column}, s) AS d, first({column} ORDER BY id) AS e, first({column} ORDER BY v DESC NULLS LAST) AS f,
        last({column} ORDER BY id) AS h, last({column} ORDER BY v NULLS FIRST) AS i,
        any_value({column} ORDER BY id DESC) AS j FROM t GROUP BY g ORDER BY g""")
    assert {result.schema.field(name).type for name in "abcdefhij"} == {ROWS.schema.field(column).type}


@pytest.mark.parametrize("by", ["v", "x", "z", "s", "m", "d", "id % 7", "-id"])
def test_arg_extremes_by_every_type_match_duckdb(engines, by):
    check(engines, f"SELECT g, arg_max(id, {by} ORDER BY id) AS a, arg_min(id, {by} ORDER BY id) AS b "
                   "FROM t GROUP BY g ORDER BY g")


def test_pair_statistics_match_duckdb(engines):
    pairs = [("y", "v"), ("v", "y"), ("z", "y"), ("m", "v"), ("v", "z"), ("x", "y"), ("v", "2"), ("id", "id")]
    calls = ", ".join(f"{fn}({a}, {b}) AS {fn[-3:]}{i}" for i, (a, b) in enumerate(pairs)
                      for fn in ("corr", "covar_pop", "covar_samp", "regr_slope", "regr_count"))
    check(engines, f"SELECT g, {calls} FROM t GROUP BY g ORDER BY g")
    check(engines, f"SELECT {calls} FROM t")
    check(engines, f"SELECT {calls} FROM t WHERE false")


def test_pair_statistics_of_large_and_undefined_numbers(engines):
    session, duck = engines
    query = "SELECT covar_pop(y, x) AS a, covar_samp(y, x) AS b, corr(y, x) AS c, regr_slope(y, x) AS d FROM p"
    def run(engine, rows):
        engine.register("p", pa.table({"y": [float(y) for y, _ in rows], "x": [float(x) for _, x in rows]}))
        return engine.execute(query).fetchall() if engine is duck else [
            tuple(pa.table(engine.sql(query).collect()).to_pylist()[0].values())]
    # Squares of these overflow, but not those of their differences.
    for rows in ([(1e160, 1e160), (1e160 + 1e145, 1e160 + 1e145)], [(1e160, 1), (1e160 + 1e145, 2)], [(1e200, 1)]):
        assert canonical(run(session, rows)) == canonical(run(duck, rows)), rows
    # So do the products of these differences, but not their share of the total.
    for low, high, expected in ((0, 1.5e154, (5.625e307, 1.125e308, 1, 1)), (-8e153, 8e153, (6.4e307, 1.28e308, 1, 1))):
        assert run(session, [(low, low), (high, high)]) == [pytest.approx(expected)]
    # The order of the rows makes no difference.
    for rows in ([(1, 2), (INF, 1), (3, 4)], [(INF, 1), (1, 2), (3, 4)], [(1, 2), (2, -INF)], [(1, NAN), (2, 3)]):
        assert canonical(run(session, rows)) == [("nan",) * 4], rows
    assert canonical(run(session, [(INF, 1)])) == [("nan", None, "nan", "nan")]


def test_a_filter_guards_the_arguments(engines):
    for call, expected in [
        ("arg_max(CAST(s AS INTEGER), id)", 42),
        ("arg_min(id, CAST(s AS INTEGER))", 2),
        ("any_value(CAST(s AS INTEGER) ORDER BY id)", 42),
        ("regr_count(id, CAST(s AS INTEGER))", 1),
        ("regr_count(CAST(s AS INTEGER), id)", 1),
    ]:
        query = f"SELECT {call} FILTER (WHERE s <> 'bad') AS a FROM (VALUES (1, 'bad'), (2, '42'), (3, NULL)) t(id, s)"
        assert pa.table(engines[0].sql(query).collect())["a"].to_pylist() == [expected], call


def test_filters_and_neighbors_match_duckdb(engines):
    for query in [
        "SELECT g, arg_max(s, v) FILTER (WHERE v < 9) AS a, corr(y, v) FILTER (WHERE id <> 2) AS b, first(s ORDER BY id) "
        "FILTER (WHERE id > 1) AS c, count(*) AS n, arg_max(DISTINCT s, v) AS d, median(v) AS m, count(DISTINCT s) AS u, "
        "string_agg(s, ',' ORDER BY id) AS l FROM t GROUP BY g ORDER BY g",
        "SELECT g FROM t GROUP BY g HAVING arg_max(v, id) > 5 ORDER BY arg_max(v, id)",
        "SELECT g, b, arg_max(id, v) AS a FROM t GROUP BY ROLLUP (g, b) ORDER BY g, b, a",
        "SELECT id, (SELECT arg_max(o.s, o.v) FROM t o WHERE o.g = t.g) AS a FROM t ORDER BY id",
        "SELECT arg_max(s, v) AS a, arg_min(s, v) AS b, arg_max(NULL, v) IS NULL AS c, arg_max(s, NULL) AS d FROM t",
    ]:
        check(engines, query)


def test_regr_count_counts_like_count(engines):
    for query in [
        "SELECT g, regr_count(y, v) FILTER (WHERE id <> 2) AS a, regr_count(x, y ORDER BY id) AS b, count(*) AS n "
        "FROM t GROUP BY g HAVING regr_count(y, v) <> 1 ORDER BY g",
        # Without rows it is 0, also where a join finds no row for the subquery.
        "SELECT id, (SELECT regr_count(o.y, o.v) FROM t o WHERE o.g = t.v) AS a FROM t ORDER BY id",
        "SELECT regr_count(NULL, v) AS a, regr_count(y, 1) + 1 AS b FROM t",
    ]:
        check(engines, query)
    result = pa.table(engines[0].sql("SELECT regr_count(y, v) AS a FROM t").collect())
    assert result.schema.field("a").type == pa.int64()


def test_an_order_decides_between_tied_rows(engines):
    check(engines, "SELECT g, arg_max(s, id % 2 ORDER BY id) AS a, arg_max(s, id % 2 ORDER BY id DESC) AS b, "
                   "arg_min(id, y ORDER BY v DESC NULLS LAST, id) FILTER (WHERE id > 1) AS c, "
                   "arg_max(id, 0 ORDER BY x, id) AS d FROM t GROUP BY g ORDER BY g")


def test_first_without_an_order_keeps_nulls(engines):
    result = pa.table(engines[0].sql("SELECT g, first(CAST(NULL AS INTEGER)) AS a, first(g) AS b FROM t GROUP BY g ORDER BY g").collect())
    assert result.to_pydict() == {"g": [1, 2, 3, 4, None], "a": [None] * 5, "b": [1, 2, 3, 4, None]}


@pytest.mark.parametrize("call, error", [
    ("arg_max(v)", ValueError), ("arg_max(v, id, 2)", NotImplementedError), ("arg_max(v, n)", TypeError),
    ("corr(v, s)", TypeError), ("corr(v)", ValueError), ("corr(DISTINCT v, id)", NotImplementedError),
    ("regr_count(v, s)", TypeError), ("regr_count(v)", ValueError), ("regr_count(DISTINCT v, id)", NotImplementedError),
    ("last(v)", NotImplementedError), ("last(DISTINCT v ORDER BY id)", NotImplementedError),
    ("any_value(DISTINCT v ORDER BY id)", NotImplementedError), ("arg_max(v, id, 2 ORDER BY id)", NotImplementedError),
    ("arg_max(v ORDER BY id)", ValueError), ("arg_max(v, id ORDER BY n)", TypeError), ("first(v, id)", ValueError), ("arg_max(max(v), id)", ValueError),
    ("arg_max(v, id) OVER ()", NotImplementedError), ("corr(v, id) OVER (ORDER BY id)", NotImplementedError),
])
def test_invalid_pair_aggregates_are_rejected(engines, call, error):
    with pytest.raises(error):
        engines[0].sql(f"SELECT {call} FROM t")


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
