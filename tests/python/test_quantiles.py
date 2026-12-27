"""median, quantile_* and percentile_* through SQL and Python, compared with DuckDB and written results."""
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
import math

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

NAN, INF = float("nan"), float("inf")

# Group 4 holds only nulls, group 5 has one row and the null group has two values.
ROWS = pa.table({
    "id": pa.array(range(15), pa.int64()),
    "g": pa.array([1, 1, 1, 1, 2, 2, 2, 3, 3, 4, 4, 5, None, None, None], pa.int32()),
    "i": pa.array([5, 1, 1, 9, -4, None, 7, 2, 3, None, None, 8, 6, None, 6], pa.int32()),
    "u": pa.array([5, 1, 1, 9, 4, None, 7, 2, 2**64 - 1, None, None, 8, 6, None, 6], pa.uint64()),
    "x": pa.array([0.5, NAN, -1.25, 3.0, INF, 1.0, None, 2.0, 2.5, None, None, -0.0, -INF, 4.0, None]),
    "f": pa.array([0.5, 7.0, -1.25, 3.0, 8.0, 1.0, None, 2.0, 2.5, None, None, 0.0, 1.5, 4.0, None], pa.float32()),
    "m": pa.array([Decimal(n) / 100 if n is not None else None
                   for n in [1, 2, 7, 4, -1, -2, None, 11, 10, None, None, 5, -7, 8, 0]], pa.decimal128(12, 2)),
    "s": ["b", "a", "c", "", "x", None, "y", "é", "z", None, None, "one", "q", "p", None],
    "b": [True, False, True, True, False, None, True, True, False, None, None, True, False, False, None],
    "d": pa.array([date(2024, 1, 31), date(2024, 2, 29), date(1969, 12, 30), date(2024, 1, 1), date(1960, 1, 1),
                   date(1960, 1, 4), None, date(2001, 1, 1), date(2001, 1, 2), None, None, date(2000, 2, 29),
                   date(1999, 1, 1), date(1999, 1, 4), None]),
    "t": pa.array([datetime(2024, 1, 1, h, 7) if h else None for h in [3, 1, 2, 9, 5, 0, 6, 7, 8, 0, 0, 4, 1, 2, 0]],
                  pa.timestamp("us")),
})


def canonical(rows):
    def cell(value):
        if isinstance(value, float):
            return "nan" if math.isnan(value) else float(f"{value:.12g}") + 0.0
        return value
    return [tuple(cell(v) for v in row) for row in rows]


@pytest.fixture(scope="module")
def duck():
    with duckdb.connect(config={"threads": 1}) as connection:
        connection.register("t", ROWS)
        yield connection


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param) as runtime, qe.Session(runtime) as session:
        session.register("t", ROWS)
        yield session


def check(session, duck, query, types=False):
    actual = pa.table(session.sql(query).collect())
    expected = duck.sql(query).to_arrow_table()
    assert canonical(zip(*actual.to_pydict().values())) == canonical(zip(*expected.to_pydict().values())), query
    assert not types or actual.schema.types == expected.schema.types, query
    return actual


FRACTIONS = ("0", "0.1", "0.25", "0.5", "0.75", "0.9", "1", "-0.25", "-1", "CAST(0.3 AS DOUBLE)")


@pytest.mark.parametrize("column", ["i", "u", "x", "f", "m", "d", "t"])
def test_quantiles_match_duckdb(session, duck, column):
    calls = [f"median({column})"]
    calls += [f"{fn}({column}, {p})" for fn in ("quantile_disc", "quantile_cont", "quantile") for p in FRACTIONS]
    select = ", ".join(f"{call} AS c{i}" for i, call in enumerate(calls))
    check(session, duck, f"SELECT {select} FROM t", types=True)
    check(session, duck, f"SELECT g, {select} FROM t GROUP BY g ORDER BY g", types=True)


@pytest.mark.parametrize("column", ["s", "b"])
def test_types_without_a_midpoint_take_a_value(session, duck, column):
    check(session, duck, f"SELECT g, median({column}) AS m, quantile_disc({column}, 0.75) AS q FROM t GROUP BY g ORDER BY g")
    with pytest.raises(TypeError):
        session.sql(f"SELECT quantile_cont({column}, 0.5) FROM t")


def test_percentiles_within_group_match_duckdb(session, duck):
    check(session, duck, """SELECT g, percentile_cont(0.3) WITHIN GROUP (ORDER BY i) AS a,
        percentile_cont(0.3) WITHIN GROUP (ORDER BY i DESC) AS b, percentile_disc(0.3) WITHIN GROUP (ORDER BY s) AS c,
        percentile_disc(0) WITHIN GROUP (ORDER BY i DESC) AS d, percentile_disc(1) WITHIN GROUP (ORDER BY i DESC) AS e,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY i) FILTER (WHERE i > 1) AS f
        FROM t GROUP BY g ORDER BY g""")


def test_filter_distinct_and_other_aggregates_match_duckdb(session, duck):
    # Several operands sort apart, and the plain aggregates still see every row once.
    check(session, duck, """SELECT g, count(*) AS n, median(i) AS a, sum(i) AS s, median(x) AS b, avg(i) AS c,
        median(DISTINCT i) AS d, quantile_disc(DISTINCT i, 0.5) AS e, median(i) FILTER (WHERE id % 2 = 0) AS f,
        max(i) - median(i) AS h, count(DISTINCT s) AS u, median(i + 1) AS j FROM t GROUP BY g ORDER BY g""")
    check(session, duck, "SELECT count(*) AS n, count(DISTINCT i) AS u, median(i) AS m, median(i) + 1 AS o FROM t")


def test_quantiles_in_every_grouping_clause_match_duckdb(session, duck):
    for query in [
        "SELECT g FROM t GROUP BY g HAVING median(i) > 3 ORDER BY median(i), g",
        "SELECT g, b, median(i) AS m FROM t GROUP BY ROLLUP (g, b) ORDER BY g, b, m",
        "SELECT id, (SELECT median(o.i) FROM t o WHERE o.g = t.g) AS m FROM t ORDER BY id",
        "SELECT id FROM t WHERE i > (SELECT median(i) FROM t) ORDER BY id",
        "SELECT median(m) AS mm FROM (SELECT g, median(i) AS m FROM t GROUP BY g) q",
        "SELECT g % 2 AS odd, median(i) AS m FROM t GROUP BY g % 2 ORDER BY odd",
        "SELECT g, median(i) AS m, row_number() OVER (ORDER BY median(i), g) AS r FROM t GROUP BY g ORDER BY g",
        "SELECT median(i) AS m FROM t WHERE false",
        "SELECT g, median(i) AS m FROM t WHERE false GROUP BY g",
        "SELECT t.g, median(o.i) AS m FROM t JOIN t o ON t.id = o.id GROUP BY t.g ORDER BY t.g",
    ]:
        check(session, duck, query)


def test_quantiles_of_sliced_and_filtered_numbers(session):
    # Unaligned Arrow values, with a different starting bit for the nullable column.
    raw = pa.array([999, -25, 11, -2, 7, -4, 100, -999], pa.int32()).buffers()[1]
    values = pa.Array.from_buffers(pa.int32(), 6, [None, pa.py_buffer(b"x" + raw.to_pybytes()).slice(1)], offset=1)
    t = pa.record_batch({"g": [0, 0, 1, 1, 0, 1], "v": values,
                         "w": pa.array([8, 9, 10, None, 101, None, 2, None, 7, 11], pa.int16()).slice(3, 6)})
    aggregates = "median(v) AS m, quantile_disc(CAST(v AS SMALLINT), 0.5) AS d, median(w) AS n"
    filtered = "WHERE v < 50 AND v <> 11"

    def run(query):
        return pa.table(session.sql(query, tables={"t": t}).collect()).to_pydict()

    assert run(f"SELECT {aggregates} FROM t") == {"m": [2.5], "d": [-2], "n": [7]}
    assert run(f"SELECT {aggregates} FROM t {filtered}") == {"m": [-3], "d": [-4], "n": [2]}
    assert run(f"SELECT g, {aggregates} FROM t {filtered} GROUP BY g ORDER BY g") == {
        "g": [0, 1], "m": [-14.5, 2.5], "d": [-25, -2], "n": [None, 2]}


def test_median_and_ordered_text_across_partial_batches(session):
    # Two long batches with an all-null batch between them, then a short tail.
    a, b, c = (letter * 80 for letter in "abc")
    strings = pa.chunked_array([[a] * 1000, [None] * 1000, [c] * 1000, [b]], type=pa.string())
    session.register("strings", pa.table({"i": range(len(strings)), "s": strings}))
    result = session.sql("""SELECT median(s) AS m, string_agg(s, '' ORDER BY i DESC) AS joined,
                                   median(i) AS n FROM strings WHERE i <> 1""").collect()
    assert pa.table(result).to_pydict() == {
        "m": [b], "joined": [b + c * 1000 + a * 999], "n": [1500.5]}


@pytest.mark.parametrize("contiguous,limit", [(True, "384 KiB"), (False, "1 MiB")])
def test_median_of_a_slice_with_little_memory(session, contiguous, limit):
    # The values occupy 625 KiB. Allow selection scratch and, for reordered slices, one copy.
    values = pa.array(range(80004), pa.int64())
    part = values.slice(1, 80002)
    chunks = part if contiguous else pa.chunked_array([part.slice(40001), part.slice(0, 40001)])
    session.register("parts", pa.table({"v": chunks}))
    query = session.sql("SELECT median(v) AS m, quantile_disc(v, 1) AS top, count(*) AS n FROM parts")
    result = query.collect(memory_limit=limit, profile=True)
    assert pa.table(result).to_pydict() == {"m": [40001.5], "top": [80002], "n": [80002]}
    rows = {op["name"]: (op["rows_in"], op["rows_out"]) for op in result.profile.operators}
    assert rows["TableScan"] == (80002, 80002)
    assert rows["GroupBy"] == (80002, 1)
    assert values.equals(pa.array(range(80004), pa.int64()))


def test_a_fraction_selects_by_its_decimal_value(session):
    """0.55 of 100 values is 55 of them, although 0.55 * 100 is above 55 in floating point."""
    values = pa.table({"v": pa.array(range(1, 101), pa.int64())})
    result = pa.table(session.sql("SELECT quantile_disc(v, 0.55) AS a, quantile_disc(v, CAST(0.55 AS DOUBLE)) AS b, "
                                  "quantile_disc(v, 0.551) AS c, quantile_disc(v, 0.550000000000000001) AS d, "
                                  "quantile_disc(v, 0.55000000000000000000000000001) AS g, "
                                  "quantile_disc(v, 0.55000000000000000000000000) AS e, "
                                  "quantile_disc(v, 0.549999999999999999) AS f FROM v", tables={"v": values}).collect())
    assert result.to_pydict() == {"a": [55], "b": [55], "c": [56], "d": [56], "g": [56], "e": [55], "f": [55]}


@pytest.mark.parametrize("fraction", [
    "0.5", "0.3", "0.123456789012345678", "0.5000000000000000001", "0.99999999999999999999999999999999999999",
    "0.00000000000000000000000000000000000001", "0.33333333333333333333333333333333333333", "0.7071067811865475244008443621048490392",
])
def test_every_digit_of_a_fraction_counts(session, fraction):
    top = 10**38 - 1
    values = [-top, -(10**37) * 3 + 7, -5, 11, 10**30 + 1, top]
    t = pa.table({"m": pa.array([Decimal(v) for v in values], pa.decimal128(38, 0)), "x": [float(v) for v in range(6)]})
    result = pa.table(session.sql(f"SELECT quantile_cont(m, {fraction}) AS c, quantile_disc(m, {fraction}) AS d, "
                                  f"percentile_cont({fraction}) WITHIN GROUP (ORDER BY m DESC) AS r FROM t",
                                  tables={"t": t}).collect())

    def between(ordered):
        place = Fraction(fraction) * 5
        low = math.floor(place)
        return math.trunc(ordered[low] + (place - low) * (ordered[min(low + 1, 5)] - ordered[low]))
    assert result.to_pydict() == {"c": [Decimal(between(values))], "r": [Decimal(between(values[::-1]))],
                                  "d": [Decimal(values[math.ceil(Fraction(fraction) * 6) - 1])]}


def test_a_small_float_keeps_its_digits():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [0.0, 1e20]}))
        x = qe.col("x")
        result = pa.table(query.select(x.quantile_cont(1e-19).alias("a"), x.quantile_cont(1 / 3000).alias("b"),
                                       x.quantile_disc(1e-30).alias("c"), x.quantile_cont(1e-300).alias("d")).collect())
    assert result.to_pydict() == {"a": [pytest.approx(10.0)], "b": [pytest.approx(1e20 / 3000)], "c": [0.0], "d": [0.0]}


def test_a_small_weight_of_a_large_value_counts():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"x": [-1e20, 0.0]}))
        result = pa.table(session.sql("SELECT quantile_cont(x, 0.99999999999999999) AS a, "
                                      "quantile_cont(x, 0.9999999999999999) AS b, "
                                      "quantile_cont(x, -0.00000000000000001) AS c FROM t").collect())
        # The rounded weights add up to more than one here.
        top = 1.7976931348623157e308
        session.register("same", pa.table({"x": [1.0, 1.0], "y": [top, top]}))
        same = pa.table(session.sql("SELECT quantile_cont(x, 0.0000000000000029) AS a, "
                                    "quantile_cont(y, 0.0000000000000029) AS b FROM same").collect())
    assert result.to_pydict() == {"a": [pytest.approx(-1e3)], "b": [pytest.approx(-1e4)], "c": [pytest.approx(-1e3)]}
    assert same.to_pydict() == {"a": [1.0], "b": [top]}


def test_decimal_and_time_interpolation_is_exact(session):
    """DuckDB returns 2.7 for the first: it computes 0.3 * 6 as 1.7999999999999998 and drops the rest."""
    t = pa.table({"m": pa.array([Decimal(n) for n in range(1, 8)], pa.decimal128(38, 1)),
                  "w": pa.array([Decimal(10**37 * n) for n in range(-3, 4)], pa.decimal128(38, 0)),
                  "s": pa.array([datetime(2024, 1, 1, 0, 0, n) for n in range(7)], pa.timestamp("s"))})
    result = pa.table(session.sql("SELECT quantile_cont(m, 0.3) AS a, quantile_cont(m, 0.99) AS b, "
                                  "quantile_cont(w, 0.75) AS c, median(s) AS d, quantile_cont(s, 0.6) AS e FROM t",
                                  tables={"t": t}).collect())
    assert result.to_pydict() == {"a": [Decimal("2.8")], "b": [Decimal("6.9")], "c": [Decimal(15 * 10**36)],
                                  "d": [datetime(2024, 1, 1, 0, 0, 3)], "e": [datetime(2024, 1, 1, 0, 0, 3)]}


@pytest.mark.parametrize("call, error", [
    ("quantile_cont(i, 1.5)", ValueError),
    ("quantile_cont(i, -1.01)", ValueError),
    ("quantile_cont(i, NULL)", ValueError),
    ("quantile_cont(i, CAST('18446744073709551615' AS UBIGINT))", ValueError),
    ("percentile_cont(-0.3) WITHIN GROUP (ORDER BY i)", ValueError),
    ("quantile_disc(i, 0.3 ORDER BY i DESC)", NotImplementedError),
    ("median(i ORDER BY i DESC)", NotImplementedError),
    ("quantile_cont(i)", ValueError),
    ("median(i, 0.5)", ValueError),
    ("quantile_cont(i, 'half')", TypeError),
    ("percentile_cont(0.5)", ValueError),
    ("percentile_cont(0.5) WITHIN GROUP (ORDER BY i, x)", ValueError),
    ("sum(i) WITHIN GROUP (ORDER BY i)", NotImplementedError),
    ("median(max(i))", ValueError),
])
def test_invalid_quantiles_are_rejected(session, call, error):
    with pytest.raises(error):
        session.sql(f"SELECT {call} FROM t")


@pytest.mark.parametrize("fraction", ["i", "0.1 * i", "(SELECT 0.5)", "abs((SELECT 0.5))"])
def test_a_fraction_that_varies_is_rejected(session, fraction):
    for call in (f"quantile_cont(x, {fraction})", f"percentile_disc({fraction}) WITHIN GROUP (ORDER BY x)"):
        with pytest.raises(ValueError, match="must be a constant"):
            session.sql(f"SELECT {call} FROM t")


def test_values_at_the_ends_of_their_types():
    top = 10**38 - 1
    t = pa.table({"m": pa.array([Decimal(-top), Decimal(top)], pa.decimal128(38, 0)),
                  "d": pa.array([2**31 - 1, 2**31 - 2], pa.int32()).cast(pa.date32())})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        result = pa.table(session.sql("SELECT quantile_cont(m, 0.9) AS a, percentile_cont(0.9) WITHIN GROUP (ORDER BY m DESC) "
                                      "AS b, median(m) AS c FROM t").collect())
        # A tenth of the distance from one end: 10**38 - 1 - (2 * 10**38 - 2) / 10, toward zero.
        assert result.to_pydict() == {"a": [Decimal(8 * 10**37 - 1)], "b": [Decimal(-(8 * 10**37 - 1))], "c": [Decimal(0)]}
        assert pa.table(session.sql("SELECT quantile_disc(d, 0) AS d FROM t").collect())["d"].cast(pa.int32()).to_pylist() == [2**31 - 2]
        with pytest.raises(ValueError, match="out of range"):
            session.sql("SELECT median(d) FROM t").collect()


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
