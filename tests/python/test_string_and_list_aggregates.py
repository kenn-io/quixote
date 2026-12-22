"""string_agg and list through SQL and Python, compared with DuckDB and written results."""
from datetime import date
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

# Group 3 holds only nulls and the null group has one row. `id` orders rows fully, `k` has ties and nulls.
ROWS = pa.table({
    "id": pa.array(range(12), pa.int64()),
    "g": pa.array([1, 1, 1, 1, 1, 2, 2, 2, 3, 3, None, 2], pa.int32()),
    "k": pa.array([2, None, 1, 2, None, 5, 5, -1, 0, 1, 1, None], pa.int16()),
    "s": ["b", "", None, "é,é", "b", "x", "a", "x", None, None, "solo", "a\x00b"],
    "v": pa.array([3, None, 1, 3, 2, 9, 8, None, None, None, 7, 9], pa.int32()),
    "f": pa.array([0.5, float("nan"), None, -0.0, float("inf"), 0.0, 1.0, 0.0, None, None, 2.0, -1.0]),
    "m": pa.array([Decimal(n) / 100 if n is not None else None
                   for n in [150, 20, None, -5, 150, 1, 2, 3, None, None, 4, 5]], pa.decimal128(25, 2)),
    "d": pa.array([date(2024, 1, 1 + n) if n else None for n in [3, 1, 2, 0, 4, 9, 8, 7, 0, 0, 6, 5]]),
    "b": [True, False, None, True, False, True, None, False, None, None, True, False],
    "n": pa.array([[1, 2], [], None, [None], [3], [4], [5, 6], None, None, None, [7], [8]], pa.list_(pa.int64())),
})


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


def check(session, duck, query):
    actual = pa.table(session.sql(query).collect())
    rows = list(zip(*actual.to_pydict().values()))
    assert repr(rows) == repr(duck.execute(query).fetchall()), query
    return actual


@pytest.mark.parametrize("order", [
    "id", "id DESC", "k, id", "k DESC, id DESC", "k NULLS FIRST, id", "k DESC NULLS FIRST, id", "s, id", "s DESC, id",
    "f, id", "f DESC NULLS FIRST, id", "m DESC, id", "d, id", "b, id DESC", "id % 3, k, id",
])
def test_ordered_aggregates_match_duckdb(session, duck, order):
    check(session, duck, f"""SELECT g, string_agg(s, '|' ORDER BY {order}) AS a, string_agg(s ORDER BY {order}) AS b,
        list(v ORDER BY {order}) AS c, array_agg(s ORDER BY {order}) AS e, list(id ORDER BY {order}) AS i
        FROM t GROUP BY g ORDER BY g""")


@pytest.mark.parametrize("column", ["id", "k", "s", "v", "m", "d", "b", "n"])
def test_lists_of_every_type_match_duckdb(session, duck, column):
    result = check(session, duck, f"SELECT g, list({column} ORDER BY id) AS l FROM t GROUP BY g ORDER BY g")
    assert result.schema.field("l").type.value_type == ROWS.schema.field(column).type


def test_distinct_filter_and_neighbors_match_duckdb(session, duck):
    check(session, duck, """SELECT g, string_agg(DISTINCT s, '+' ORDER BY s) AS a, string_agg(DISTINCT s, '+' ORDER BY s DESC) AS b,
        list(DISTINCT v ORDER BY v NULLS FIRST) AS c, string_agg(s, ',' ORDER BY id) FILTER (WHERE id % 2 = 0) AS d,
        list(v ORDER BY id) FILTER (WHERE v IS NULL OR v > 2) AS e, count(*) AS n, sum(v) AS s, median(v) AS m,
        count(DISTINCT s) AS u, max(s) AS hi FROM t GROUP BY g ORDER BY g""")
    # Values other than strings convert, and two aggregates of one operand can order it differently.
    check(session, duck, """SELECT string_agg(v, ' ' ORDER BY id) AS a, group_concat(d, ' ' ORDER BY id DESC) AS b,
        listagg(CAST(id AS VARCHAR) || s, '' ORDER BY id) AS c, string_agg('x', '') AS d,
        string_agg(s, '' ORDER BY id) AS e, string_agg(s, '' ORDER BY id DESC) AS f,
        string_agg(s, ',' || ' ' ORDER BY id) AS i, string_agg(s, chr(10) ORDER BY id) AS j FROM t""")


def test_a_row_the_filter_excludes_cannot_fail(session):
    """As for sum(). DuckDB converts every row first and raises an error."""
    t = pa.table({"id": [1, 2, 3], "s": ["1", "x", "20"], "n": pa.array([[1], None, [3]], pa.list_(pa.int64()))})
    result = pa.table(session.sql("""SELECT list(CAST(s AS INTEGER) ORDER BY id) FILTER (WHERE s <> 'x') AS a,
        string_agg(s, ',' ORDER BY CAST(s AS INTEGER) DESC) FILTER (WHERE s <> 'x') AS b,
        list(n ORDER BY id) FILTER (WHERE id <> 1) AS c FROM t""", tables={"t": t}).collect())
    assert result.to_pydict() == {"a": [[1, 20]], "b": ["20,1"], "c": [[None, [3]]]}
    for call in ("list(CAST(s AS INTEGER)) FILTER (WHERE s <> 'a')", "list(id) FILTER (WHERE CAST(s AS INTEGER) > 0)"):
        with pytest.raises(ValueError):
            session.sql(f"SELECT {call} FROM t", tables={"t": t}).collect()


def test_strings_within_a_group(session):
    """The standard's spelling, which DuckDB does not take for these."""
    result = pa.table(session.sql("SELECT listagg(s, '/') WITHIN GROUP (ORDER BY id DESC) AS a, string_agg(s) "
                                  "WITHIN GROUP (ORDER BY k NULLS FIRST, id DESC) AS b FROM t WHERE g = 1").collect())
    assert result.to_pydict() == {"a": ["b/é,é//b"], "b": ["b,,é,é,b"]}


def test_repeated_values_keep_their_first_place(session):
    """DuckDB requires the ordering expression to be the distinct value itself."""
    result = pa.table(session.sql("SELECT string_agg(DISTINCT s, '|' ORDER BY id) AS a, "
                                  "list(DISTINCT f ORDER BY id DESC) AS b FROM t WHERE g <> 3").collect())
    assert result["a"].to_pylist() == ["b||é,é|x|a|a\x00b"]
    assert repr(result["b"].to_pylist()) == "[[-1.0, 0.0, 1.0, inf, None, nan, 0.5]]"


def test_empty_and_null_groups(session, duck):
    for query in [
        "SELECT string_agg(s, ',') AS a, list(v) AS b FROM t WHERE false",
        "SELECT g, string_agg(s, ',') AS a, list(v) AS b FROM t WHERE false GROUP BY g",
        "SELECT g, string_agg(s, ',') AS a, list(v) AS b FROM t WHERE g = 3 GROUP BY g",
        "SELECT list(v) FILTER (WHERE false) AS a, string_agg(s, ',') FILTER (WHERE NULL) AS b FROM t",
        "SELECT string_agg(NULL, ',') AS a, list(NULL) AS b FROM t WHERE id < 2",
    ]:
        check(session, duck, query)


def test_ordered_aggregates_in_other_clauses_match_duckdb(session, duck):
    for query in [
        "SELECT g FROM t GROUP BY g HAVING string_agg(s, '' ORDER BY id) > 'a' ORDER BY string_agg(s, '' ORDER BY id)",
        "SELECT g, b, string_agg(s, ',' ORDER BY id) AS a FROM t GROUP BY ROLLUP (g, b) ORDER BY g, b, a",
        "SELECT id, (SELECT string_agg(o.s, ',' ORDER BY o.id) FROM t o WHERE o.g = t.g) AS a FROM t ORDER BY id",
        "SELECT string_agg(a, ';' ORDER BY g) AS c FROM (SELECT g, string_agg(s, ',' ORDER BY id) AS a FROM t GROUP BY g) q",
        "SELECT g, list(v ORDER BY id)[1] AS first FROM t GROUP BY g ORDER BY g",
        # An order that cannot change the result is checked and dropped.
        "SELECT g, sum(v ORDER BY id) AS a, max(s ORDER BY k) AS b, count(*) AS n FROM t GROUP BY g ORDER BY g",
        "SELECT sum(m ORDER BY k) AS a, avg(v ORDER BY k) AS b, min(f ORDER BY id) AS c, count(f ORDER BY id) AS n FROM t",
    ]:
        check(session, duck, query)


@pytest.mark.parametrize("call, error", [
    ("string_agg(s, s)", ValueError),
    ("string_agg(s, 1)", ValueError),
    ("string_agg(s, NULL)", ValueError),
    ("string_agg(s, (SELECT ','))", ValueError),
    # Only an aggregate orders its arguments.
    ("concat(s ORDER BY s)", ValueError),
    ("GREATEST(v ORDER BY id)", ValueError),
    ("lag(v ORDER BY 2) OVER (ORDER BY id)", NotImplementedError),
    ("lead(v, 1 ORDER BY 99) OVER (ORDER BY id)", NotImplementedError),
    ("sum(v ORDER BY id) OVER ()", NotImplementedError),
    ("string_agg()", ValueError),
    ("list(v, 1)", ValueError),
    ("string_agg(s, ',' ORDER BY absent)", ValueError),
    ("string_agg(s, ',' ORDER BY max(id))", ValueError),
    ("sum(v ORDER BY absent)", ValueError),
    ("string_agg(s, ',' ORDER BY id) WITHIN GROUP (ORDER BY id)", ValueError),
    ("string_agg(s, ',' ORDER BY n)", TypeError),
    ("list(DISTINCT n)", TypeError),
    ("any_value(v ORDER BY id)", NotImplementedError),
    # Adding these in another order can round or overflow differently.
    ("sum(f ORDER BY id)", NotImplementedError),
    ("avg(DISTINCT f ORDER BY f DESC)", NotImplementedError),
    ("stddev(v ORDER BY id)", NotImplementedError),
    ("var_pop(f ORDER BY id)", NotImplementedError),
])
def test_invalid_ordered_aggregates_are_rejected(session, call, error):
    with pytest.raises(error):
        session.sql(f"SELECT {call} FROM t")


def test_grouping_takes_no_order(session):
    with pytest.raises(ValueError):
        session.sql("SELECT grouping(g ORDER BY g) FROM t GROUP BY ROLLUP (g)")


def test_bound_parameter_as_the_separator():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"s": ["a", "b", "c"]}))
        cur.execute("SELECT string_agg(s, ? ORDER BY s) FROM t", parameters=("; ",))
        assert cur.fetchall() == [("a; b; c",)]


@pytest.mark.parametrize("call", ["string_agg(s, ',')", "listagg(s)", "list(v)", "array_agg(v)", "median(v)",
                                  "quantile_cont(v, 0.5)", "quantile(v, 0.5)", "median(DISTINCT v)"])
def test_collected_aggregates_are_no_window_functions(session, call):
    for over in ("()", "(ORDER BY id)", "(ORDER BY id ROWS 1 PRECEDING)"):
        with pytest.raises(NotImplementedError):
            session.sql(f"SELECT {call} OVER {over} FROM t")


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
        for aggregate in (s.string_agg(), s.list_agg(), s.median(), s.quantile_disc(0.1)):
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
