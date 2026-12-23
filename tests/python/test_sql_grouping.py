"""SQL grouping forms and aggregates compared against DuckDB."""
from decimal import Decimal
import math
import re
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_group_by_all_matches_duckdb():
    import duckdb
    sales = pa.table({
        "region": pa.array(["east", "east", "west", None, None], pa.string()),
        "rep": pa.array(["ann", "ann", "bob", "ann", "ann"], pa.string()),
        "amt": pa.array([10, 20, 30, 5, None], pa.int64()),
    })
    tall = pa.table({"all": pa.array([1, 1, 2], pa.int64()), "v": pa.array([10, 20, 30], pa.int64())})
    queries = [
        "SELECT region, rep, count(*) AS n FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST, 2 NULLS LAST",
        "SELECT upper(region) AS r, sum(amt) AS s FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST",
        "SELECT 1 AS k, region, sum(amt) AS s FROM sales GROUP BY ALL ORDER BY 2 NULLS LAST",
        "SELECT region, rep FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST, 2 NULLS LAST",
        "SELECT count(*) AS n, sum(amt) AS s FROM sales GROUP BY ALL",
        "SELECT region, sum(amt) + 1 AS s1 FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST",
        "SELECT region, sum(amt) AS s FROM sales GROUP BY ALL HAVING sum(amt) >= 30 ORDER BY 1 NULLS LAST",
        "SELECT region, region AS r2, count(*) AS n FROM sales GROUP BY ALL HAVING region IS NOT NULL ORDER BY 1",
        "SELECT * FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST",
        "SELECT *, region AS dup_r FROM sales GROUP BY ALL HAVING region = 'east' ORDER BY 1, 2, 3",
        "SELECT region, count(*) OVER () AS total_groups FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST",
        "SELECT region, (SELECT max(amt) FROM sales) AS m, count(*) AS n FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST",
        "SELECT (SELECT max(amt) FROM sales) AS m, count(*) AS n FROM sales WHERE false GROUP BY ALL",
        "SELECT region, (SELECT count(*) FROM sales s2 WHERE s2.region = sales.region) AS same_r, count(*) AS n "
        "FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST",
        "SELECT DISTINCT region, count(*) AS n FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST",
        "SELECT a.region, b.rep, count(*) AS n FROM sales a JOIN sales b ON a.region = b.region "
        "GROUP BY ALL ORDER BY 1 NULLS LAST, 2 NULLS LAST",
        # Empty input and constant-only lists
        "SELECT count(*) AS n FROM sales WHERE false GROUP BY ALL",
        "SELECT region, count(*) AS n FROM sales WHERE false GROUP BY ALL",
        "SELECT 1 AS k, count(*) AS n FROM sales WHERE false GROUP BY ALL",
        "SELECT 1 AS k, region, count(*) AS n FROM sales WHERE false GROUP BY ALL",
        "SELECT NULL AS k, count(*) AS n FROM sales WHERE false GROUP BY ALL",
        "SELECT 1 + 2 AS c FROM sales GROUP BY ALL",
        "SELECT 1 + 2 AS c FROM sales WHERE false GROUP BY ALL",
        "SELECT 1 AS a, 2 AS b FROM sales WHERE false GROUP BY ALL HAVING count(*) = 0",
        "SELECT 1 AS a, count(*) AS n GROUP BY ALL",
        # Column literally named "all": unquoted ALL is the keyword, quoted "all" is the column.
        'SELECT "all", sum(v) AS s FROM tall GROUP BY ALL ORDER BY 1',
        'SELECT "all", sum(v) AS s FROM tall GROUP BY "all" ORDER BY 1',
        # Inside a CTE / subquery
        "WITH g AS (SELECT region, count(*) AS n FROM sales GROUP BY ALL) "
        "SELECT region, n FROM g ORDER BY 1 NULLS LAST",
    ]
    # Exact schema + row equivalence against explicit GROUP BY in Quixote.
    explicit_pairs = [
        (
            "SELECT region, rep, count(*) AS n, sum(amt) AS s FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST, 2 NULLS LAST",
            "SELECT region, rep, count(*) AS n, sum(amt) AS s FROM sales GROUP BY region, rep ORDER BY 1 NULLS LAST, 2 NULLS LAST",
        ),
        (
            "SELECT upper(region) AS r, sum(amt) AS s FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST",
            "SELECT upper(region) AS r, sum(amt) AS s FROM sales GROUP BY upper(region) ORDER BY 1 NULLS LAST",
        ),
        (
            "SELECT 1 AS k, count(*) AS n FROM sales WHERE false GROUP BY ALL",
            "SELECT 1 AS k, count(*) AS n FROM sales WHERE false",
        ),
        (
            "SELECT region, region AS r2, count(*) AS n FROM sales GROUP BY ALL HAVING region IS NOT NULL ORDER BY 1",
            "SELECT region, region AS r2, count(*) AS n FROM sales GROUP BY region HAVING region IS NOT NULL ORDER BY 1",
        ),
        (
            "SELECT region, region || CAST(count(*) AS VARCHAR) AS s FROM sales GROUP BY ALL ORDER BY 1 NULLS LAST",
            "SELECT region, region || CAST(count(*) AS VARCHAR) AS s FROM sales GROUP BY region ORDER BY 1 NULLS LAST",
        ),
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, tbl in [("sales", sales), ("tall", tall)]:
            db.register(name, tbl)
            session.register(name, tbl)
        for sql in queries:
            got = pa.table(session.sql(sql).collect()).to_pylist()
            want = db.sql(sql).to_arrow_table().to_pylist()
            assert got == want, sql
        for all_sql, explicit_sql in explicit_pairs:
            got = pa.table(session.sql(all_sql).collect())
            want = pa.table(session.sql(explicit_sql).collect())
            assert got.schema == want.schema, all_sql
            assert got.to_pylist() == want.to_pylist(), all_sql
        # Error cases
        with pytest.raises(ValueError, match="cannot be combined"):
            session.sql("SELECT region, rep, count(*) FROM sales GROUP BY ALL, rep").collect()
        with pytest.raises(ValueError, match="cannot be combined"):
            session.sql("SELECT region, rep, count(*) FROM sales GROUP BY rep, ALL").collect()
        with pytest.raises(ValueError, match="cannot be combined"):
            session.sql('SELECT "all", sum(v) FROM tall GROUP BY "all", ALL').collect()
        with pytest.raises(ValueError, match="GROUP BY"):
            session.sql("SELECT region || CAST(count(*) AS VARCHAR) FROM sales GROUP BY ALL").collect()
        with pytest.raises(ValueError, match="window"):
            session.sql("SELECT region, row_number() OVER (ORDER BY region) FROM sales GROUP BY ALL").collect()
        with pytest.raises(ValueError, match="window"):
            session.sql("SELECT region, sum(amt) OVER () FROM sales GROUP BY ALL").collect()


def test_bool_and_bool_or_matches_duckdb():
    import duckdb
    table = pa.table({
        "k": pa.array([1, 1, 2, 2, 3, 3, 4, 4, 5, 5, None, None], pa.int64()),
        "b": pa.array([True, True, True, False, None, None, False, None, True, None, True, False], pa.bool_()),
        "x": pa.array([1, 2, 1, 1, 1, 2, 1, 2, 1, 1, 1, 2], pa.int64()),
        "s": pa.array(["true"] * 12, pa.string()),
    })
    non_null = pa.table({
        "k": pa.array([1, 1, 2], pa.int64()),
        "b": pa.array([True, True, False], pa.bool_()),
    }, schema=pa.schema([pa.field("k", pa.int64()), pa.field("b", pa.bool_(), nullable=False)]))
    ordered = pa.table({
        "k": pa.array([1, 1, 2, 2], pa.int64()),
        "x": pa.array([1, 2, 1, 2], pa.int64()),
        "b": pa.array([True, None, False, True], pa.bool_()),
    })
    outer = pa.table({"k": pa.array([1, 3, 99], pa.int64())})
    queries = [
        # Scalar reductions: mixed, all true+null, all false+null, all null, empty input
        "SELECT bool_and(b) AS ba, bool_or(b) AS bo FROM t",
        "SELECT bool_and(b) AS ba, bool_or(b) AS bo FROM t WHERE k = 1",
        "SELECT bool_and(b) AS ba, bool_or(b) AS bo FROM t WHERE k = 3",
        "SELECT bool_and(b) AS ba, bool_or(b) AS bo FROM t WHERE k = 4",
        "SELECT bool_and(b) AS ba, bool_or(b) AS bo FROM t WHERE k = 5",
        "SELECT bool_and(b) AS ba, bool_or(b) AS bo FROM t WHERE false",
        "SELECT bool_and(b) AS ba, bool_or(b) AS bo FROM nn WHERE false",
        "SELECT bool_and(NULL) AS ba, bool_or(NULL) AS bo",
        "SELECT bool_and('true') AS ba, bool_or('false') AS bo",
        # Grouped (includes all-null group k=3, null key, all-true, all-false, mixed)
        "SELECT k, bool_and(b) AS ba, bool_or(b) AS bo FROM t GROUP BY k ORDER BY k NULLS LAST",
        "SELECT k, bool_and(b) AS ba, bool_or(b) AS bo FROM t WHERE false GROUP BY k",
        # Expressions, FILTER, DISTINCT, HAVING, alongside COUNT(DISTINCT)
        "SELECT k, bool_and(x > 0) AS ba, bool_or(x = 2) AS bo FROM t GROUP BY k ORDER BY k NULLS LAST",
        "SELECT k, bool_and(b) FILTER (WHERE x = 1) AS ba, bool_or(b) FILTER (WHERE x = 2) AS bo "
        "FROM t GROUP BY k ORDER BY k NULLS LAST",
        "SELECT k, bool_and(DISTINCT b) AS ba, bool_or(DISTINCT b) AS bo FROM t GROUP BY k ORDER BY k NULLS LAST",
        "SELECT k, bool_and(b) AS ba FROM t GROUP BY k HAVING bool_or(b) ORDER BY k NULLS LAST",
        "SELECT k, count(DISTINCT x) AS nx, bool_and(b) AS ba, bool_or(b) AS bo "
        "FROM t GROUP BY k ORDER BY k NULLS LAST",
        # Correlated scalar subquery (including absent outer key k=99, all-null group k=3, and strict comparison)
        "SELECT o.k, (SELECT bool_and(t.b) FROM t WHERE t.k = o.k) AS ba, "
        "(SELECT bool_or(t.b) FROM t WHERE t.k = o.k) AS bo FROM o ORDER BY o.k",
        "SELECT o.k FROM o WHERE true = (SELECT bool_or(t.b) FROM t WHERE t.k = o.k) ORDER BY o.k",
        # Window form (partitioned, ordered with unique keys, ordered with tied keys, NULL/literal coercion)
        "SELECT k, x, bool_and(b) OVER (PARTITION BY k) AS ba, bool_or(b) OVER (PARTITION BY k) AS bo "
        "FROM t ORDER BY k NULLS LAST, x, b NULLS LAST",
        "SELECT k, b, bool_and(b) OVER (ORDER BY k, x) AS ba, bool_or(b) OVER (ORDER BY k, x) AS bo "
        "FROM ord ORDER BY k, x",
        "SELECT k, x, bool_and(b) OVER (ORDER BY k) AS ba, bool_or(b) OVER (ORDER BY k) AS bo "
        "FROM ord ORDER BY k, x",
        "SELECT k, bool_and(NULL) OVER () AS ba, bool_or('false') OVER () AS bo, bool_and('true') OVER () AS bt "
        "FROM ord ORDER BY k, x",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, tbl in [("t", table), ("nn", non_null), ("ord", ordered), ("o", outer)]:
            db.register(name, tbl)
            session.register(name, tbl)
        for sql in queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql
        # Non-boolean inputs fail with TypeError; wrong arity fails with ValueError.
        for bad in [
            "SELECT bool_and(1)",
            "SELECT bool_or(1)",
            "SELECT bool_and(s) FROM t",
            "SELECT bool_or(s) FROM t",
            "SELECT bool_and(x) OVER () FROM t",
            "SELECT bool_or(x) OVER () FROM t",
        ]:
            with pytest.raises(TypeError, match="boolean"):
                session.sql(bad).collect()
        with pytest.raises(ValueError, match="1 argument"):
            session.sql("SELECT bool_and(b, b) FROM t").collect()


@pytest.mark.parametrize("dtype,low,high,mean", [
    (pa.int8(), -128, 127, -0.5),
    (pa.uint8(), 0, 255, 127.5),
    (pa.int16(), -32768, 32767, -0.5),
    (pa.uint16(), 0, 65535, 32767.5),
    (pa.int32(), -(2**31), 2**31 - 1, -0.5),
    (pa.uint32(), 0, 2**32 - 1, 2147483647.5),
    (pa.int64(), -(2**63), 2**63 - 1, -0.5),
    (pa.uint64(), 0, 2**64 - 1, 2.0**63),
    (pa.decimal128(20, 2), Decimal("-1.25"), Decimal("0.75"), -0.25),
])
def test_avg_extremes_across_batches(dtype, low, high, mean):
    values = pa.chunked_array([[high, None, None, high], [low, high, None, None]], type=dtype)
    table = pa.table({"k": [1, 1, 2, 3, 1, 3, 2, 3], "v": values})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        for avg in ("avg(v)", "avg(DISTINCT v)"):
            result = pa.table(session.sql(f"SELECT {avg} FROM t WHERE k = 1").collect())
            assert result.column(0).type == pa.float64()
            assert result.column(0).to_pylist() == [mean]
            groups = pa.table(session.sql(f"SELECT k, {avg} FROM t GROUP BY k ORDER BY k").collect())
            assert groups.column(1).to_pylist() == [mean, None, float(high)]
        assert pa.table(session.sql("SELECT avg(v) FROM t WHERE k = 3").collect()).column(0).to_pylist() == [float(high)]
        assert pa.table(session.sql("SELECT avg(v) FROM t WHERE false").collect()).column(0).to_pylist() == [None]


@pytest.mark.parametrize("query, error, message", [
    # A function that does not exist is the first problem, whatever its arguments are.
    ("SELECT g, nosuch(v) FROM t GROUP BY g", NotImplementedError, "column 11: unknown SQL function: nosuch"),
    ("SELECT g, 1 + abs(nosuch(v)) FROM t GROUP BY g", NotImplementedError, "column 19: unknown SQL function: nosuch"),
    ("SELECT g, nosuch(abs(v)) FROM t GROUP BY g", NotImplementedError, "column 11: unknown SQL function: nosuch"),
    ("SELECT g FROM t GROUP BY g HAVING nosuch(DISTINCT v) > 1", NotImplementedError, "unknown SQL function: nosuch"),
    ("SELECT g, nosuch(v) FILTER (WHERE v > 1) FROM t GROUP BY g", NotImplementedError, "unknown SQL function: nosuch"),
    ("SELECT nosuch(v) FILTER (WHERE v > 1) FROM t", NotImplementedError, "unknown SQL function: nosuch"),
    ("SELECT g, nosuch(v) OVER () FROM t GROUP BY g", NotImplementedError, "unsupported window function: nosuch"),
    ("SELECT nosuch(v), count(*) FROM t", NotImplementedError, "unknown SQL function: nosuch"),
    # With one that does, the missing group key is.
    ("SELECT g, abs(v) FROM t GROUP BY g", ValueError, "column 15: column 'v' must appear in the GROUP BY"),
    ("SELECT g, upper(v) FROM t GROUP BY g", ValueError, "column 'v' must appear in the GROUP BY"),
    ("SELECT g, abs(nocolumn) FROM t GROUP BY g", ValueError, "unknown column: nocolumn"),
    ("SELECT abs(v) FILTER (WHERE v > 1) FROM t", ValueError, "FILTER is only valid on aggregate functions"),
])
def test_an_unknown_function_is_named_before_a_missing_group_key(query, error, message):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"g": [1, 1, 2], "v": [1.0, 2.0, None]}))
        with pytest.raises(error, match=re.escape(message)):
            session.sql(query)


def test_sum_avg_distinct_matches_duckdb():
    import duckdb
    table = pa.table({
        "k": pa.array([1, 1, 1, 1, 2, 2, 3, 3, None, None], pa.int64()),
        "x": pa.array([10, 10, 20, None, None, None, 5, 5, 3, 3], pa.int64()),
        "y": pa.array([1, 2, 2, 3, 4, 4, None, 6, 1, 2], pa.int64()),
        "f": pa.array([-0.0, 0.0, 1.0, 1.0, None, None, float("nan"), float("nan"), 4.0, 4.0], pa.float64()),
        "d": pa.array(
            [Decimal("1.25"), Decimal("1.25"), Decimal("2.50"), None, None, None,
             Decimal("3.00"), Decimal("3.00"), Decimal("0.50"), Decimal("0.50")],
            pa.decimal128(10, 2),
        ),
        "s": pa.array(["a"] * 10, pa.string()),
        "b": pa.array([True] * 10, pa.bool_()),
    })
    outer = pa.table({"k": pa.array([1, 2, 99], pa.int64())})
    # Values compared against DuckDB (types compared separately below because Quixote SUM(int) is int64).
    queries = [
        # unique_tuples path (distinct aggs over one column)
        "SELECT sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, count(DISTINCT x) AS cx FROM t",
        "SELECT k, sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, count(DISTINCT x) AS cx "
        "FROM t GROUP BY k ORDER BY k NULLS LAST",
        # Empty input and all-null inputs
        "SELECT sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax FROM t WHERE false",
        "SELECT k, sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax FROM t WHERE false GROUP BY k",
        "SELECT sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax FROM t WHERE k = 2",
        "SELECT sum(DISTINCT NULL) AS sx, avg(DISTINCT NULL) AS ax",
        # One distinct column beside non-distinct aggregates
        "SELECT sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, sum(y) AS sy, avg(y) AS ay, count(*) AS n FROM t",
        "SELECT k, sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, sum(y) AS sy, avg(y) AS ay, "
        "min(y) AS mny, max(y) AS mxy, count(*) AS n FROM t GROUP BY k ORDER BY k NULLS LAST",
        "SELECT sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, count(*) AS n FROM t WHERE false",
        # Same column distinct and non-distinct together
        "SELECT k, sum(DISTINCT x) AS sdx, sum(x) AS sx, avg(DISTINCT x) AS adx, avg(x) AS ax "
        "FROM t GROUP BY k ORDER BY k NULLS LAST",
        # Two distinct operands, each with sum, avg and count, beside a non-distinct aggregate
        "SELECT sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, count(DISTINCT x) AS cx, "
        "sum(DISTINCT y) AS sy, avg(DISTINCT y) AS ay, count(DISTINCT y) AS cy, count(*) AS n FROM t",
        "SELECT k, sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, count(DISTINCT x) AS cx, "
        "sum(DISTINCT y) AS sy, avg(DISTINCT y) AS ay, count(DISTINCT y) AS cy, count(*) AS n "
        "FROM t GROUP BY k ORDER BY k NULLS LAST",
        "SELECT k, sum(DISTINCT x) AS sx, sum(DISTINCT y) AS sy FROM t WHERE false GROUP BY k",
        "SELECT sum(DISTINCT x) AS sx, sum(DISTINCT y) AS sy FROM t WHERE false",
        # Floats (including -0.0 and +0.0) and Decimals
        "SELECT k, sum(DISTINCT f) AS sf, avg(DISTINCT f) AS af FROM t GROUP BY k ORDER BY k NULLS LAST",
        "SELECT k, sum(DISTINCT d) AS sd, avg(DISTINCT d) AS ad, sum(d) AS plain_sd "
        "FROM t GROUP BY k ORDER BY k NULLS LAST",
        # Expressions and FILTER (WHERE ...)
        "SELECT k, sum(DISTINCT x + 1) AS sx, avg(DISTINCT x + 1) AS ax FROM t GROUP BY k ORDER BY k NULLS LAST",
        "SELECT k, sum(DISTINCT x) FILTER (WHERE y > 1) AS sx, avg(DISTINCT x) FILTER (WHERE y > 1) AS ax "
        "FROM t GROUP BY k ORDER BY k NULLS LAST",
        # Correlated scalar subquery (including all-null group k=2 and absent outer key k=99)
        "SELECT o.k, (SELECT sum(DISTINCT t.x) FROM t WHERE t.k = o.k) AS sx, "
        "(SELECT avg(DISTINCT t.x) FROM t WHERE t.k = o.k) AS ax FROM o ORDER BY o.k",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, tbl in [("t", table), ("o", outer)]:
            db.register(name, tbl)
            session.register(name, tbl)
        for sql in queries:
            got = pa.table(session.sql(sql).collect()).to_pylist()
            want = db.sql(sql).to_arrow_table().to_pylist()
            assert len(got) == len(want), sql
            for gr, wr in zip(got, want):
                assert gr.keys() == wr.keys(), sql
                for col_name in gr:
                    gv, wv = gr[col_name], wr[col_name]
                    if isinstance(gv, float) and isinstance(wv, float) and math.isnan(gv) and math.isnan(wv):
                        continue
                    assert gv == wv, (sql, col_name, gv, wv)

        # No plan sorts its input: distinct aggregates of one operand deduplicate it, and
        # any other mix reduces the distinct values in the grouping pass.
        for sql in [
            "SELECT k, sum(DISTINCT x), avg(DISTINCT x) FROM t GROUP BY k",
            "SELECT k, sum(DISTINCT x + 1), avg(DISTINCT x + 1) FROM t GROUP BY k",
            "SELECT k, sum(DISTINCT x) FILTER (WHERE y > 1), avg(DISTINCT x) FILTER (WHERE y > 1) FROM t GROUP BY k",
            "SELECT k, sum(DISTINCT x), avg(DISTINCT x), sum(y), count(*) FROM t GROUP BY k",
            "SELECT k, sum(DISTINCT x), avg(DISTINCT y) FROM t GROUP BY k",
        ]:
            assert "sort" not in session.sql(sql).explain().lower(), sql

        # Default column names match DuckDB.
        unaliased_sql = "SELECT sum(DISTINCT x), avg(DISTINCT x) FROM t"
        assert pa.table(session.sql(unaliased_sql).collect()).schema.names == db.sql(unaliased_sql).to_arrow_table().schema.names

        # Result types and overflow match plain sum/avg across all numeric types, with one
        # distinct operand and with two.
        typed_cases = [
            (pa.int8(), [10, 10, 20, None], pa.int64()),
            (pa.int16(), [100, 100, -50, None], pa.int64()),
            (pa.int32(), [1000, 1000, 2000, None], pa.int64()),
            (pa.int64(), [2**63 - 1, 2**63 - 1, 1, None], pa.int64()),
            (pa.uint8(), [200, 200, 100, None], pa.uint64()),
            (pa.uint16(), [40000, 40000, 30000, None], pa.uint64()),
            (pa.uint32(), [2**31, 2**31, 5, None], pa.uint64()),
            (pa.uint64(), [2**64 - 1, 2**64 - 1, 2, None], pa.uint64()),
            (pa.float32(), [1.5, 1.5, 2.5, None], pa.float64()),
            (pa.float64(), [1.5, 1.5, 2.5, None], pa.float64()),
            (pa.decimal128(10, 2), [Decimal("1.25"), Decimal("1.25"), Decimal("2.50"), None], pa.decimal128(38, 2)),
            # A decimal of more than 18 digits.
            (pa.decimal128(25, 2), [Decimal("12345678901234567890.12"), Decimal("12345678901234567890.12"), Decimal("1.00"), None],
             pa.decimal128(38, 2)),
        ]
        for arrow_type, vals, expected_sum_type in typed_cases:
            tbl = pa.table({
                "k": pa.array([1] * len(vals), pa.int64()),
                "k2": pa.array(list(range(len(vals))), pa.int64()),
                "v": pa.array(vals, arrow_type),
            })
            session.register("typed", tbl)
            got = pa.table(session.sql("SELECT sum(DISTINCT v) AS sd, avg(DISTINCT v) AS ad FROM typed").collect())
            # Compare against plain sum/avg over deduplicated values.
            want = pa.table(session.sql(
                "SELECT sum(v) AS sd, avg(v) AS ad FROM (SELECT DISTINCT v FROM typed) u"
            ).collect())
            assert got.schema.field("sd").type == expected_sum_type, arrow_type
            assert got.schema.field("ad").type == pa.float64(), arrow_type
            assert got.schema == want.schema, arrow_type
            assert got.to_pylist() == want.to_pylist(), arrow_type
            # A second distinct operand reduces both in the grouping pass, with keys and without.
            for keys in ("k, ", ""):
                two = pa.table(session.sql(
                    f"SELECT {keys}sum(DISTINCT v) AS sd, avg(DISTINCT v) AS ad, count(DISTINCT k2) AS c2 "
                    f"FROM typed{' GROUP BY k' if keys else ''}"
                ).collect())
                assert two.schema.field("sd").type == expected_sum_type, arrow_type
                assert two.schema.field("ad").type == pa.float64(), arrow_type
                assert two.column("sd").to_pylist() == want.column("sd").to_pylist(), arrow_type
                assert two.column("ad").to_pylist() == want.column("ad").to_pylist(), arrow_type
                assert two.column("c2").to_pylist() == [len(vals)], arrow_type

        # Decimal overflow: duplicates that fit when deduplicated succeed even if plain sum overflows;
        # a distinct sum past 38 digits raises the same overflow error alone, beside a count and
        # beside a second distinct operand.
        big = Decimal("9" * 37)
        session.register("dec_fit", pa.table({"v": pa.array([big] * 12 + [Decimal(1)], pa.decimal128(38, 0))}))
        assert pa.table(session.sql("SELECT sum(DISTINCT v) AS s FROM dec_fit").collect()).to_pydict() == {
            "s": [big + 1]
        }
        with pytest.raises(ValueError, match="overflow"):
            session.sql("SELECT sum(v) FROM dec_fit").collect()
        big2 = Decimal("9" * 38)
        session.register("dec_ovf", pa.table({
            "k": pa.array([1, 1, 1], pa.int64()),
            "k2": pa.array([1, 2, 3], pa.int64()),
            "v": pa.array([big2, big2, Decimal(1)], pa.decimal128(38, 0)),
        }))
        for ovf_sql in [
            "SELECT sum(DISTINCT v) FROM dec_ovf",
            "SELECT k, sum(DISTINCT v), count(*) FROM dec_ovf GROUP BY k",
            "SELECT k, sum(DISTINCT v), count(DISTINCT k2) FROM dec_ovf GROUP BY k",
        ]:
            with pytest.raises(ValueError, match="overflow"):
                session.sql(ovf_sql).collect()

        # Error cases
        for bad in [
            "SELECT sum(DISTINCT s) FROM t",
            "SELECT avg(DISTINCT s) FROM t",
            "SELECT sum(DISTINCT b) FROM t",
            "SELECT avg(DISTINCT b) FROM t",
        ]:
            with pytest.raises(TypeError):
                session.sql(bad).collect()
        with pytest.raises(ValueError):
            session.sql("SELECT sum(DISTINCT x, y) FROM t").collect()


def test_distinct_on_matches_duckdb():
    import duckdb
    table = pa.table({
        "k": pa.array([1, 1, 2, 2, None, None], pa.int64()),
        "v": pa.array([10, 20, 5, 5, 1, 2], pa.int64()),
        "label": pa.array(["a", "b", "c", "d", "n1", "n2"], pa.string()),
    })
    floats = pa.table({
        "f": pa.array([-0.0, 0.0, float("nan"), float("nan"), 1.5, 1.5], pa.float64()),
        "v": pa.array([1, 2, 10, 20, 3, 4], pa.int64()),
    })
    decs = pa.table({
        "d": pa.array([Decimal("1.50"), Decimal("1.50"), Decimal("2.25"), None, None], pa.decimal128(10, 2)),
        "v": pa.array([10, 30, 5, 1, 2], pa.int64()),
    })
    queries = [
        "SELECT DISTINCT ON (k) k, v, label FROM d ORDER BY k NULLS LAST, v DESC, label DESC",
        "SELECT DISTINCT ON (k) k, v, label FROM d ORDER BY k NULLS LAST, v ASC, label ASC",
        "SELECT DISTINCT ON (k) k, v, label FROM d ORDER BY k DESC NULLS LAST, v ASC, label DESC",
        "SELECT DISTINCT ON (k) k, v, label FROM d ORDER BY k NULLS FIRST, v DESC, label ASC",
        # DISTINCT ON key omitted from SELECT
        "SELECT DISTINCT ON (k) v, label FROM d ORDER BY k NULLS LAST, v DESC, label ASC",
        # DuckDB-style ORDER BY not starting with DISTINCT ON key
        "SELECT DISTINCT ON (k) k, v, label FROM d ORDER BY v DESC, k NULLS LAST, label ASC",
        # Composite and duplicate DISTINCT ON keys
        "SELECT DISTINCT ON (k, v) k, v, label FROM d ORDER BY k NULLS LAST, v, label DESC",
        "SELECT DISTINCT ON (k, k) k, v FROM d ORDER BY k NULLS LAST, v DESC",
        # Positional integer and output alias
        "SELECT DISTINCT ON (1) k, v FROM d ORDER BY 1 NULLS LAST, v DESC",
        "SELECT DISTINCT ON (1) k + 1 AS k1, v FROM d ORDER BY 1 NULLS LAST, v DESC",
        "SELECT DISTINCT ON (kk) k AS kk, v FROM d ORDER BY kk NULLS LAST, v DESC",
        # Expression in DISTINCT ON (not in SELECT, and not in ORDER BY so it exercises the __don fallback)
        "SELECT DISTINCT ON (k % 2) k, v FROM d ORDER BY k % 2 NULLS LAST, v DESC, k NULLS LAST",
        "SELECT DISTINCT ON (k % 2) v FROM d ORDER BY v DESC, label ASC",
        "SELECT DISTINCT ON (k + 1) k, v FROM d ORDER BY k + 1 NULLS LAST, v DESC",
        # Output alias takes precedence over input column name
        "SELECT DISTINCT ON (k) v AS k FROM d ORDER BY k DESC",
        # SELECT *, LIMIT/OFFSET, empty input
        "SELECT DISTINCT ON (k) * FROM d ORDER BY k NULLS LAST, v DESC, label ASC",
        "SELECT DISTINCT ON (k) k, v FROM d ORDER BY k NULLS LAST, v DESC LIMIT 2 OFFSET 1",
        "SELECT DISTINCT ON (k) k, v FROM d WHERE false ORDER BY k NULLS LAST, v DESC",
        # Window function in SELECT runs before DISTINCT ON, and QUALIFY filters before DISTINCT ON
        "SELECT DISTINCT ON (k) k, v, sum(v) OVER () AS tot FROM d ORDER BY k NULLS LAST, v DESC, label ASC",
        "SELECT DISTINCT ON (k) k, v, label FROM d "
        "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v DESC, label ASC) > 1 "
        "ORDER BY k NULLS LAST, v DESC, label ASC",
        "SELECT DISTINCT ON (k) k, v, row_number() OVER (PARTITION BY k ORDER BY v DESC, label ASC) AS rn "
        "FROM d QUALIFY rn > 1 ORDER BY k NULLS LAST, v DESC, label ASC",
        "SELECT DISTINCT ON (k) k, v, row_number() OVER w AS rn "
        "FROM d WINDOW w AS (PARTITION BY k ORDER BY v ASC, label ASC) "
        "ORDER BY k NULLS LAST, v ASC, label ASC",
        "SELECT DISTINCT ON (k) k, v, row_number() OVER w AS rn "
        "FROM d WINDOW w AS (PARTITION BY k ORDER BY v DESC, label ASC) "
        "QUALIFY rn > 1 ORDER BY k NULLS LAST, v DESC, label ASC",
        # GROUP BY + HAVING + colliding aggregate key in DISTINCT ON (all 3 groups have count=2)
        "SELECT DISTINCT ON (k) k, v, count(*) AS n FROM d GROUP BY k, v HAVING count(*) >= 1 "
        "ORDER BY k NULLS LAST, v DESC",
        "SELECT DISTINCT ON (count(*)) k, count(*) AS n FROM d GROUP BY k ORDER BY count(*), k NULLS LAST",
        # Positional DISTINCT ON with grouped constant matching the ordinal value
        "SELECT DISTINCT ON (2) 2 AS c, k FROM d GROUP BY 1, k ORDER BY k NULLS LAST",
        "SELECT DISTINCT ON (1) k, 1 AS c FROM d GROUP BY k, 2 ORDER BY k NULLS LAST",
        # Uncorrelated subqueries whose DISTINCT ON key is an output alias sharing an outer column name
        "SELECT (SELECT DISTINCT ON (k) v AS k FROM (VALUES (1), (1)) i(v)) AS r FROM (VALUES (10)) o(k)",
        "SELECT (SELECT DISTINCT ON (k) 1 AS k) AS r FROM (VALUES (9)) o(k)",
        "SELECT o.k FROM (VALUES (10)) o(k) WHERE 1 IN (SELECT DISTINCT ON (k) v AS k FROM (VALUES (1), (1)) i(v))",
        "SELECT o.k FROM (VALUES (10)) o(k) WHERE EXISTS (SELECT DISTINCT ON (k) v AS k FROM (VALUES (1), (1)) i(v))",
        # CTE / subquery
        "WITH top_per_k AS (SELECT DISTINCT ON (k) k, v FROM d ORDER BY k NULLS LAST, v DESC) "
        "SELECT k, v FROM top_per_k ORDER BY k NULLS LAST",
        # Decimal keys
        "SELECT DISTINCT ON (d) d, v FROM decs ORDER BY d NULLS LAST, v DESC",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, tbl in [("d", table), ("floats", floats), ("decs", decs)]:
            db.register(name, tbl)
            session.register(name, tbl)
        for sql in queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.to_pylist() == want.to_pylist(), sql
            # Skip DuckDB HUGEINT sum() and int32 literal schema differences; check exact types on all other queries.
            if "sum(" not in sql and "AS c" not in sql and "VALUES" not in sql:
                assert got.schema.types == want.schema.types, sql

        # Float keys: -0.0 and 0.0 group together; NaNs group together.
        got_f = pa.table(session.sql(
            "SELECT DISTINCT ON (f) f, v FROM floats ORDER BY f NULLS LAST, v DESC"
        ).collect())
        assert got_f.num_rows == 3
        assert got_f.column("v").to_pylist() == [2, 4, 20]

        # Without ORDER BY: picks one row per distinct key (including NULL), order unspecified.
        no_ord = pa.table(session.sql("SELECT DISTINCT ON (k) k, v, label FROM d").collect())
        assert no_ord.schema.types == table.schema.types
        by_k = {r["k"]: (r["v"], r["label"]) for r in no_ord.to_pylist()}
        assert len(by_k) == no_ord.num_rows == 3
        assert by_k[1] in {(10, "a"), (20, "b")}
        assert by_k[2] in {(5, "c"), (5, "d")}
        assert by_k[None] in {(1, "n1"), (2, "n2")}

        # Error cases
        with pytest.raises(ValueError, match="at least one"):
            session.sql("SELECT DISTINCT ON () k FROM d").collect()
        for bad_pos in [
            "SELECT DISTINCT ON (0) k FROM d ORDER BY k",
            "SELECT DISTINCT ON (-1) k FROM d ORDER BY k",
            "SELECT DISTINCT ON (-1) -1 AS c, k FROM d GROUP BY 1, k ORDER BY k",
            "SELECT DISTINCT ON (99) k FROM d ORDER BY k",
        ]:
            with pytest.raises(ValueError, match="out of range"):
                session.sql(bad_pos).collect()
        for bad_lit in [
            "SELECT DISTINCT ON ('k') k, v FROM d ORDER BY v DESC",
            "SELECT DISTINCT ON ('k') 'k' AS c, k FROM d GROUP BY 1, k ORDER BY k",
            "SELECT DISTINCT ON (NULL) k, v FROM d ORDER BY v DESC",
            "SELECT DISTINCT ON (1.5) k, v FROM d ORDER BY v DESC",
        ]:
            with pytest.raises(ValueError, match="non-integer literal"):
                session.sql(bad_lit).collect()
        for bad_corr in [
            "SELECT k, (SELECT DISTINCT ON (i.k) i.v FROM d i WHERE i.k = o.k ORDER BY i.k, i.v DESC) FROM d o",
            "SELECT k, v FROM d o WHERE v NOT IN (SELECT DISTINCT ON (i.k) i.v FROM d i WHERE i.label = o.label ORDER BY i.k, i.v DESC)",
            "SELECT k FROM d o WHERE EXISTS (SELECT DISTINCT ON (i.v) 1 FROM d i WHERE i.k = o.k)",
            "SELECT k FROM d o WHERE v = ANY (SELECT DISTINCT ON (i.k) i.v FROM d i WHERE i.label = o.label ORDER BY i.k, i.v DESC)",
            "SELECT k FROM d o WHERE (k, v) IN (SELECT DISTINCT ON (i.k) i.k, i.v FROM d i WHERE i.label = o.label ORDER BY i.k, i.v DESC)",
            "SELECT k FROM d o WHERE (k, v) NOT IN (SELECT DISTINCT ON (i.k) i.k, i.v FROM d i WHERE i.label = o.label ORDER BY i.k, i.v DESC)",
            "SELECT (SELECT DISTINCT ON (k) o.k AS k FROM (VALUES (1)) i(v)) FROM (VALUES (10)) o(k)",
        ]:
            with pytest.raises(NotImplementedError):
                session.sql(bad_corr).collect()


def test_grouping_sets_rollup_cube_matches_duckdb():
    import datetime
    import duckdb
    g = pa.table({
        "k1": pa.array(["a", "a", "b", None, "c"], pa.string()),
        "k2": pa.array([1, 2, 1, 1, 1], pa.int64()),
        "v": pa.array([10, 20, 30, 40, None], pa.int64()),
    })
    typed = pa.table({
        "d": pa.array([datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)], pa.date32()),
        "dec": pa.array([Decimal("1.50"), Decimal("2.25")], pa.decimal128(10, 2)),
        "b": pa.array([True, False], pa.bool_()),
        "v": pa.array([10, 20], pa.int64()),
    }, schema=pa.schema([
        pa.field("d", pa.date32(), nullable=False),
        pa.field("dec", pa.decimal128(10, 2), nullable=False),
        pa.field("b", pa.bool_(), nullable=False),
        pa.field("v", pa.int64(), nullable=False),
    ]))
    queries = [
        # ROLLUP with real NULL in k1 beside rolled-up NULL, all-null value group k1='c', and grouping() bitmasks
        "SELECT k1, k2, sum(v) AS s, count(v) AS cv, count(*) AS n, "
        "grouping(k1) AS g1, grouping(k2) AS g2, grouping(k1, k2) AS g12, grouping(k2, k1) AS g21, grouping() AS gall "
        "FROM g GROUP BY ROLLUP (k1, k2) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        # CUBE
        "SELECT k1, k2, sum(v) AS s, count(*) AS n, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY CUBE (k1, k2) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        # GROUPING SETS (explicit tuples, bare expressions, duplicate sets)
        "SELECT k1, k2, sum(v) AS s, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY GROUPING SETS ((k1), (k2), ()) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, k2, sum(v) AS s, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY GROUPING SETS ((k1, k2), (k1), ()) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, k2, sum(v) AS s "
        "FROM g GROUP BY GROUPING SETS (k1, k2) ORDER BY k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, count(*) AS n FROM g GROUP BY GROUPING SETS ((k1), (k1)) ORDER BY k1 NULLS LAST",
        "SELECT count(*) AS n FROM g GROUP BY GROUPING SETS ((), ())",
        "SELECT sum(v) AS s, count(*) AS n FROM g GROUP BY ()",
        # Combined Cartesian-product forms, composite tuples, nested GROUPING SETS, and parenthesized expressions
        "SELECT k1, k2, sum(v) AS s, grouping(k1) AS g1, grouping(k2) AS g2 "
        "FROM g GROUP BY k1, ROLLUP (k2) ORDER BY g2, k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, k2, sum(v) AS s, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY k1, GROUPING SETS ((k2), ()) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, k2, sum(v) AS s, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY ROLLUP ((k1, k2)) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, k2, sum(v) AS s, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY ROLLUP (k1), ROLLUP (k2) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, k2, sum(v) AS s, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY GROUPING SETS ((k1), ROLLUP (k2)) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, k2, sum(v) AS s, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY GROUPING SETS (GROUPING SETS ((k1)), CUBE (k2)) ORDER BY g12, k1 NULLS LAST, k2 NULLS LAST",
        "SELECT (k2 + 1) * 2 AS e, count(*) AS n FROM g GROUP BY ROLLUP ((k2 + 1) * 2) ORDER BY e NULLS LAST",
        "SELECT (k2) + 1 AS e, count(*) AS n FROM g GROUP BY GROUPING SETS ((k2) + 1, ()) ORDER BY e NULLS LAST",
        "SELECT k1, sum(v) AS s, grouping(k1) AS g1 FROM g GROUP BY ROLLUP (k1, k1) ORDER BY g1, k1 NULLS LAST",
        # Positional integers, expressions, aliases, CASE, HAVING, ORDER BY grouping(), and windows over grouping()
        "SELECT k1, sum(v) AS s, grouping(k1) AS g1 FROM g GROUP BY ROLLUP (1) ORDER BY g1, k1 NULLS LAST",
        "SELECT upper(k1) AS u, sum(v) AS s, grouping(u) AS gu FROM g GROUP BY ROLLUP (u) ORDER BY gu, u NULLS LAST",
        "SELECT upper(k1) AS u, sum(v) AS s, grouping(upper(k1)) AS gu "
        "FROM g GROUP BY ROLLUP (upper(k1)) ORDER BY gu, u NULLS LAST",
        "SELECT k1, sum(v) AS s, CASE WHEN grouping(k1) = 1 THEN 'TOTAL' ELSE coalesce(k1, 'NULL_KEY') END AS lbl "
        "FROM g GROUP BY ROLLUP (k1) ORDER BY lbl",
        "SELECT k1, sum(v) AS s FROM g GROUP BY ROLLUP (k1) HAVING grouping(k1) = 1 OR sum(v) >= 30 "
        "ORDER BY grouping(k1), k1 NULLS LAST",
        "SELECT k1, rank() OVER (PARTITION BY grouping(k1) ORDER BY k1 NULLS LAST) AS rk "
        "FROM g GROUP BY ROLLUP (k1) ORDER BY rk, k1 NULLS LAST",
        "SELECT k1, sum(v) AS s, grouping(k1) AS g1 "
        "FROM g GROUP BY ROLLUP (k1) "
        "QUALIFY rank() OVER (PARTITION BY grouping(k1) ORDER BY sum(v) DESC NULLS LAST) = 1 "
        "ORDER BY g1, k1 NULLS LAST",
        # SELECT DISTINCT with equivalent GROUPING() spellings shares one output column
        "SELECT DISTINCT k1, grouping(k1) AS g1 FROM g GROUP BY ROLLUP (k1) ORDER BY grouping(g.k1), k1 NULLS LAST",
        "SELECT DISTINCT k1, grouping(k1) AS g1 FROM g GROUP BY ROLLUP (k1) ORDER BY grouping(), k1 NULLS LAST",
        "SELECT DISTINCT upper(k1) AS u, grouping(u) AS gu FROM g GROUP BY ROLLUP (u) "
        "ORDER BY grouping(upper(k1)), u NULLS LAST",
        # grouping() on plain GROUP BY (including ORDER BY grouping(...) and window PARTITION BY grouping(...))
        "SELECT k1, k2, count(*) AS n, grouping(k1, k2) AS g12 "
        "FROM g GROUP BY k1, k2 ORDER BY grouping(k1), k1 NULLS LAST, k2 NULLS LAST",
        "SELECT k1, rank() OVER (PARTITION BY grouping(k1) ORDER BY k1 NULLS LAST) AS rk "
        "FROM g GROUP BY k1 ORDER BY rk",
        # No aggregates (including constant-only GROUP BY () needing the dummy count column)
        "SELECT k1, k2 FROM g GROUP BY ROLLUP (k1, k2) ORDER BY k1 NULLS LAST, k2 NULLS LAST",
        "SELECT 1 AS x FROM g GROUP BY ()",
        "SELECT 1 AS x FROM g WHERE false GROUP BY ()",
        # COUNT(DISTINCT) inside ROLLUP
        "SELECT k1, count(DISTINCT v) AS dv, count(*) AS n, grouping(k1) AS g1 "
        "FROM g GROUP BY ROLLUP (k1) ORDER BY g1, k1 NULLS LAST",
        # Empty input
        "SELECT k1, k2, count(*) AS n, sum(v) AS s, grouping(k1, k2) AS g12 FROM g WHERE false GROUP BY ROLLUP (k1, k2)",
        "SELECT k1, k2, count(*) AS n, grouping(k1, k2) AS g12 FROM g WHERE false GROUP BY CUBE (k1, k2)",
        "SELECT k1, k2, count(*) AS n FROM g WHERE false GROUP BY GROUPING SETS ((k1), (k2))",
        "SELECT count(*) AS n FROM g WHERE false GROUP BY GROUPING SETS ((), ())",
        "SELECT sum(v) AS s, count(*) AS n FROM g WHERE false GROUP BY ()",
        "SELECT k1, k2 FROM g WHERE false GROUP BY ROLLUP (k1, k2)",
        # Non-nullable typed keys rolled up to typed NULLs (date, decimal, bool)
        "SELECT d, dec, b, count(*) AS n, grouping(d, dec, b) AS grp "
        "FROM typed GROUP BY ROLLUP (d, dec, b) ORDER BY grp, d NULLS LAST, dec NULLS LAST, b NULLS LAST",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, tbl in [("g", g), ("typed", typed)]:
            db.register(name, tbl)
            session.register(name, tbl)
        for sql in queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.to_pylist() == want.to_pylist(), sql
            if "sum(" not in sql and "SELECT 1 AS x" not in sql:
                assert got.schema.types == want.schema.types, sql

        # Rolled-up non-nullable keys become nullable in the output schema, preserving exact types.
        res_typed = pa.table(session.sql(
            "SELECT d, dec, b, count(*) AS n, grouping(d, dec, b) AS grp FROM typed GROUP BY ROLLUP (d, dec, b)"
        ).collect())
        assert res_typed.schema.field("d") == pa.field("d", pa.date32(), nullable=True)
        assert res_typed.schema.field("dec") == pa.field("dec", pa.decimal128(10, 2), nullable=True)
        assert res_typed.schema.field("b") == pa.field("b", pa.bool_(), nullable=True)
        assert res_typed.schema.field("grp").type == pa.int64()

        # Parenthesized continuation with a '?' parameter must not count the parameter twice (ADBC).
        adbc_mod = pytest.importorskip("adbc_driver_manager.dbapi")
        import quixote.adbc as qadbc
        with qadbc.connect() as conn, conn.cursor() as cur:
            cur.adbc_ingest("g", g, mode="create")
            param_schema = cur.adbc_prepare("SELECT count(*) AS n FROM g GROUP BY ROLLUP ((k2 + ?) * 2)")
            assert len(param_schema) == 1
            cur.execute("SELECT count(*) AS n FROM g GROUP BY ROLLUP ((k2 + ?) * 2) ORDER BY n", (1,))
            assert cur.fetchall() == [(1,), (4,), (5,)]

        # INSERT ... SELECT with a rolled-up constant must preserve the rolled-up NULL row.
        session.execute("CREATE TABLE ins_dst (k VARCHAR)")
        session.execute("INSERT INTO ins_dst SELECT 'x' AS k GROUP BY ROLLUP (k)")
        assert pa.table(session.sql("SELECT k FROM ins_dst ORDER BY k NULLS FIRST").collect()).to_pydict() == {
            "k": [None, "x"]
        }
        session.execute("CREATE TABLE ins_date (d DATE)")
        session.execute("INSERT INTO ins_date SELECT DATE '2024-01-01' AS d GROUP BY ROLLUP (d)")
        assert pa.table(session.sql("SELECT d FROM ins_date ORDER BY d NULLS FIRST").collect()).to_pydict() == {
            "d": [None, datetime.date(2024, 1, 1)]
        }

        # Error cases
        for bad in [
            "SELECT sum(v) FROM g GROUP BY ROLLUP ()",
            "SELECT sum(v) FROM g GROUP BY CUBE ()",
            "SELECT sum(v) FROM g GROUP BY GROUPING SETS ()",
            "SELECT grouping(k1) FROM g",
            "SELECT grouping() FROM g GROUP BY ()",
            "SELECT k1, sum(v), grouping(v) FROM g GROUP BY ROLLUP (k1)",
            "SELECT k1, sum(v) FROM g WHERE grouping(k1) = 0 GROUP BY ROLLUP (k1)",
            "SELECT k1, sum(grouping(k1)) FROM g GROUP BY ROLLUP (k1)",
            "SELECT k1, k2, sum(v) FROM g GROUP BY GROUPING SETS ((k1), ())",
            "SELECT k1 AS x, grouping(x) FROM g GROUP BY k1",
            "SELECT grouping(x), k1 AS x FROM g GROUP BY k1",
            "SELECT DISTINCT k1, k2, grouping(k1, k2) FROM g GROUP BY ROLLUP (k1, k2) ORDER BY grouping(k2, k1)",
        ]:
            with pytest.raises(ValueError):
                session.sql(bad).collect()
        with pytest.raises(ValueError, match="ROLLUP exceeds maximum grouping sets limit"):
            cols = ", ".join(["k1"] * 1024)
            session.sql(f"SELECT count(*) FROM g GROUP BY ROLLUP ({cols})").collect()
        with pytest.raises(ValueError, match="CUBE exceeds maximum grouping sets limit"):
            session.sql("SELECT count(*) FROM g GROUP BY CUBE (k1, k2, v, k1, k2, v, k1, k2, v, k1, k2)").collect()
        with pytest.raises(ValueError, match="maximum grouping sets limit"):
            session.sql("SELECT count(*) FROM g GROUP BY CUBE (k1, k2, v, k1, k2, v), CUBE (k1, k2, v, k1, k2)").collect()
        for bad_corr in [
            "SELECT k1 FROM g o WHERE EXISTS (SELECT k2 FROM g i WHERE i.k1 = o.k1 GROUP BY ROLLUP (k2))",
            "SELECT k1 FROM g o WHERE EXISTS (SELECT 1 FROM g i GROUP BY ROLLUP (o.k1))",
            "SELECT k1, (SELECT count(*) FROM g i WHERE i.k1 = o.k1 GROUP BY ROLLUP (i.k2)) FROM g o",
            "SELECT k1 FROM g o WHERE o.k2 IN (SELECT i.k2 FROM g i WHERE i.k1 = o.k1 GROUP BY ROLLUP (i.k2))",
            "SELECT k1 FROM g o WHERE o.k2 = ANY (SELECT i.k2 FROM g i WHERE i.k1 = o.k1 GROUP BY ROLLUP (i.k2))",
            "SELECT k1 FROM g o WHERE (o.k1, o.k2) IN (SELECT i.k1, i.k2 FROM g i WHERE i.k1 = o.k1 GROUP BY ROLLUP (i.k1, i.k2))",
            "SELECT k1 FROM g o WHERE (o.k1, o.k2) NOT IN (SELECT i.k1, i.k2 FROM g i WHERE i.k1 = o.k1 GROUP BY ROLLUP (i.k1, i.k2))",
            "SELECT (SELECT 1) AS k, count(*) AS n FROM g GROUP BY ROLLUP (1)",
            "SELECT (SELECT 1) AS k, count(*) AS n FROM g GROUP BY ROLLUP ((SELECT 1))",
            "SELECT k2 + (SELECT 1) AS k, count(*) AS n FROM g GROUP BY GROUPING SETS ((1), ())",
        ]:
            with pytest.raises(NotImplementedError):
                session.sql(bad_corr).collect()
