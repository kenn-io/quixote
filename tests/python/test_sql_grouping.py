"""SQL grouping forms and aggregates compared against DuckDB."""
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
        # Correlated subqueries with GROUP BY ALL fail cleanly rather than returning wrong rows.
        with pytest.raises(NotImplementedError):
            session.sql(
                "SELECT region FROM sales o WHERE EXISTS (SELECT rep FROM sales i WHERE i.region = o.region GROUP BY ALL)"
            ).collect()
        with pytest.raises(NotImplementedError):
            session.sql(
                "SELECT region, (SELECT i.rep FROM sales i WHERE i.region = o.region GROUP BY ALL) FROM sales o"
            ).collect()
        with pytest.raises(NotImplementedError):
            session.sql(
                "SELECT region FROM sales o WHERE o.rep IN (SELECT i.rep FROM sales i WHERE i.region = o.region GROUP BY ALL)"
            ).collect()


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
