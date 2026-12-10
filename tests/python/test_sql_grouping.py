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
