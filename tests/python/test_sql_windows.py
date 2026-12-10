"""SQL window forms compared against DuckDB 2.0.1."""
import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def test_window_over_aggregate_matches_duckdb():
    sales = pa.table({
        "id": [1, 2, 3, 4, 5, 6, 7, 8],
        "region": ["a", "a", "b", "b", "c", "c", None, "d"],
        "amount": pa.array([10, 10, 20, 5, None, None, 20, 25], pa.int64()),
    })
    empty = sales.slice(0, 0)
    queries = [
        # Ties, NULL group key, all-NULL group (NULL sum sorts last by default).
        "SELECT region, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC) AS r, "
        "dense_rank() OVER (ORDER BY sum(amount) DESC) AS dr FROM sales GROUP BY region ORDER BY region",
        "SELECT region, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC NULLS FIRST) AS r "
        "FROM sales GROUP BY region ORDER BY region",
        # Tiebreaker with GROUP BY key and navigation over aggregate.
        "SELECT region, sum(amount) AS s, "
        "row_number() OVER (ORDER BY sum(amount) DESC, region) AS rn, "
        "lag(sum(amount), 1, 0) OVER (ORDER BY sum(amount) DESC, region) AS prev_s, "
        "sum(sum(amount)) OVER (ORDER BY sum(amount) DESC) AS running_s "
        "FROM sales GROUP BY region ORDER BY rn",
        # Aggregate in PARTITION BY and compound expressions in PARTITION BY / ORDER BY.
        "SELECT region, count(*) AS cnt, sum(amount) AS s, "
        "rank() OVER (PARTITION BY count(*) ORDER BY sum(amount) DESC) AS r "
        "FROM sales GROUP BY region ORDER BY region",
        "SELECT region, rank() OVER (PARTITION BY sum(amount) > 20 ORDER BY count(*) DESC, region) AS r "
        "FROM sales GROUP BY region ORDER BY region",
        # FILTER and COUNT(DISTINCT ...) inside window specification.
        "SELECT region, rank() OVER (ORDER BY sum(amount) FILTER (WHERE amount > 5) DESC) AS r "
        "FROM sales GROUP BY region ORDER BY region",
        "SELECT region, rank() OVER (ORDER BY count(DISTINCT amount) DESC) AS r "
        "FROM sales GROUP BY region ORDER BY region",
        # HAVING runs before the window function; DISTINCT runs after.
        "SELECT region, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC) AS r "
        "FROM sales GROUP BY region HAVING count(*) > 1 ORDER BY region",
        "SELECT DISTINCT rank() OVER (ORDER BY sum(amount) DESC) AS r "
        "FROM sales GROUP BY region ORDER BY r",
        # Window over aggregate in ORDER BY, and matching SELECT expression.
        "SELECT region, sum(amount) AS s FROM sales GROUP BY region "
        "ORDER BY rank() OVER (ORDER BY sum(amount) DESC), region",
        "SELECT region, rank() OVER (ORDER BY sum(amount) DESC) AS r FROM sales GROUP BY region "
        "ORDER BY rank() OVER (ORDER BY sum(amount) DESC), region",
        # Qualified vs unqualified GROUP BY key, expression GROUP BY key, and positional GROUP BY.
        "SELECT s.region, rank() OVER (PARTITION BY region ORDER BY sum(s.amount) DESC) AS r "
        "FROM sales s GROUP BY s.region ORDER BY s.region",
        "SELECT coalesce(region, 'none') AS grp, rank() OVER (ORDER BY coalesce(region, 'none'), sum(amount)) AS r "
        "FROM sales GROUP BY coalesce(region, 'none') ORDER BY grp",
        "SELECT region AS grp, rank() OVER (ORDER BY sum(amount) DESC) AS r "
        "FROM sales GROUP BY 1 ORDER BY grp",
        # Ungrouped global aggregate triggered only by an aggregate inside OVER (...).
        "SELECT rank() OVER (ORDER BY sum(amount)) AS r FROM sales",
        "SELECT sum(amount) AS s, rank() OVER (ORDER BY sum(amount)) AS r FROM sales",
        "SELECT count(*) AS n, rank() OVER (ORDER BY count(*)) AS r FROM sales",
        # Scalar subquery inside OVER (...) and correlated EXISTS whose only aggregate sits inside OVER (...).
        "SELECT region, rank() OVER (ORDER BY (SELECT count(*) FROM sales s2 WHERE s2.region = s.region) + sum(amount), region) AS r "
        "FROM sales s GROUP BY region ORDER BY region",
        "SELECT id, rank() OVER (ORDER BY (SELECT max(amount) FROM sales) - amount, id) AS r "
        "FROM sales ORDER BY id",
        "SELECT id FROM sales o WHERE EXISTS ("
        "SELECT rank() OVER (ORDER BY sum(i.amount)) FROM sales i WHERE i.region = o.region AND i.amount > 100"
        ") ORDER BY id",
        "SELECT id FROM sales o WHERE EXISTS ("
        "SELECT sum(sum(i.amount)) OVER (ORDER BY sum(i.amount)) FROM sales i WHERE i.region = o.region"
        ") ORDER BY id",
    ]
    empty_queries = [
        "SELECT region, sum(amount) AS s, rank() OVER (ORDER BY sum(amount) DESC) AS r "
        "FROM empty GROUP BY region ORDER BY region",
        "SELECT rank() OVER (ORDER BY sum(amount)) AS r FROM empty",
        "SELECT sum(amount) AS s, rank() OVER (ORDER BY sum(amount)) AS r FROM empty",
        "SELECT count(*) AS n, rank() OVER (ORDER BY count(*)) AS r FROM empty",
        "SELECT rank() OVER (ORDER BY count(DISTINCT amount)) AS r FROM empty",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.register("sales", sales)
        db.register("empty", empty)
        session.register("sales", sales)
        session.register("empty", empty)
        for sql in queries + empty_queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.to_pylist() == want.to_pylist(), sql

        # Error cases assert specific messages so each new validation path is exercised.
        error_cases = [
            ("SELECT region, rank() OVER (ORDER BY amount) FROM sales GROUP BY region",
             ValueError, "must appear in the GROUP BY"),
            ("SELECT region, rank() OVER (PARTITION BY amount) FROM sales GROUP BY region",
             ValueError, "must appear in the GROUP BY"),
            ("SELECT sum(amount), rank() OVER (ORDER BY amount) FROM sales",
             ValueError, "must appear in the GROUP BY"),
            ("SELECT region, count(*) FILTER (WHERE amount > 5) OVER () FROM sales GROUP BY region",
             ValueError, "must appear in the GROUP BY"),
            ("SELECT id FROM sales o WHERE EXISTS ("
             "SELECT rank() OVER (PARTITION BY i.id ORDER BY sum(i.amount)) FROM sales i WHERE i.region = o.region)",
             ValueError, "must appear in the GROUP BY"),
            ("SELECT region, sum(amount) FROM sales GROUP BY region ORDER BY rank() OVER (ORDER BY amount)",
             ValueError, "unknown column"),
            ("SELECT sum(rank() OVER (ORDER BY amount)) FROM sales",
             ValueError, "aggregate function calls cannot contain window function calls"),
            ("SELECT sum(rank() OVER (ORDER BY sum(amount))) FROM sales",
             ValueError, "aggregate function calls cannot contain window function calls"),
            ("SELECT count(*) FILTER (WHERE row_number() OVER (ORDER BY id) = 1) FROM sales",
             ValueError, "window function is not allowed in FILTER"),
            ("SELECT rank() OVER (ORDER BY row_number() OVER (ORDER BY id)) FROM sales",
             ValueError, "window function is not allowed in this clause"),
            ("SELECT region FROM sales WHERE rank() OVER (ORDER BY sum(amount)) = 1 GROUP BY region",
             ValueError, "window function is not allowed in this clause"),
            ("SELECT region FROM sales GROUP BY region HAVING rank() OVER (ORDER BY sum(amount)) = 1",
             ValueError, "window function is not allowed in this clause"),
            ("SELECT id, (SELECT rank() OVER (ORDER BY sum(i.amount * o.amount)) FROM sales i WHERE i.region = o.region) FROM sales o",
             NotImplementedError, "cannot use outer columns"),
        ]
        for bad_sql, exc_type, pattern in error_cases:
            with pytest.raises(exc_type, match=pattern):
                session.sql(bad_sql).collect()
