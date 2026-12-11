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


def test_qualify_matches_duckdb():
    sales = pa.table({
        "id": [1, 2, 3, 4, 5, 6],
        "region": ["a", "a", "a", "b", "b", None],
        "amount": pa.array([10, 10, None, 20, 5, 15], pa.int64()),
    })
    empty = sales.slice(0, 0)
    zero_div = pa.table({"id": [1, 2, 3], "x": [0, 2, 4]})
    ord_win = pa.table({"id": [1, 2, 3], "x": [10, 20, 5]})

    queries = [
        # Direct window predicate in QUALIFY (ties, NULLs, NULL partition key).
        "SELECT id, region FROM sales "
        "QUALIFY row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id) = 1 ORDER BY id",
        # SELECT alias referencing a window function, alone and in a compound predicate.
        "SELECT id, region, row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id) AS rn "
        "FROM sales QUALIFY rn = 1 ORDER BY id",
        "SELECT id, row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id) AS rn "
        "FROM sales QUALIFY rn <= 2 AND amount IS NOT NULL ORDER BY id",
        # SELECT * must not leak hidden window columns computed for QUALIFY.
        "SELECT * FROM sales "
        "QUALIFY row_number() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id) = 1 ORDER BY id",
        # Non-window SELECT alias used in QUALIFY and inside QUALIFY's OVER (...).
        "SELECT id, amount * 2 AS dbl, row_number() OVER (ORDER BY id) AS rn "
        "FROM sales QUALIFY dbl > 15 ORDER BY id",
        "SELECT id, amount * 2 AS dbl FROM sales QUALIFY row_number() OVER (ORDER BY dbl DESC, id) = 1",
        # Input columns take precedence over SELECT aliases of the same name.
        "SELECT id AS amount, amount AS real_amt, row_number() OVER (ORDER BY id) AS rn "
        "FROM sales QUALIFY amount = 1 ORDER BY id",
        "SELECT id AS region, region AS orig, row_number() OVER (ORDER BY id) AS rn "
        "FROM sales QUALIFY sales.region = 'a' ORDER BY id",
        # Three-valued logic: NULL from QUALIFY predicate drops the row.
        "SELECT id, amount FROM sales QUALIFY lag(amount) OVER (ORDER BY id) > 5 ORDER BY id",
        # Evaluation order with WHERE, GROUP BY, HAVING, DISTINCT, ORDER BY, and LIMIT/OFFSET.
        "SELECT id, amount FROM sales WHERE amount IS NOT NULL "
        "QUALIFY rank() OVER (ORDER BY amount DESC) <= 2 ORDER BY id",
        "SELECT region, sum(amount) AS s, row_number() OVER (ORDER BY region) AS rn "
        "FROM sales GROUP BY region HAVING sum(amount) > 10 QUALIFY rn <= 2 ORDER BY region",
        "SELECT region, sum(amount) AS s FROM sales GROUP BY region "
        "QUALIFY s > 15 AND row_number() OVER (ORDER BY region) <= 2 ORDER BY region",
        "SELECT count(*) AS c FROM sales QUALIFY count(*) = 6 AND row_number() OVER () = 1",
        "SELECT DISTINCT region FROM sales "
        "QUALIFY row_number() OVER (PARTITION BY region ORDER BY id) = 2 ORDER BY region",
        "SELECT id, region, row_number() OVER (PARTITION BY region ORDER BY id) AS rn "
        "FROM sales QUALIFY rn = 1 ORDER BY rn, id DESC LIMIT 2 OFFSET 1",
        # SELECT without FROM.
        "SELECT 1 AS a QUALIFY row_number() OVER () = 1",
        "SELECT 1 AS a QUALIFY row_number() OVER () = 2",
        # Subqueries inside QUALIFY, and QUALIFY inside a scalar subquery / CTE / UNION ALL.
        "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) = (SELECT min(id) FROM sales)",
        "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) = 2 AND id IN (SELECT id FROM sales WHERE id >= 2)",
        "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY rn IN (SELECT id FROM sales WHERE id <= 2) ORDER BY id",
        "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) = 2 AND EXISTS (SELECT 1 FROM sales s2 WHERE s2.id = sales.id)",
        "SELECT (SELECT count(*) FROM sales QUALIFY row_number() OVER () = 2) AS r",
        "WITH top_rows AS (SELECT id, region FROM sales QUALIFY row_number() OVER (PARTITION BY region ORDER BY id) = 1) "
        "SELECT * FROM top_rows ORDER BY id",
        "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) = 1 "
        "UNION ALL SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id DESC) = 1 ORDER BY id",
        # Empty input.
        "SELECT id, region FROM empty QUALIFY row_number() OVER (PARTITION BY region ORDER BY id) = 1",
        "SELECT id, row_number() OVER (ORDER BY id) AS rn FROM empty QUALIFY rn = 1",
        # QUALIFY filters before SELECT projection evaluates throwing scalar expressions.
        "SELECT id, 10 % x AS rem FROM zero_div QUALIFY row_number() OVER (ORDER BY id) > 1 ORDER BY id",
        # Window functions in ORDER BY evaluate before QUALIFY drops rows,
        # and satisfy QUALIFY's requirement for at least one window function.
        "SELECT id FROM ord_win QUALIFY id != 2 AND count(*) OVER () = 3 "
        "ORDER BY lag(x, 1, 15) OVER (ORDER BY id) DESC",
        "SELECT id FROM sales QUALIFY id > 3 ORDER BY row_number() OVER (ORDER BY id)",
        # QUALIFY combined with window over aggregate.
        "SELECT region, sum(amount) AS s FROM sales GROUP BY region HAVING sum(amount) > 10 "
        "QUALIFY rank() OVER (ORDER BY sum(amount) DESC) = 1",
        # Window deduplication must not collide across distinct ASTs (string literals or colon identifiers).
        "SELECT min(concat('a', 'b')) OVER () AS c1, "
        "min(concat('a::0:0:0:(),3::b')) OVER () AS c2 FROM (VALUES (1)) t(x)",
        'SELECT min(a."b:c") OVER () AS c1, min("a:b".c) OVER () AS c2 '
        'FROM (SELECT 10 AS "b:c") a, (SELECT 100 AS c) "a:b"',
        # Window and aggregate probes on the left-hand side of IN (subquery) in QUALIFY.
        "SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY id) IN (SELECT 1) ORDER BY id",
        "SELECT region, CAST(sum(amount) AS BIGINT) AS s FROM sales GROUP BY region "
        "QUALIFY sum(amount) IN (SELECT 25) AND row_number() OVER (ORDER BY region) >= 1 ORDER BY region",
        "SELECT region, count(*) AS c FROM sales GROUP BY region "
        "QUALIFY c IN (SELECT 3) AND row_number() OVER (ORDER BY region) >= 1 ORDER BY region",
        # Enclosing struct_pack field label must not prevent identical window calls from sharing one binding.
        "SELECT id, row_number() OVER () AS rn, row_number() OVER (ORDER BY id DESC) AS d "
        "FROM (VALUES (1), (2)) t(id) "
        "QUALIFY struct_extract(struct_pack(a := row_number() OVER ()), 'a') = 1",
        # Window materialized for a SELECT IN-subquery probe must be reused by QUALIFY
        # even when another window reorders rows.
        "SELECT id, row_number() OVER () IN (SELECT 1) AS keep, row_number() OVER (ORDER BY id DESC) AS d "
        "FROM (VALUES (1), (2)) t(id) QUALIFY keep",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, tbl in [("sales", sales), ("empty", empty), ("zero_div", zero_div), ("ord_win", ord_win)]:
            db.register(name, tbl)
            session.register(name, tbl)

        for sql in queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.column_names == want.column_names, sql
            assert got.to_pylist() == want.to_pylist(), sql

        # Unordered row_number() shared between SELECT and QUALIFY must run as one window
        # stage and return rn == 1 for every kept row.
        dedup_query = session.sql(
            "SELECT id, region, row_number() OVER (PARTITION BY region) AS rn FROM sales QUALIFY rn = 1"
        )
        assert dedup_query.explain().count("-> window") == 1
        dedup = pa.table(dedup_query.collect()).to_pylist()
        assert len(dedup) == 3
        assert all(r["rn"] == 1 for r in dedup)
        assert {r["region"] for r in dedup} == {"a", "b", None}

        # Error cases.
        error_cases = [
            ("SELECT id FROM sales QUALIFY id > 3",
             ValueError, "at least one window function"),
            ("SELECT id AS x, amount AS x, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY x = 1",
             ValueError, "ambiguous QUALIFY alias"),
            ("SELECT id, row_number() OVER (ORDER BY id) AS rn FROM sales QUALIFY sum(rn) OVER () > 0",
             ValueError, "window function is not allowed"),
            ("SELECT region, sum(amount) AS s FROM sales GROUP BY region "
             "QUALIFY amount > 15 AND row_number() OVER (ORDER BY region) = 1",
             ValueError, "must appear in the GROUP BY"),
            ("SELECT region, sum(amount) AS amount, row_number() OVER (ORDER BY region) AS rn "
             "FROM sales GROUP BY region QUALIFY amount > 15",
             ValueError, "must appear in the GROUP BY"),
            ("SELECT region, sum(amount) FROM sales GROUP BY region "
             "QUALIFY amount IN (SELECT 10) AND row_number() OVER (ORDER BY region) = 1",
             ValueError, "must appear in the GROUP BY"),
            ("SELECT id FROM sales o WHERE EXISTS ("
             "SELECT 1 FROM sales i WHERE i.region = o.region QUALIFY row_number() OVER (ORDER BY i.id) = 1)",
             NotImplementedError, "QUALIFY"),
            ("SELECT id FROM sales o WHERE EXISTS ("
             "SELECT row_number() OVER () AS rn QUALIFY o.id = 1)",
             NotImplementedError, "QUALIFY"),
            # Outer columns take precedence over inner SELECT aliases in DuckDB QUALIFY,
            # so this subquery is genuinely correlated and must not return a local-alias result.
            ("SELECT (SELECT row_number() OVER () AS rn QUALIFY rn = 1) AS r FROM (VALUES (99)) o(rn)",
             NotImplementedError, "QUALIFY"),
            ("SELECT id, (SELECT i.id FROM sales i WHERE i.region = o.region QUALIFY row_number() OVER (ORDER BY i.id) = 1) "
             "FROM sales o",
             NotImplementedError, "QUALIFY"),
            ("SELECT o.id FROM sales o WHERE (o.id, o.id) IN ("
             "SELECT i.id, i.id FROM sales i WHERE i.id = o.id QUALIFY row_number() OVER (ORDER BY i.id) > 1)",
             NotImplementedError, "QUALIFY"),
            ("SELECT o.id FROM sales o WHERE (o.id, o.id) NOT IN ("
             "SELECT i.id, i.id FROM sales i WHERE i.id = o.id QUALIFY row_number() OVER (ORDER BY i.id) > 1)",
             NotImplementedError, "QUALIFY"),
            ("SELECT o.id FROM sales o WHERE o.id > ANY ("
             "SELECT i.id - 1 FROM sales i WHERE i.id = o.id QUALIFY row_number() OVER (ORDER BY i.id) > 1)",
             NotImplementedError, "QUALIFY"),
            # Subqueries inside a window function or its specification are rejected with QUALIFY.
            ("SELECT id, lag(id + (SELECT 0)) OVER () AS p, row_number() OVER (ORDER BY id DESC) AS d "
             "FROM (VALUES (1), (2)) t(id) QUALIFY p IS NULL",
             NotImplementedError, "subquery inside a window function is not supported with QUALIFY"),
            ("SELECT id, lag(id + (SELECT 0), 1, 0) OVER () AS p, row_number() OVER (ORDER BY id DESC) AS d "
             "FROM (VALUES (1), (2), (3)) t(id) QUALIFY p = 0",
             NotImplementedError, "subquery inside a window function is not supported with QUALIFY"),
            ("SELECT id FROM sales QUALIFY row_number() OVER (ORDER BY (SELECT max(amount) FROM sales), id) = 1",
             NotImplementedError, "subquery inside a window function is not supported with QUALIFY"),
        ]
        for bad_sql, exc_type, pattern in error_cases:
            with pytest.raises(exc_type, match=pattern):
                session.sql(bad_sql).collect()
