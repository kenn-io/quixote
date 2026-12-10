"""SQL subquery semantics: IN/NOT IN and EXISTS/NOT EXISTS in expression contexts."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_subquery_marks_in_expressions_match_duckdb():
    import duckdb

    sales = pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6, 7, 8], pa.int64()),
        "qty": pa.array([20, 10, 2, 5, 1, 18, 10, 4], pa.int64()),
        "amount": pa.array([100, 50, 200, 150, 10, 80, 50, 300], pa.int64()),
        "team": pa.array(["a", "a", "b", "c", None, "b", "a", "d"], pa.string()),
        "rep": pa.array(["alice", "bob", "carol", None, "alice", "dave", "bob", None], pa.string()),
    })
    reps = pa.table({
        "rep": pa.array(["alice", "alice", "carol", "erin"], pa.string()),
        "team": pa.array(["a", "a", "b", "b"], pa.string()),
        "quota": pa.array([75, 120, 100, 50], pa.int64()),
    })
    reps_with_null = pa.table({
        "rep": pa.array(["alice", None, "carol", None], pa.string()),
        "team": pa.array(["a", "a", "b", "c"], pa.string()),
        "quota": pa.array([75, 120, 100, 50], pa.int64()),
    })
    empty_reps = pa.table({
        "rep": pa.array([], pa.string()),
        "team": pa.array([], pa.string()),
        "quota": pa.array([], pa.int64()),
    })
    empty_sales = sales.slice(0, 0)

    queries = [
        # Core examples from user workflows: IN/NOT IN/EXISTS/NOT EXISTS under OR and CASE.
        "SELECT count(*) AS n FROM sales WHERE qty > 15 OR rep IN (SELECT rep FROM reps WHERE team = 'a')",
        "SELECT id, CASE WHEN rep IN (SELECT rep FROM reps) THEN 1 ELSE 0 END AS hit FROM sales ORDER BY id",
        "SELECT count(*) AS n FROM sales s WHERE qty < 3 OR NOT EXISTS (SELECT 1 FROM reps r WHERE r.rep = s.rep)",
        # Uncorrelated IN/NOT IN 3VL: NULL on left, NULL in subquery, empty subquery, duplicates.
        "SELECT id, rep IN (SELECT rep FROM reps) AS m, rep NOT IN (SELECT rep FROM reps) AS nm FROM sales ORDER BY id",
        "SELECT id, rep IN (SELECT rep FROM reps_with_null) AS m, rep NOT IN (SELECT rep FROM reps_with_null) AS nm "
        "FROM sales ORDER BY id",
        "SELECT id, rep IN (SELECT rep FROM empty_reps) AS m, rep NOT IN (SELECT rep FROM empty_reps) AS nm "
        "FROM sales ORDER BY id",
        "SELECT id FROM sales WHERE NOT (qty > 15 OR rep IN (SELECT rep FROM reps_with_null)) ORDER BY id",
        "SELECT id FROM sales WHERE qty > 15 OR rep NOT IN (SELECT rep FROM reps_with_null) ORDER BY id",
        "SELECT id FROM sales WHERE NOT (rep NOT IN (SELECT rep FROM reps_with_null)) ORDER BY id",
        "SELECT id FROM sales WHERE qty > 15 OR rep NOT IN (SELECT rep FROM empty_reps) ORDER BY id",
        "SELECT id FROM sales WHERE NOT (rep IN (SELECT rep FROM empty_reps)) ORDER BY id",
        "SELECT id, (rep IN (SELECT rep FROM reps_with_null)) IS NULL AS is_u FROM sales ORDER BY id",
        "SELECT id, CASE WHEN rep IN (SELECT rep FROM reps_with_null) THEN 'yes' "
        "WHEN NOT (rep IN (SELECT rep FROM reps_with_null)) THEN 'no' ELSE 'null' END AS tag FROM sales ORDER BY id",
        "SELECT NULL IN (SELECT rep FROM reps) AS a, NULL IN (SELECT rep FROM empty_reps) AS b, "
        "NULL NOT IN (SELECT rep FROM empty_reps) AS c, NULL IN (SELECT NULL) AS d",
        # Uncorrelated EXISTS / NOT EXISTS in OR, NOT, CASE, SELECT.
        "SELECT id, EXISTS (SELECT 1 FROM reps) AS e1, NOT EXISTS (SELECT 1 FROM reps) AS ne1, "
        "EXISTS (SELECT 1 FROM empty_reps) AS e0, NOT EXISTS (SELECT 1 FROM empty_reps) AS ne0 FROM sales ORDER BY id",
        "SELECT id FROM sales WHERE qty > 15 OR EXISTS (SELECT 1 FROM empty_reps) ORDER BY id",
        "SELECT id FROM sales WHERE qty > 15 OR NOT EXISTS (SELECT 1 FROM empty_reps) ORDER BY id",
        "SELECT id FROM sales WHERE NOT (qty > 15 OR EXISTS (SELECT 1 FROM empty_reps)) ORDER BY id",
        # Correlated EXISTS / NOT EXISTS (equi-only, with residual, and global aggregate).
        "SELECT id, EXISTS (SELECT 1 FROM reps r WHERE r.rep = s.rep) AS e, "
        "NOT EXISTS (SELECT 1 FROM reps r WHERE r.rep = s.rep) AS ne FROM sales s ORDER BY id",
        "SELECT id FROM sales s WHERE qty < 3 OR EXISTS (SELECT 1 FROM reps r WHERE r.rep = s.rep AND r.quota > s.amount) "
        "ORDER BY id",
        "SELECT id, CASE WHEN EXISTS (SELECT 1 FROM reps r WHERE r.rep = s.rep AND r.quota > s.amount) THEN 1 ELSE 0 END AS c "
        "FROM sales s ORDER BY id",
        "SELECT id, NOT EXISTS (SELECT 1 FROM reps r WHERE r.rep = s.rep AND r.quota > s.amount) AS ne "
        "FROM sales s ORDER BY id",
        "SELECT id, EXISTS (SELECT count(*) FROM reps r WHERE r.rep = s.rep) AS e, "
        "NOT EXISTS (SELECT count(*) FROM reps r WHERE r.rep = s.rep) AS ne FROM sales s ORDER BY id",
        # Correlated IN / NOT IN (equi-only with NULLs/empty groups/duplicates, with residual, and global aggregate).
        "SELECT id, rep IN (SELECT r.rep FROM reps_with_null r WHERE r.team = s.team) AS m, "
        "rep NOT IN (SELECT r.rep FROM reps_with_null r WHERE r.team = s.team) AS nm FROM sales s ORDER BY id",
        "SELECT id FROM sales s WHERE qty > 15 OR rep IN (SELECT r.rep FROM reps_with_null r WHERE r.team = s.team) "
        "ORDER BY id",
        "SELECT id FROM sales s WHERE NOT (qty > 15 OR rep IN (SELECT r.rep FROM reps_with_null r WHERE r.team = s.team)) "
        "ORDER BY id",
        "SELECT id, rep IN (SELECT r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.amount) AS m, "
        "rep NOT IN (SELECT r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.amount) AS nm FROM sales s ORDER BY id",
        "SELECT id, rep IN (SELECT r.rep FROM reps_with_null r WHERE r.team = s.team AND r.quota >= s.amount) AS m, "
        "rep NOT IN (SELECT r.rep FROM reps_with_null r WHERE r.team = s.team AND r.quota >= s.amount) AS nm "
        "FROM sales s ORDER BY id",
        "SELECT id, amount IN (SELECT max(r.quota) FROM reps r WHERE r.team = s.team) AS m, "
        "amount NOT IN (SELECT max(r.quota) FROM reps r WHERE r.team = s.team) AS nm FROM sales s ORDER BY id",
        # HAVING, GROUP BY, aggregate probes, aggregate arguments, FILTER, ORDER BY.
        "SELECT team, count(*) AS c FROM sales GROUP BY team "
        "HAVING count(*) > 2 OR team IN (SELECT team FROM reps) ORDER BY team NULLS LAST",
        "SELECT team, count(*) AS c FROM sales GROUP BY team "
        "HAVING count(*) > 2 OR EXISTS (SELECT 1 FROM reps r WHERE r.team = sales.team) ORDER BY team NULLS LAST",
        "SELECT team, sum(amount) IN (SELECT quota FROM reps) AS hit FROM sales GROUP BY team ORDER BY team NULLS LAST",
        "SELECT team FROM sales GROUP BY team HAVING sum(amount) IN (SELECT quota FROM reps) OR count(*) > 2 "
        "ORDER BY team NULLS LAST",
        "SELECT sum(amount) IN (SELECT quota FROM reps) AS hit FROM sales",
        "SELECT sum(CASE WHEN rep IN (SELECT rep FROM reps WHERE team = 'a') THEN qty ELSE 0 END) AS s FROM sales",
        "SELECT count(*) FILTER (WHERE rep IN (SELECT rep FROM reps WHERE team = 'a')) AS c FROM sales",
        "SELECT id FROM sales ORDER BY (rep IN (SELECT rep FROM reps)) DESC NULLS LAST, id",
        "SELECT id, NULL IN (SELECT rep FROM reps) AS a, rep IN (SELECT NULL) AS b, "
        "rep IN (VALUES (NULL)) AS c, rep IN (SELECT NULL FROM reps) AS d, "
        "rep NOT IN (SELECT NULL FROM empty_reps) AS e FROM sales ORDER BY id",
        "SELECT id FROM sales WHERE rep IN (SELECT NULL) ORDER BY id",
        "SELECT id FROM sales WHERE rep IN (SELECT NULL FROM reps) ORDER BY id",
        "SELECT id FROM sales WHERE rep NOT IN (SELECT NULL FROM reps) ORDER BY id",
        "SELECT s.id FROM sales s JOIN reps r ON s.team = r.team WHERE s.rep IN (SELECT NULL) ORDER BY s.id",
        "SELECT s.id FROM sales s CROSS JOIN reps r WHERE s.rep IN (SELECT NULL) ORDER BY s.id",
        "SELECT s.id FROM sales s JOIN reps r ON s.team = r.team WHERE s.rep IN (SELECT NULL FROM reps) ORDER BY s.id",
        # Top-level correlated NOT IN with non-equality residual (and NOT (rep IN ...)).
        "SELECT id FROM sales s WHERE rep NOT IN "
        "(SELECT r.rep FROM reps_with_null r WHERE r.team = s.team AND r.quota > s.qty) ORDER BY id",
        "SELECT id FROM sales s WHERE NOT (rep IN "
        "(SELECT r.rep FROM reps_with_null r WHERE r.team = s.team AND r.quota > s.qty)) ORDER BY id",
        # Multiple subqueries in one expression, nested probe, empty outer table, cross-type coercion.
        "SELECT id FROM sales s WHERE rep IN (SELECT rep FROM reps WHERE team = 'a') "
        "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.amount) ORDER BY id",
        "SELECT id, (rep IN (SELECT rep FROM reps)) IN (SELECT TRUE) AS nested FROM sales ORDER BY id",
        "SELECT id, rep IN (SELECT rep FROM reps) AS m, EXISTS (SELECT 1 FROM reps) AS e FROM empty_sales ORDER BY id",
        "SELECT id, CAST(qty AS INT) IN (SELECT quota FROM reps) AS m FROM sales ORDER BY id",
        # GROUP BY subquery key (positional), COUNT(DISTINCT CASE WHEN ...), UNION ALL / VALUES / LIMIT in subquery,
        # and multi-table join with OR subquery.
        "SELECT rep IN (SELECT rep FROM reps_with_null) AS in_reps, count(*) AS c FROM sales "
        "GROUP BY 1 ORDER BY in_reps NULLS LAST",
        "SELECT count(DISTINCT CASE WHEN rep IN (SELECT rep FROM reps) THEN team END) AS d FROM sales",
        "SELECT id, rep IN (SELECT 'alice' UNION ALL SELECT NULL) AS u, "
        "rep IN (VALUES ('carol'), (NULL)) AS v, "
        "rep IN (SELECT rep FROM reps ORDER BY rep LIMIT 1) AS l FROM sales ORDER BY id",
        "SELECT s1.id FROM sales s1 JOIN sales s2 ON s1.id = s2.id "
        "WHERE s1.qty > 15 OR s1.rep IN (SELECT r.rep FROM reps r WHERE r.team = s2.team) ORDER BY s1.id",
        # Window functions inside IN probes in SELECT and ORDER BY (uncorrelated and correlated).
        "SELECT row_number() OVER (ORDER BY x) IN (SELECT 1) AS r FROM (VALUES (1), (2)) t(x)",
        "SELECT id, (row_number() OVER (ORDER BY id) * 25) IN (SELECT r.quota FROM reps r WHERE r.team = s.team) AS r "
        "FROM sales s ORDER BY id",
        "SELECT id FROM sales ORDER BY (row_number() OVER (ORDER BY id) IN (SELECT 1)) DESC, id",
    ]

    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s, duckdb.connect() as db:
        for name, tbl in [("sales", sales), ("reps", reps), ("reps_with_null", reps_with_null),
                          ("empty_reps", empty_reps), ("empty_sales", empty_sales)]:
            s.register(name, tbl)
            db.register(name, tbl)
        for sql in queries:
            got = pa.table(s.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.to_pylist() == want.to_pylist(), f"mismatch on: {sql}"

        # Ungrouped column in an IN subquery probe inside HAVING is still rejected.
        with pytest.raises(ValueError, match="GROUP BY"):
            s.sql("SELECT team FROM sales GROUP BY team HAVING count(*) > 2 OR rep IN (SELECT rep FROM reps)").collect()
        # Window functions inside WHERE and GROUP BY IN probes remain rejected.
        with pytest.raises(ValueError, match="window function"):
            s.sql("SELECT id FROM sales WHERE row_number() OVER (ORDER BY id) IN (SELECT 1)").collect()
        with pytest.raises(ValueError, match="window function"):
            s.sql("SELECT count(*) FROM sales GROUP BY row_number() OVER (ORDER BY id) IN (SELECT 1)").collect()
        # Scalar subqueries inside OR/NOT/CASE remain rejected.
        with pytest.raises(NotImplementedError, match="scalar subquery inside OR/NOT/CASE"):
            s.sql("SELECT id FROM sales WHERE qty > 15 OR (SELECT count(*) FROM reps) > 0").collect()
        # DELETE accepts OR/IN subqueries in WHERE and keeps rows where the predicate is FALSE or NULL.
        s.execute("CREATE TABLE sales_mut AS SELECT * FROM sales")
        s.execute("DELETE FROM sales_mut WHERE qty > 15 OR rep IN (SELECT rep FROM reps WHERE team = 'a')")
        got_del = pa.table(s.sql("SELECT id FROM sales_mut ORDER BY id").collect()).to_pylist()
        db.execute("CREATE TABLE sales_mut AS SELECT * FROM sales")
        db.execute("DELETE FROM sales_mut WHERE qty > 15 OR rep IN (SELECT rep FROM reps WHERE team = 'a')")
        want_del = db.sql("SELECT id FROM sales_mut ORDER BY id").to_arrow_table().to_pylist()
        assert got_del == want_del

        # Swapped-join paths (outer smaller than inner) across uncorrelated, correlated equi, and
        # correlated non-equality IN/NOT IN and EXISTS/NOT EXISTS marks.
        small_outer = pa.table({
            "id": pa.array([1, 2, 3], pa.int64()),
            "team": pa.array(["a", "b", None], pa.string()),
            "rep": pa.array(["r1", None, "r99"], pa.string()),
            "amount": pa.array([50, 100, 10], pa.int64()),
        })
        large_inner = pa.table({
            "rep": pa.array([f"r{i}" if i % 5 != 0 else None for i in range(30)], pa.string()),
            "team": pa.array(["a" if i % 2 == 0 else "b" for i in range(30)], pa.string()),
            "quota": pa.array([i * 10 for i in range(30)], pa.int64()),
        })
        s.register("small_outer", small_outer)
        s.register("large_inner", large_inner)
        db.register("small_outer", small_outer)
        db.register("large_inner", large_inner)
        swapped_queries = [
            "SELECT id, rep IN (SELECT rep FROM large_inner) AS m, rep NOT IN (SELECT rep FROM large_inner) AS nm "
            "FROM small_outer ORDER BY id",
            "SELECT id, rep IN (SELECT r.rep FROM large_inner r WHERE r.team = o.team) AS m, "
            "rep NOT IN (SELECT r.rep FROM large_inner r WHERE r.team = o.team) AS nm FROM small_outer o ORDER BY id",
            "SELECT id, EXISTS (SELECT 1 FROM large_inner r WHERE r.team = o.team) AS e, "
            "NOT EXISTS (SELECT 1 FROM large_inner r WHERE r.team = o.team) AS ne FROM small_outer o ORDER BY id",
            "SELECT id, rep IN (SELECT r.rep FROM large_inner r WHERE r.team = o.team AND r.quota > o.amount) AS m, "
            "rep NOT IN (SELECT r.rep FROM large_inner r WHERE r.team = o.team AND r.quota > o.amount) AS nm "
            "FROM small_outer o ORDER BY id",
            "SELECT id, EXISTS (SELECT 1 FROM large_inner r WHERE r.team = o.team AND r.quota > o.amount) AS e, "
            "NOT EXISTS (SELECT 1 FROM large_inner r WHERE r.team = o.team AND r.quota > o.amount) AS ne "
            "FROM small_outer o ORDER BY id",
        ]
        for sql in swapped_queries:
            got = pa.table(s.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.to_pylist() == want.to_pylist(), f"swapped-join mismatch on: {sql}"

        # Structural plan-size guard: multiple correlated non-equality marks must scale linearly,
        # not exponentially (no duplicated outer subplan per mark).
        three_in = s.sql(
            "SELECT count(*) AS n FROM sales s WHERE qty > 100 "
            "OR rep IN (SELECT r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 0) "
            "OR rep IN (SELECT r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 1) "
            "OR rep IN (SELECT r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 2)"
        )
        assert three_in.explain().count("join (") == 3
        assert three_in.explain().count("table") == 4
        assert pa.table(three_in.collect()).to_pylist() == db.sql(
            "SELECT count(*) AS n FROM sales s WHERE qty > 100 "
            "OR rep IN (SELECT r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 0) "
            "OR rep IN (SELECT r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 1) "
            "OR rep IN (SELECT r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 2)"
        ).to_arrow_table().to_pylist()

        three_ex = s.sql(
            "SELECT count(*) AS n FROM sales s WHERE qty > 100 "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 0) "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 1) "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 2)"
        )
        assert three_ex.explain().count("join (") == 3
        assert three_ex.explain().count("table") == 4
        assert pa.table(three_ex.collect()).to_pylist() == db.sql(
            "SELECT count(*) AS n FROM sales s WHERE qty > 100 "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 0) "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 1) "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.amount + 2)"
        ).to_arrow_table().to_pylist()
