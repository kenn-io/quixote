"""SQL subquery semantics: IN/NOT IN and EXISTS/NOT EXISTS in expression contexts."""
from decimal import Decimal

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


def test_quantified_any_all_subqueries_match_duckdb():
    import datetime
    import duckdb

    sales = pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6, 7], pa.int64()),
        "qty": pa.array([20, 10, 2, 5, 1, 18, 10], pa.int64()),
        "amount": pa.array([150, 100, 75, 50, None, 120, 200], pa.int64()),
        "team": pa.array(["a", "a", "b", "c", None, "b", "d"], pa.string()),
        "rep": pa.array(["alice", "bob", "carol", None, "alice", "dave", "erin"], pa.string()),
    })
    reps = pa.table({
        "rep": pa.array(["alice", "alice", "carol", "erin"], pa.string()),
        "team": pa.array(["a", "a", "b", "b"], pa.string()),
        "quota": pa.array([75, 120, 100, 50], pa.int64()),
    })
    reps_with_null = pa.table({
        "rep": pa.array(["alice", None, "carol", None], pa.string()),
        "team": pa.array(["a", "a", "b", "c"], pa.string()),
        "quota": pa.array([75, None, 100, None], pa.int64()),
    })
    empty_reps = pa.table({
        "rep": pa.array([], pa.string()),
        "team": pa.array([], pa.string()),
        "quota": pa.array([], pa.int64()),
    })
    empty_sales = sales.slice(0, 0)
    typed = pa.table({
        "id": pa.array([1, 2, 3, 4], pa.int64()),
        "f": pa.array([1.0, float("nan"), -2.5, None], pa.float64()),
        "d": pa.array([datetime.date(2024, 1, 1), datetime.date(2024, 6, 1), None, datetime.date(2024, 12, 1)]),
        "b": pa.array([True, False, None, True], pa.bool_()),
        "dec": pa.array([Decimal("10.00"), Decimal("20.50"), None, Decimal("5.25")], pa.decimal128(10, 2)),
    })
    typed_sub = pa.table({
        "f": pa.array([1.0, float("nan")], pa.float64()),
        "d": pa.array([datetime.date(2024, 6, 1), datetime.date(2024, 1, 1)]),
        "b": pa.array([False, True], pa.bool_()),
        "dec": pa.array([Decimal("10.00"), Decimal("15.00")], pa.decimal128(10, 2)),
    })

    queries = [
        # Core examples: > ALL, = ANY, < SOME in WHERE, OR, NOT, CASE, SELECT, HAVING.
        "SELECT count(*) AS n FROM sales WHERE amount > ALL (SELECT quota FROM reps)",
        "SELECT count(*) AS n FROM sales WHERE amount = ANY (SELECT quota FROM reps)",
        "SELECT count(*) AS n FROM sales WHERE amount < SOME (SELECT quota FROM reps)",
        "SELECT count(*) AS n FROM sales WHERE amount <> ALL (SELECT quota FROM reps)",
        # All 6 operators with ANY/SOME and ALL over clean, null-bearing, and empty subqueries.
        "SELECT id, amount > ALL (SELECT quota FROM reps) AS gt_all, amount >= ALL (SELECT quota FROM reps) AS ge_all, "
        "amount < ALL (SELECT quota FROM reps) AS lt_all, amount <= ALL (SELECT quota FROM reps) AS le_all, "
        "amount = ALL (SELECT quota FROM reps) AS eq_all, amount <> ALL (SELECT quota FROM reps) AS ne_all "
        "FROM sales ORDER BY id",
        "SELECT id, amount > ANY (SELECT quota FROM reps) AS gt_any, amount >= SOME (SELECT quota FROM reps) AS ge_any, "
        "amount < ANY (SELECT quota FROM reps) AS lt_any, amount <= SOME (SELECT quota FROM reps) AS le_any, "
        "amount = ANY (SELECT quota FROM reps) AS eq_any, amount != ANY (SELECT quota FROM reps) AS ne_any "
        "FROM sales ORDER BY id",
        # Subquery containing NULL: counterexample still makes ALL FALSE, witness still makes ANY TRUE, else NULL.
        "SELECT id, amount > ALL (SELECT quota FROM reps_with_null) AS gt_all, "
        "amount >= ALL (SELECT quota FROM reps_with_null) AS ge_all, "
        "amount < ALL (SELECT quota FROM reps_with_null) AS lt_all, "
        "amount <= ALL (SELECT quota FROM reps_with_null) AS le_all, "
        "amount = ALL (SELECT quota FROM reps_with_null) AS eq_all, "
        "amount != ALL (SELECT quota FROM reps_with_null) AS ne_all FROM sales ORDER BY id",
        "SELECT id, amount > ANY (SELECT quota FROM reps_with_null) AS gt_any, "
        "amount >= ANY (SELECT quota FROM reps_with_null) AS ge_any, "
        "amount < ANY (SELECT quota FROM reps_with_null) AS lt_any, "
        "amount <= ANY (SELECT quota FROM reps_with_null) AS le_any, "
        "amount = ANY (SELECT quota FROM reps_with_null) AS eq_any, "
        "amount <> ANY (SELECT quota FROM reps_with_null) AS ne_any FROM sales ORDER BY id",
        # Empty subquery: ALL is TRUE (even for NULL left), ANY/SOME is FALSE (even for NULL left).
        "SELECT id, amount > ALL (SELECT quota FROM empty_reps) AS gt_all, "
        "amount = ALL (SELECT quota FROM empty_reps) AS eq_all, "
        "amount <> ALL (SELECT quota FROM empty_reps) AS ne_all, "
        "amount > ANY (SELECT quota FROM empty_reps) AS gt_any, "
        "amount = SOME (SELECT quota FROM empty_reps) AS eq_any, "
        "amount != ANY (SELECT quota FROM empty_reps) AS ne_any FROM sales ORDER BY id",
        "SELECT NULL > ALL (SELECT quota FROM empty_reps) AS a, NULL > ALL (SELECT quota FROM reps) AS b, "
        "NULL < ANY (SELECT quota FROM empty_reps) AS c, NULL = ANY (SELECT quota FROM reps) AS d, "
        "amount > ALL (SELECT NULL FROM reps) AS e, amount > ALL (SELECT NULL FROM empty_reps) AS f "
        "FROM sales ORDER BY id",
        # Single-value subquery for = ALL and != ANY edge cases.
        "SELECT id, amount = ALL (SELECT 100) AS eq_all, amount != ANY (SELECT 100) AS ne_any, "
        "amount = ALL (SELECT 100 UNION ALL SELECT NULL) AS eq_all_n, "
        "amount != ANY (SELECT 100 UNION ALL SELECT NULL) AS ne_any_n FROM sales ORDER BY id",
        # Under OR, NOT, CASE in WHERE and SELECT.
        "SELECT id FROM sales WHERE qty > 15 OR amount > ALL (SELECT quota FROM reps_with_null) ORDER BY id",
        "SELECT id FROM sales WHERE NOT (amount > ALL (SELECT quota FROM reps_with_null)) ORDER BY id",
        "SELECT id FROM sales WHERE NOT (qty > 15 OR amount < ANY (SELECT quota FROM reps_with_null)) ORDER BY id",
        "SELECT id, CASE WHEN amount >= ALL (SELECT quota FROM reps) THEN 'top' "
        "WHEN amount = ANY (SELECT quota FROM reps) THEN 'exact' ELSE 'other' END AS tier FROM sales ORDER BY id",
        # Correlated ANY/ALL: equi-only (with nulls, empty groups, duplicates), residual, and global aggregate.
        "SELECT id, amount > ALL (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team) AS gt_all, "
        "amount <= ANY (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team) AS le_any, "
        "amount = ALL (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team) AS eq_all, "
        "amount != ANY (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team) AS ne_any, "
        "amount = ANY (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team) AS eq_any, "
        "amount <> ALL (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team) AS ne_all "
        "FROM sales s ORDER BY id",
        "SELECT id FROM sales s WHERE amount > ALL (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team) "
        "ORDER BY id",
        "SELECT id FROM sales s WHERE amount <> ALL (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team) "
        "ORDER BY id",
        "SELECT id FROM sales s WHERE amount <> ALL (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team AND r.rep IS DISTINCT FROM s.rep) "
        "ORDER BY id",
        "SELECT id FROM sales s WHERE qty > 15 OR amount < SOME (SELECT r.quota FROM reps r WHERE r.team = s.team) "
        "ORDER BY id",
        "SELECT id, amount > ALL (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team AND r.rep IS DISTINCT FROM s.rep) AS gt_all, "
        "amount < ANY (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team AND r.rep IS DISTINCT FROM s.rep) AS lt_any, "
        "amount = ANY (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team AND r.rep IS DISTINCT FROM s.rep) AS eq_any, "
        "amount <> ALL (SELECT r.quota FROM reps_with_null r WHERE r.team = s.team AND r.rep IS DISTINCT FROM s.rep) AS ne_all "
        "FROM sales s ORDER BY id",
        "SELECT id, amount > ALL (SELECT max(r.quota) FROM reps r WHERE r.team = s.team) AS gt_all, "
        "amount = ANY (SELECT max(r.quota) FROM reps r WHERE r.team = s.team) AS eq_any FROM sales s ORDER BY id",
        # HAVING, GROUP BY, aggregate probes, aggregate arguments, empty outer table.
        "SELECT team, sum(amount) AS total FROM sales GROUP BY team "
        "HAVING sum(amount) > ALL (SELECT quota FROM reps) ORDER BY team NULLS LAST",
        "SELECT team, sum(amount) > ALL (SELECT quota FROM reps) AS above FROM sales GROUP BY team "
        "ORDER BY team NULLS LAST",
        "SELECT sum(amount) > ALL (SELECT quota FROM reps) AS above FROM sales",
        "SELECT sum(CASE WHEN amount >= ALL (SELECT quota FROM reps) THEN qty ELSE 0 END) AS s FROM sales",
        "SELECT count(*) FILTER (WHERE amount > ALL (SELECT quota FROM reps)) AS c FROM sales",
        "SELECT team, sum(amount) AS total FROM sales GROUP BY team "
        "HAVING sum(amount) > ALL (SELECT r.quota FROM reps r WHERE r.team = sales.team AND r.rep <> sales.team) "
        "OR count(*) > 2 ORDER BY team NULLS LAST",
        "SELECT id, amount > ALL (SELECT quota FROM reps) AS m FROM empty_sales ORDER BY id",
        # Non-integer types: Float64 with NaN, Date, Boolean, Decimal128, Utf8.
        "SELECT id, f > ALL (SELECT f FROM typed_sub) AS f_gt, f <= ALL (SELECT f FROM typed_sub) AS f_le, "
        "f = ANY (SELECT f FROM typed_sub) AS f_eq, "
        "d >= ALL (SELECT d FROM typed_sub) AS d_ge, d < ANY (SELECT d FROM typed_sub) AS d_lt, "
        "b = ALL (SELECT b FROM typed_sub) AS b_eq, b != ANY (SELECT b FROM typed_sub) AS b_ne, "
        "dec > ALL (SELECT dec FROM typed_sub) AS dec_gt, dec <= ANY (SELECT dec FROM typed_sub) AS dec_le "
        "FROM typed ORDER BY id",
        "SELECT id, rep >= ALL (SELECT rep FROM reps) AS s_ge, rep < SOME (SELECT rep FROM reps) AS s_lt "
        "FROM sales ORDER BY id",
        # Window functions inside ANY/ALL probes in SELECT and ORDER BY.
        "SELECT row_number() OVER (ORDER BY x) = ANY (SELECT 1) AS eq_any, "
        "row_number() OVER (ORDER BY x) > ALL (SELECT 0) AS gt_all FROM (VALUES (1), (2)) t(x)",
        "SELECT id FROM sales ORDER BY (row_number() OVER (ORDER BY id) = ANY (SELECT 1)) DESC, id",
        "SELECT id, (row_number() OVER (ORDER BY id) * 25) <= ANY (SELECT r.quota FROM reps r WHERE r.team = s.team) AS r "
        "FROM sales s ORDER BY id",
    ]

    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s, duckdb.connect() as db:
        for name, tbl in [("sales", sales), ("reps", reps), ("reps_with_null", reps_with_null),
                          ("empty_reps", empty_reps), ("empty_sales", empty_sales),
                          ("typed", typed), ("typed_sub", typed_sub)]:
            s.register(name, tbl)
            db.register(name, tbl)
        for sql in queries:
            got = pa.table(s.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.to_pylist() == want.to_pylist(), f"mismatch on: {sql}"

        # Window functions inside WHERE and GROUP BY ANY/ALL probes remain rejected.
        with pytest.raises(ValueError, match="window function"):
            s.sql("SELECT id FROM sales WHERE row_number() OVER (ORDER BY id) = ANY (SELECT 1)").collect()
        with pytest.raises(ValueError, match="window function"):
            s.sql("SELECT count(*) FROM sales GROUP BY row_number() OVER (ORDER BY id) > ALL (SELECT 0)").collect()
        # Non-subquery ANY/ALL raises NotImplementedError cleanly.
        with pytest.raises(NotImplementedError):
            s.sql("SELECT amount = ANY (1, 2) FROM sales").collect()
        # Multi-column subquery in ANY/ALL raises ValueError (uncorrelated and correlated).
        with pytest.raises(ValueError, match="1 column"):
            s.sql("SELECT amount > ALL (SELECT quota, rep FROM reps) FROM sales").collect()
        with pytest.raises(ValueError, match="1 column"):
            s.sql("SELECT amount > ALL (SELECT r.quota, r.rep FROM reps r WHERE r.team = s.team) FROM sales s").collect()

        # Swapped-join paths (outer smaller than inner) for correlated ANY/ALL (equi and residual).
        small_outer = pa.table({
            "id": pa.array([1, 2, 3], pa.int64()),
            "team": pa.array(["a", "b", None], pa.string()),
            "amount": pa.array([50, 150, None], pa.int64()),
        })
        large_inner = pa.table({
            "team": pa.array(["a" if i % 2 == 0 else "b" for i in range(30)], pa.string()),
            "quota": pa.array([None if i % 7 == 0 else i * 10 for i in range(30)], pa.int64()),
            "flag": pa.array([i % 3 for i in range(30)], pa.int64()),
        })
        s.register("small_outer", small_outer)
        s.register("large_inner", large_inner)
        db.register("small_outer", small_outer)
        db.register("large_inner", large_inner)
        for sql in [
            "SELECT id, amount > ALL (SELECT r.quota FROM large_inner r WHERE r.team = o.team) AS gt_all, "
            "amount = ANY (SELECT r.quota FROM large_inner r WHERE r.team = o.team) AS eq_any, "
            "amount <> ALL (SELECT r.quota FROM large_inner r WHERE r.team = o.team) AS ne_all "
            "FROM small_outer o ORDER BY id",
            "SELECT id, amount > ALL (SELECT r.quota FROM large_inner r WHERE r.team = o.team AND r.flag < o.id) AS gt_all, "
            "amount <= ANY (SELECT r.quota FROM large_inner r WHERE r.team = o.team AND r.flag < o.id) AS le_any "
            "FROM small_outer o ORDER BY id",
        ]:
            assert pa.table(s.sql(sql).collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist(), sql

        # Multiple correlated non-equality ANY/ALL marks scale linearly in plan size and match DuckDB.
        three_all_sql = (
            "SELECT count(*) AS n FROM sales s WHERE qty > 100 "
            "OR amount > ALL (SELECT r.quota FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 0) "
            "OR amount > ALL (SELECT r.quota FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 1) "
            "OR amount > ALL (SELECT r.quota FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 2)"
        )
        three_all = s.sql(three_all_sql)
        assert three_all.explain().count("join (") == 3
        assert pa.table(three_all.collect()).to_pylist() == db.sql(three_all_sql).to_arrow_table().to_pylist()


def test_tuple_in_subqueries_and_lists_match_duckdb():
    import duckdb

    sales = pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6, 7, 8], pa.int64()),
        "qty": pa.array([20, 10, 2, 5, 1, 18, 10, 4], pa.int64()),
        "region": pa.array(["north", "north", "south", "north", None, None, "south", "east"], pa.string()),
        "rep": pa.array(["alice", "bob", "carol", None, "alice", None, None, "dave"], pa.string()),
        "team": pa.array(["a", "a", "b", "a", "a", "c", "b", "d"], pa.string()),
    })
    reps = pa.table({
        "rep": pa.array(["alice", "alice", "carol", "erin"], pa.string()),
        "region": pa.array(["north", "north", "south", "north"], pa.string()),
        "team": pa.array(["a", "a", "b", "b"], pa.string()),
        "quota": pa.array([75, 120, 100, 50], pa.int64()),
    })
    reps_partial_null = pa.table({
        "rep": pa.array(["alice", None, "carol", None], pa.string()),
        "region": pa.array(["north", "north", None, None], pa.string()),
        "team": pa.array(["a", "a", "b", "c"], pa.string()),
        "quota": pa.array([75, 120, 100, 50], pa.int64()),
    })
    reps_one_null_coord = pa.table({
        "rep": pa.array([None], pa.string()),
        "region": pa.array(["north"], pa.string()),
    })
    empty_reps = pa.table({
        "rep": pa.array([], pa.string()),
        "region": pa.array([], pa.string()),
        "team": pa.array([], pa.string()),
        "quota": pa.array([], pa.int64()),
    })
    empty_sales = sales.slice(0, 0)

    queries = [
        # Core example: top-level WHERE tuple IN subquery.
        "SELECT count(*) AS n FROM sales WHERE (region, rep) IN (SELECT 'north', rep FROM reps)",
        "SELECT id FROM sales WHERE (region, rep) IN (SELECT region, rep FROM reps) ORDER BY id",
        "SELECT id FROM sales WHERE (region, rep) NOT IN (SELECT region, rep FROM reps) ORDER BY id",
        # Partial-NULL 3VL hazards:
        #   ('south', 'carol') vs ('north', NULL) -> FALSE (first coord disagrees -> NOT IN is TRUE!)
        #   ('north', 'bob') vs ('north', NULL) -> NULL (first coord matches, second is NULL -> NOT IN is NULL!)
        #   ('east', NULL) vs ('north', 'alice') -> FALSE (first coord disagrees -> NOT IN is TRUE!)
        #   ('north', NULL) vs ('north', 'alice') -> NULL (first coord matches, second is NULL!)
        "SELECT id, (region, rep) IN (SELECT region, rep FROM reps) AS m, "
        "(region, rep) NOT IN (SELECT region, rep FROM reps) AS nm FROM sales ORDER BY id",
        "SELECT id, (region, rep) IN (SELECT region, rep FROM reps_one_null_coord) AS m, "
        "(region, rep) NOT IN (SELECT region, rep FROM reps_one_null_coord) AS nm FROM sales ORDER BY id",
        "SELECT id, (region, rep) IN (SELECT region, rep FROM reps_partial_null) AS m, "
        "(region, rep) NOT IN (SELECT region, rep FROM reps_partial_null) AS nm FROM sales ORDER BY id",
        "SELECT id FROM sales WHERE (region, rep) NOT IN (SELECT region, rep FROM reps_one_null_coord) ORDER BY id",
        "SELECT id FROM sales WHERE (region, rep) NOT IN (SELECT region, rep FROM reps_partial_null) ORDER BY id",
        # Empty subquery: (NULL, NULL) IN empty is FALSE, NOT IN empty is TRUE.
        "SELECT id, (region, rep) IN (SELECT region, rep FROM empty_reps) AS m, "
        "(region, rep) NOT IN (SELECT region, rep FROM empty_reps) AS nm FROM sales ORDER BY id",
        "SELECT id FROM sales WHERE (region, rep) NOT IN (SELECT region, rep FROM empty_reps) ORDER BY id",
        # Untyped NULL in subquery column.
        "SELECT id, (region, rep) IN (SELECT 'north', NULL FROM reps) AS m, "
        "(region, rep) NOT IN (SELECT 'north', NULL FROM reps) AS nm FROM sales ORDER BY id",
        # Tuple IN inside OR, NOT, CASE, SELECT.
        "SELECT id FROM sales WHERE qty > 15 OR (region, rep) IN (SELECT 'north', rep FROM reps) ORDER BY id",
        "SELECT id FROM sales WHERE NOT (qty > 15 OR (region, rep) IN (SELECT region, rep FROM reps_one_null_coord)) "
        "ORDER BY id",
        "SELECT id, CASE WHEN (region, rep) IN (SELECT region, rep FROM reps_one_null_coord) THEN 'yes' "
        "WHEN (region, rep) NOT IN (SELECT region, rep FROM reps_one_null_coord) THEN 'no' ELSE 'null' END AS tag "
        "FROM sales ORDER BY id",
        # 3-element tuple IN / NOT IN with partial NULLs.
        "SELECT id, (region, rep, team) IN (SELECT region, rep, team FROM reps_partial_null) AS m, "
        "(region, rep, team) NOT IN (SELECT region, rep, team FROM reps_partial_null) AS nm FROM sales ORDER BY id",
        # HAVING, GROUP BY, aggregate probes, aggregate arguments, empty outer table.
        "SELECT team, sum(qty) AS total FROM sales GROUP BY team "
        "HAVING (team, sum(qty)) IN (SELECT team, quota FROM reps) OR count(*) > 2 ORDER BY team NULLS LAST",
        "SELECT team, (team, count(*)) IN (SELECT team, 2 FROM reps) AS hit FROM sales GROUP BY team "
        "ORDER BY team NULLS LAST",
        "SELECT sum(CASE WHEN (region, rep) IN (SELECT region, rep FROM reps) THEN qty ELSE 0 END) AS s FROM sales",
        "SELECT id, (region, rep) IN (SELECT region, rep FROM reps) AS m FROM empty_sales ORDER BY id",
    ]

    # DuckDB 2.0.1 does not implement correlated multi-column IN; compare Quixote's correlated
    # tuple IN / NOT IN against DuckDB evaluating the SQL-standard 3VL definition via EXISTS.
    correlated_pairs = [
        # Tuple IN value list uses PostgreSQL / SQL-standard 3VL (matching IN (SELECT ...)),
        # whereas DuckDB compares tuple value lists as structs with IS NOT DISTINCT FROM on nulls.
        (
            "SELECT id, (region, rep) IN (('north', 'alice'), ('south', NULL)) AS m, "
            "(region, rep) NOT IN (('north', 'alice'), ('south', NULL)) AS nm FROM sales ORDER BY id",
            "SELECT id, (region, rep) IN (SELECT 'north', 'alice' UNION ALL SELECT 'south', NULL) AS m, "
            "(region, rep) NOT IN (SELECT 'north', 'alice' UNION ALL SELECT 'south', NULL) AS nm FROM sales ORDER BY id",
        ),
        (
            "SELECT id FROM sales s WHERE (s.region, s.rep) IN "
            "(SELECT r.region, r.rep FROM reps r WHERE r.team = s.team) ORDER BY id",
            "SELECT id FROM sales s WHERE EXISTS "
            "(SELECT 1 FROM reps r WHERE r.team = s.team AND s.region = r.region AND s.rep = r.rep) ORDER BY id",
        ),
        (
            "SELECT id FROM sales s WHERE (s.region, s.rep) NOT IN "
            "(SELECT r.region, r.rep FROM reps_partial_null r WHERE r.team = s.team) ORDER BY id",
            "SELECT id FROM sales s WHERE NOT EXISTS "
            "(SELECT 1 FROM reps_partial_null r WHERE r.team = s.team "
            "AND (s.region IS NULL OR r.region IS NULL OR s.region = r.region) "
            "AND (s.rep IS NULL OR r.rep IS NULL OR s.rep = r.rep)) ORDER BY id",
        ),
        (
            "SELECT id, (s.region, s.rep) IN (SELECT r.region, r.rep FROM reps_partial_null r WHERE r.team = s.team) AS m, "
            "(s.region, s.rep) NOT IN (SELECT r.region, r.rep FROM reps_partial_null r WHERE r.team = s.team) AS nm "
            "FROM sales s ORDER BY id",
            "SELECT id, "
            "CASE WHEN EXISTS (SELECT 1 FROM reps_partial_null r WHERE r.team = s.team AND s.region = r.region AND s.rep = r.rep) THEN TRUE "
            "WHEN EXISTS (SELECT 1 FROM reps_partial_null r WHERE r.team = s.team "
            "AND (s.region IS NULL OR r.region IS NULL OR s.region = r.region) "
            "AND (s.rep IS NULL OR r.rep IS NULL OR s.rep = r.rep)) THEN NULL ELSE FALSE END AS m, "
            "NOT (CASE WHEN EXISTS (SELECT 1 FROM reps_partial_null r WHERE r.team = s.team AND s.region = r.region AND s.rep = r.rep) THEN TRUE "
            "WHEN EXISTS (SELECT 1 FROM reps_partial_null r WHERE r.team = s.team "
            "AND (s.region IS NULL OR r.region IS NULL OR s.region = r.region) "
            "AND (s.rep IS NULL OR r.rep IS NULL OR s.rep = r.rep)) THEN NULL ELSE FALSE END) AS nm "
            "FROM sales s ORDER BY id",
        ),
        (
            "SELECT id, (s.region, s.rep) IN "
            "(SELECT r.region, r.rep FROM reps_partial_null r WHERE r.team = s.team AND r.quota > s.qty * 5) AS m, "
            "(s.region, s.rep) NOT IN "
            "(SELECT r.region, r.rep FROM reps_partial_null r WHERE r.team = s.team AND r.quota > s.qty * 5) AS nm "
            "FROM sales s ORDER BY id",
            "SELECT id, "
            "CASE WHEN EXISTS (SELECT 1 FROM reps_partial_null r WHERE r.team = s.team AND r.quota > s.qty * 5 AND s.region = r.region AND s.rep = r.rep) THEN TRUE "
            "WHEN EXISTS (SELECT 1 FROM reps_partial_null r WHERE r.team = s.team AND r.quota > s.qty * 5 "
            "AND (s.region IS NULL OR r.region IS NULL OR s.region = r.region) "
            "AND (s.rep IS NULL OR r.rep IS NULL OR s.rep = r.rep)) THEN NULL ELSE FALSE END AS m, "
            "NOT (CASE WHEN EXISTS (SELECT 1 FROM reps_partial_null r WHERE r.team = s.team AND r.quota > s.qty * 5 AND s.region = r.region AND s.rep = r.rep) THEN TRUE "
            "WHEN EXISTS (SELECT 1 FROM reps_partial_null r WHERE r.team = s.team AND r.quota > s.qty * 5 "
            "AND (s.region IS NULL OR r.region IS NULL OR s.region = r.region) "
            "AND (s.rep IS NULL OR r.rep IS NULL OR s.rep = r.rep)) THEN NULL ELSE FALSE END) AS nm "
            "FROM sales s ORDER BY id",
        ),
        (
            "SELECT id FROM sales s WHERE qty > 15 OR (s.region, s.rep) IN "
            "(SELECT r.region, r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.qty * 5) ORDER BY id",
            "SELECT id FROM sales s WHERE qty > 15 OR EXISTS "
            "(SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.qty * 5 AND s.region = r.region AND s.rep = r.rep) ORDER BY id",
        ),
    ]

    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s, duckdb.connect() as db:
        for name, tbl in [("sales", sales), ("reps", reps), ("reps_partial_null", reps_partial_null),
                          ("reps_one_null_coord", reps_one_null_coord), ("empty_reps", empty_reps),
                          ("empty_sales", empty_sales)]:
            s.register(name, tbl)
            db.register(name, tbl)
        for sql in queries:
            got = pa.table(s.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.to_pylist() == want.to_pylist(), f"mismatch on: {sql}"
        for q_sql, ref_sql in correlated_pairs:
            got = pa.table(s.sql(q_sql).collect())
            want = db.sql(ref_sql).to_arrow_table()
            assert got.to_pylist() == want.to_pylist(), f"correlated mismatch on: {q_sql}"

        # Tuple equality/inequality follows PostgreSQL / SQL-standard 3VL: (a, b) = (c, d) is (a = c) AND (b = d).
        tup_eq = pa.table(s.sql(
            "SELECT (1, NULL) = (1, 2) AS a, (9, NULL) = (1, 2) AS b, (1, 2) = (1, 2) AS c, "
            "(1, NULL) = (1, NULL) AS d, (1, NULL) != (1, 2) AS e, (9, NULL) != (1, 2) AS f"
        ).collect()).to_pylist()
        assert tup_eq == [{"a": None, "b": False, "c": True, "d": None, "e": None, "f": True}]

        # Tuple equality expands to element-wise AND so join/correlation key extraction works everywhere.
        tup_join_queries = [
            (
                "SELECT s.id, r.quota FROM sales s, reps r WHERE (s.region, s.rep) = (r.region, r.rep) "
                "ORDER BY s.id, r.quota",
                "SELECT s.id, r.quota FROM sales s, reps r WHERE s.region = r.region AND s.rep = r.rep "
                "ORDER BY s.id, r.quota",
            ),
            (
                "SELECT s.id, r.quota FROM sales s JOIN reps r ON (s.region, s.rep) = (r.region, r.rep) "
                "ORDER BY s.id, r.quota",
                "SELECT s.id, r.quota FROM sales s JOIN reps r ON s.region = r.region AND s.rep = r.rep "
                "ORDER BY s.id, r.quota",
            ),
            (
                "SELECT s.id, r.quota FROM sales s LEFT JOIN reps r ON (s.region, s.rep) = (r.region, r.rep) "
                "ORDER BY s.id, r.quota NULLS LAST",
                "SELECT s.id, r.quota FROM sales s LEFT JOIN reps r ON s.region = r.region AND s.rep = r.rep "
                "ORDER BY s.id, r.quota NULLS LAST",
            ),
            (
                "SELECT s.id FROM sales s WHERE EXISTS "
                "(SELECT 1 FROM reps r WHERE (r.region, r.rep) = (s.region, s.rep)) ORDER BY s.id",
                "SELECT s.id FROM sales s WHERE EXISTS "
                "(SELECT 1 FROM reps r WHERE r.region = s.region AND r.rep = s.rep) ORDER BY s.id",
            ),
            (
                "SELECT s.id, (SELECT max(r.quota) FROM reps r WHERE (r.region, r.rep) = (s.region, s.rep)) AS mq "
                "FROM sales s ORDER BY s.id",
                "SELECT s.id, (SELECT max(r.quota) FROM reps r WHERE r.region = s.region AND r.rep = s.rep) AS mq "
                "FROM sales s ORDER BY s.id",
            ),
            (
                "SELECT s.id FROM sales s WHERE (s.region, s.rep) IN "
                "(SELECT r.region, r.rep FROM reps r WHERE (r.team, r.region) = (s.team, s.region)) ORDER BY s.id",
                "SELECT s.id FROM sales s WHERE EXISTS "
                "(SELECT 1 FROM reps r WHERE r.team = s.team AND r.region = s.region "
                "AND s.region = r.region AND s.rep = r.rep) ORDER BY s.id",
            ),
        ]
        for q_sql, ref_sql in tup_join_queries:
            q_plan = s.sql(q_sql)
            assert "cross join" not in q_plan.explain().lower(), f"unexpected cross join for: {q_sql}"
            assert pa.table(q_plan.collect()).to_pylist() == db.sql(ref_sql).to_arrow_table().to_pylist(), (
                f"tuple join mismatch on: {q_sql}"
            )

        # Tuple whose first element is a scalar subquery, parenthesized expressions starting with
        # scalar subqueries, IN-lists of scalar subqueries, and parenthesized UNION queries.
        paren_subq_queries = [
            "SELECT id FROM sales WHERE ((SELECT max(region) FROM reps), rep) IN (SELECT region, rep FROM reps) ORDER BY id",
            "SELECT ((SELECT 1) + 2) AS v",
            "SELECT id FROM sales WHERE id IN ((SELECT 1), (SELECT 3)) ORDER BY id",
            "SELECT id FROM sales WHERE region IN ((SELECT 'north') UNION (SELECT 'south')) ORDER BY id",
        ]
        for sql in paren_subq_queries:
            assert pa.table(s.sql(sql).collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist(), (
                f"paren subquery mismatch on: {sql}"
            )
        assert pa.table(s.sql(
            "SELECT id FROM sales WHERE ((SELECT 'north'), rep) IN (('north', 'alice'), ('south', 'carol')) ORDER BY id"
        ).collect()).to_pylist() == [{"id": 1}, {"id": 5}]

        # Swapped-join paths (small outer vs larger inner) for tuple IN / NOT IN.
        small_outer = pa.table({
            "id": pa.array([1, 2, 3], pa.int64()),
            "region": pa.array(["north", "south", None], pa.string()),
            "rep": pa.array(["r1", None, "r99"], pa.string()),
            "team": pa.array(["a", "b", "c"], pa.string()),
        })
        large_inner = pa.table({
            "region": pa.array(["north" if i % 2 == 0 else None for i in range(30)], pa.string()),
            "rep": pa.array([f"r{i}" if i % 5 != 0 else None for i in range(30)], pa.string()),
            "team": pa.array(["a" if i % 2 == 0 else "b" for i in range(30)], pa.string()),
        })
        s.register("small_outer", small_outer)
        s.register("large_inner", large_inner)
        db.register("small_outer", small_outer)
        db.register("large_inner", large_inner)
        top_swap = "SELECT id FROM small_outer WHERE (region, rep) IN (SELECT region, rep FROM large_inner) ORDER BY id"
        assert pa.table(s.sql(top_swap).collect()).to_pylist() == db.sql(top_swap).to_arrow_table().to_pylist()
        uncorr_swap = (
            "SELECT id, (region, rep) IN (SELECT region, rep FROM large_inner) AS m, "
            "(region, rep) NOT IN (SELECT region, rep FROM large_inner) AS nm FROM small_outer ORDER BY id"
        )
        assert pa.table(s.sql(uncorr_swap).collect()).to_pylist() == db.sql(uncorr_swap).to_arrow_table().to_pylist()
        corr_swap_q = (
            "SELECT id, (region, rep) IN (SELECT r.region, r.rep FROM large_inner r WHERE r.team = o.team) AS m, "
            "(region, rep) NOT IN (SELECT r.region, r.rep FROM large_inner r WHERE r.team = o.team) AS nm "
            "FROM small_outer o ORDER BY id"
        )
        corr_swap_ref = (
            "SELECT id, "
            "CASE WHEN EXISTS (SELECT 1 FROM large_inner r WHERE r.team = o.team AND o.region = r.region AND o.rep = r.rep) THEN TRUE "
            "WHEN EXISTS (SELECT 1 FROM large_inner r WHERE r.team = o.team "
            "AND (o.region IS NULL OR r.region IS NULL OR o.region = r.region) "
            "AND (o.rep IS NULL OR r.rep IS NULL OR o.rep = r.rep)) THEN NULL ELSE FALSE END AS m, "
            "NOT (CASE WHEN EXISTS (SELECT 1 FROM large_inner r WHERE r.team = o.team AND o.region = r.region AND o.rep = r.rep) THEN TRUE "
            "WHEN EXISTS (SELECT 1 FROM large_inner r WHERE r.team = o.team "
            "AND (o.region IS NULL OR r.region IS NULL OR o.region = r.region) "
            "AND (o.rep IS NULL OR r.rep IS NULL OR o.rep = r.rep)) THEN NULL ELSE FALSE END) AS nm "
            "FROM small_outer o ORDER BY id"
        )
        assert pa.table(s.sql(corr_swap_q).collect()).to_pylist() == db.sql(corr_swap_ref).to_arrow_table().to_pylist()

        # Float64 NaN and mixed-scale Decimal128 in tuple IN / NOT IN.
        from decimal import Decimal
        num_outer = pa.table({
            "id": pa.array([1, 2, 3, 4], pa.int64()),
            "f": pa.array([1.0, float("nan"), None, 2.0], pa.float64()),
            "d": pa.array([Decimal("1.50"), Decimal("2.00"), Decimal("1.50"), None], pa.decimal128(10, 2)),
        })
        num_inner = pa.table({
            "f": pa.array([1.0, float("nan"), 2.0], pa.float64()),
            "d": pa.array([Decimal("1.5"), Decimal("2.0"), None], pa.decimal128(10, 1)),
        })
        s.register("num_outer", num_outer)
        s.register("num_inner", num_inner)
        db.register("num_outer", num_outer)
        db.register("num_inner", num_inner)
        for sql in [
            "SELECT id FROM num_outer WHERE (f, d) IN (SELECT f, d FROM num_inner) ORDER BY id",
            "SELECT id, (f, d) IN (SELECT f, d FROM num_inner) AS m, "
            "(f, d) NOT IN (SELECT f, d FROM num_inner) AS nm FROM num_outer ORDER BY id",
        ]:
            assert pa.table(s.sql(sql).collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist(), (
                f"numeric tuple mismatch on: {sql}"
            )

        # Arity mismatch and unsupported standalone tuple raise clean errors.
        with pytest.raises(ValueError, match="2 columns"):
            s.sql("SELECT id FROM sales WHERE (region, rep) IN (SELECT rep FROM reps)").collect()
        with pytest.raises(ValueError, match="2 columns"):
            s.sql("SELECT id FROM sales s WHERE (s.region, s.rep) IN (SELECT r.rep FROM reps r WHERE r.team = s.team)").collect()
        with pytest.raises(ValueError, match="tuple"):
            s.sql("SELECT (1, 2) IN ((1, 2, 3))").collect()
        with pytest.raises(NotImplementedError):
            s.sql("SELECT (region, rep) FROM sales").collect()

        # Multiple tuple IN marks scale linearly in plan size (no UnionAll duplication of outer).
        uncorr_two_sql = (
            "SELECT id, (region, rep) IN (SELECT region, rep FROM reps) AS m1, "
            "(region, rep) NOT IN (SELECT region, rep FROM reps_one_null_coord) AS m2 FROM sales ORDER BY id"
        )
        uncorr_two = s.sql(uncorr_two_sql)
        assert uncorr_two.explain().count("join (") == 4
        assert pa.table(uncorr_two.collect()).to_pylist() == db.sql(uncorr_two_sql).to_arrow_table().to_pylist()

        three_tup_sql = (
            "SELECT count(*) AS n FROM sales s WHERE qty > 100 "
            "OR (s.region, s.rep) IN (SELECT r.region, r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 0) "
            "OR (s.region, s.rep) IN (SELECT r.region, r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 1) "
            "OR (s.region, s.rep) IN (SELECT r.region, r.rep FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 2)"
        )
        three_tup_ref = (
            "SELECT count(*) AS n FROM sales s WHERE qty > 100 "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 0 AND s.region = r.region AND s.rep = r.rep) "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 1 AND s.region = r.region AND s.rep = r.rep) "
            "OR EXISTS (SELECT 1 FROM reps r WHERE r.team = s.team AND r.quota > s.qty + 2 AND s.region = r.region AND s.rep = r.rep)"
        )
        three_tup = s.sql(three_tup_sql)
        assert three_tup.explain().count("join (") == 3
        assert pa.table(three_tup.collect()).to_pylist() == db.sql(three_tup_ref).to_arrow_table().to_pylist()

        # Large flat tuple IN list (balanced OR tree prevents stack overflow) and wide tuple (balanced AND tree).
        long_items = ", ".join(f"({i}, {i * 10})" for i in range(100000, 110000)) + ", (2, 20), (3, NULL)"
        long_t = pa.table({
            "id": pa.array([1, 2, 3, 4], pa.int64()),
            "a": pa.array([1, 2, 3, 4], pa.int64()),
            "b": pa.array([10, 20, 99, 40], pa.int64()),
        })
        s.register("long_t", long_t)
        long_res = pa.table(s.sql(
            f"SELECT id, (a, b) IN ({long_items}) AS m, (a, b) NOT IN ({long_items}) AS nm FROM long_t ORDER BY id"
        ).collect()).to_pylist()
        assert long_res == [
            {"id": 1, "m": False, "nm": True},
            {"id": 2, "m": True, "nm": False},
            {"id": 3, "m": None, "nm": None},
            {"id": 4, "m": False, "nm": True},
        ]

        width = 64
        wide_cols = [f"c{j}" for j in range(width)]
        wide_t = pa.table({
            "id": pa.array([1, 2, 3], pa.int64()),
            **{f"c{j}": pa.array([j, j + 1, None if j == width - 1 else j], pa.int64()) for j in range(width)},
        })
        s.register("wide_t", wide_t)
        col_tuple = "(" + ", ".join(wide_cols) + ")"
        match_lit = "(" + ", ".join(str(j) for j in range(width)) + ")"
        miss_lit = "(" + ", ".join(str(j + 100) for j in range(width)) + ")"
        wide_res = pa.table(s.sql(
            f"SELECT id, {col_tuple} IN ({miss_lit}, {match_lit}) AS in_list, "
            f"{col_tuple} = {match_lit} AS eq_lit FROM wide_t ORDER BY id"
        ).collect()).to_pylist()
        assert wide_res == [
            {"id": 1, "in_list": True, "eq_lit": True},
            {"id": 2, "in_list": False, "eq_lit": False},
            {"id": 3, "in_list": None, "eq_lit": None},
        ]
