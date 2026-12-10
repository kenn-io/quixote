"""SQL results on small inputs where a planner shortcut would change the answer."""
from datetime import date, timedelta
from decimal import Decimal
import gc
import math
import os
import weakref

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        s.register("o", pa.table({"k": [1, 2], "val": [10, 20]}))
        s.register("i", pa.table({"k": [1], "j": [1], "v": [7], "val": [5]}))
        s.register("dup", pa.table({"k": [1, 1], "v": [7, 7]}))
        s.register("objs", pa.table({"k": [1, 2], "payload": [{"v": 3}, {"v": 5}]}))
        s.register("t", pa.table({"p": [1, 2], "v": [100, 100], "payload": [{"v": 3}, {"v": 5}]}))
        s.register("si", pa.table({"k": [1], "t": [{"v": 3}]}))
        s.register("dec", pa.table({
            "a": pa.array([Decimal("9007199254740993")], pa.decimal128(38, 0)),
            "b": pa.array([Decimal("9007199254740992.0")], pa.decimal128(38, 1)),
        }))
        yield s


def rows(session, sql):
    return pa.table(session.sql(sql).collect()).to_pylist()


CASES = [
    # WHERE applies without FROM.
    ("SELECT 1 AS a WHERE FALSE", []),
    ("SELECT (SELECT 1 WHERE FALSE) AS a", [{"a": None}]),
    # An ungrouped aggregate yields one row for every outer key, matched or not.
    ("SELECT k FROM o WHERE EXISTS (SELECT count(*) FROM i WHERE i.k = o.k) ORDER BY k", [{"k": 1}, {"k": 2}]),
    ("SELECT k FROM o WHERE NOT EXISTS (SELECT count(*) FROM i WHERE i.k = o.k)", []),
    # HAVING without GROUP BY forms one group per correlated key, including absent keys.
    ("SELECT k, (SELECT 1 FROM i WHERE i.k = o.k HAVING FALSE) AS r FROM o ORDER BY k",
     [{"k": 1, "r": None}, {"k": 2, "r": None}]),
    ("SELECT k, (SELECT 1 FROM i WHERE i.k = o.k HAVING count(*) = 0) AS r FROM o ORDER BY k",
     [{"k": 1, "r": None}, {"k": 2, "r": 1}]),
    # A cast changes the value; a later cast must not re-read the source literal.
    ("SELECT CAST(CAST('1.25' AS DECIMAL(3,0)) AS DOUBLE) AS r", [{"r": 1.0}]),
    # SELECT * follows FROM order even when joins are reordered.
    ("SELECT * FROM (VALUES (1)) a(x), (VALUES (2)) b(y), (VALUES (1)) c(z) WHERE a.x = c.z",
     [{"x": 1, "y": 2, "z": 1}]),
    # Window specifications distinguish otherwise identical calls.
    ("SELECT x, row_number() OVER (ORDER BY x) AS rn FROM (VALUES (1), (2)) t(x) "
     "ORDER BY row_number() OVER (ORDER BY x DESC)", [{"x": 2, "rn": 2}, {"x": 1, "rn": 1}]),
    # A parenthesized query keeps its own LIMIT and CTEs.
    ("(SELECT x FROM (VALUES (1), (2)) t(x) ORDER BY x LIMIT 1) LIMIT 2", [{"x": 1}]),
    ("(WITH a AS (SELECT 1 AS x) SELECT * FROM a)", [{"x": 1}]),
    # Decimals that differ beyond float precision compare exactly, with every comparison form.
    ("SELECT a = b AS eq, a IS NOT DISTINCT FROM b AS nd, a BETWEEN b AND b AS bt, a IN (b, b + 0) AS i FROM dec",
     [{"eq": False, "nd": False, "bt": False, "i": False}]),
    ("SELECT 1::DECIMAL(38,0) IS NOT DISTINCT FROM 1::DECIMAL(38,1) AS r", [{"r": True}]),
    # DISTINCT applies before the scalar cardinality check.
    ("SELECT k, (SELECT DISTINCT v FROM dup WHERE dup.k = o.k) AS r FROM o ORDER BY k",
     [{"k": 1, "r": 7}, {"k": 2, "r": None}]),
    # Unqualified names in a correlated subquery belong to the inner table.
    ("SELECT k FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.j = o.k AND val < o.val) ORDER BY k", [{"k": 1}]),
    # An aggregate in ORDER BY also makes one global group; EXISTS keeps ORDER BY aliases.
    ("SELECT k FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k ORDER BY count(*)) ORDER BY k", [{"k": 1}, {"k": 2}]),
    ("SELECT k FROM o WHERE EXISTS (SELECT k AS a FROM i ORDER BY a) ORDER BY k", [{"k": 1}, {"k": 2}]),
    # Inner joins can follow an outer join; semi joins return the left input.
    ("SELECT * FROM (VALUES (1)) a(x) LEFT JOIN (VALUES (1)) b(y) ON a.x = b.y CROSS JOIN (VALUES (3)) c(z)",
     [{"x": 1, "y": 1, "z": 3}]),
    ("SELECT * FROM (VALUES (1), (2)) a(x) SEMI JOIN (VALUES (1)) b(y) ON a.x = b.y", [{"x": 1}]),
    ("SELECT * FROM (VALUES (1), (2)) a(k) SEMI JOIN (VALUES (2)) b(k) USING (k)", [{"k": 2}]),
    ("SELECT * FROM (VALUES (1), (2)) a(k) ANTI JOIN (VALUES (2)) b(k) USING (k)", [{"k": 1}]),
    # alias.* keeps that input's USING key.
    ("SELECT a.* FROM (VALUES (1, 2)) a(x, y) JOIN (VALUES (1)) b(x) USING (x)", [{"x": 1, "y": 2}]),
    # ORDER BY names an output alias before an input column.
    ("SELECT x AS y, count(*) AS n FROM (VALUES (1, 1), (2, 0)) t(x, y) GROUP BY x, y ORDER BY y",
     [{"y": 1, "n": 1}, {"y": 2, "n": 1}]),
    ("SELECT * FROM (VALUES (1)) t(x) GROUP BY x", [{"x": 1}]),
    # A bare NULL takes its type from the other operands.
    ("SELECT 'a' AS c UNION ALL SELECT NULL", [{"c": "a"}, {"c": None}]),
    ("SELECT DATE '2024-01-01' AS d UNION ALL SELECT NULL", [{"d": __import__("datetime").date(2024, 1, 1)}, {"d": None}]),
    ("SELECT NULL BETWEEN NULL AND DATE '2000-01-01' AS r", [{"r": None}]),
    # IN matches the equivalent = / OR chain: a NULL probe masks candidate errors.
    ("SELECT NULL::BIGINT IN (CAST(x AS BIGINT), 0) AS r FROM (VALUES ('bad')) t(x)", [{"r": None}]),
    ("SELECT 'Ä' ILIKE 'ä' AS u, 'abc' ILIKE 'A_C' AS a, 'abc' ILIKE 'a.c' AS dot", [{"u": True, "a": True, "dot": False}]),
    # A quoted bound compared with a decimal keeps its own scale.
    ("SELECT 0::DECIMAL(4,0) BETWEEN -1.1 AND '-0.1' AS r", [{"r": False}]),
    # The IN comparison type comes from the whole list.
    ("SELECT 1::DECIMAL(38,0) IN (1::DECIMAL(38,1), 2::DOUBLE) AS a, 1::DECIMAL(38,0) IN (2::DOUBLE, 1::DECIMAL(38,1)) AS b",
     [{"a": True, "b": True}]),
    # A bare NULL keeps taking its type through derived tables and VALUES.
    ("SELECT DATE '2024-01-01' AS d UNION ALL (SELECT NULL LIMIT 1)",
     [{"d": __import__("datetime").date(2024, 1, 1)}, {"d": None}]),
    ("SELECT DATE '2024-01-01' AS d UNION ALL VALUES (NULL)",
     [{"d": __import__("datetime").date(2024, 1, 1)}, {"d": None}]),
    # A quoted literal takes the other operand's type in = and IN (only BETWEEN infers a wider one).
    ("SELECT 0::DECIMAL(4,0) = '-0.1' AS a, 0::DECIMAL(4,0) IN ('-0.1') AS b", [{"a": True, "b": True}]),
    # t.v names the inner struct column t, not the outer table t.
    ("SELECT p FROM t WHERE EXISTS (SELECT 1 FROM si WHERE si.k = p AND t.v < p + 10)", [{"p": 1}]),
    # An aggregate only in ORDER BY still forms one global group per outer row.
    ("SELECT p, (SELECT 1 FROM si WHERE si.k = p ORDER BY count(*)) AS r FROM t ORDER BY p",
     [{"p": 1, "r": 1}, {"p": 2, "r": 1}]),
    ("SELECT p FROM t WHERE 1 IN (SELECT 1 FROM si WHERE si.k = p ORDER BY count(*)) ORDER BY p", [{"p": 1}, {"p": 2}]),
    ("SELECT (SELECT struct_pack(x := payload.v, n := count(*)) FROM si WHERE si.k = p) AS s FROM t ORDER BY p",
     [{"s": {"x": 3, "n": 1}}, {"s": {"x": 5, "n": 0}}]),
    ("WITH a(x) AS (VALUES (NULL)) SELECT DATE '2024-01-01' AS d UNION ALL SELECT x FROM a",
     [{"d": __import__("datetime").date(2024, 1, 1)}, {"d": None}]),
    # Quoted literals round to the comparison scale, and BETWEEN infers any typed common type.
    ("SELECT 0::DECIMAL(4,0) = '0.9' AS a, 1::DECIMAL(4,0) = '0.9' AS b, 0::DECIMAL(4,0) = '-0.1' AS c",
     [{"a": False, "b": True, "c": True}]),
    ("SELECT 0::DECIMAL(38,0) BETWEEN -1::DECIMAL(38,1) AND '-0.1' AS a, '-0.1' BETWEEN 0::DECIMAL(4,0) AND 1::DOUBLE AS b",
     [{"a": False, "b": False}]),
    # EXISTS ignores its select list (windows and scalar subqueries included) and ORDER BY aliases.
    ("SELECT k FROM o WHERE EXISTS (SELECT row_number() OVER () FROM i WHERE i.k = o.k) ORDER BY k", [{"k": 1}]),
    ("SELECT k FROM o WHERE EXISTS (SELECT (SELECT 1) FROM i WHERE i.k = o.k) ORDER BY k", [{"k": 1}]),
    ("SELECT k FROM o WHERE EXISTS (SELECT count(*) AS n FROM i WHERE i.k = o.k ORDER BY n + 1) ORDER BY k",
     [{"k": 1}, {"k": 2}]),
    # Outer struct fields bind inside a correlated aggregate.
    ("SELECT k, (SELECT count(*) + payload.v FROM i WHERE i.k = objs.k) AS r FROM objs ORDER BY k",
     [{"k": 1, "r": 4}, {"k": 2, "r": 5}]),
]


@pytest.mark.parametrize(("sql", "expected"), CASES)
def test_result(session, sql, expected):
    table = pa.table(session.sql(sql).collect())
    if expected:
        assert table.column_names == list(expected[0])
    assert table.to_pylist() == expected


def test_in_matches_equality_or_chain(session):
    # Both candidates are NULL, so each comparison is NULL and masks the probe's error.
    session.register("n", pa.table({"x": ["bad"], "a": pa.array([None], pa.int32()), "b": pa.array([None], pa.int32())}))
    in_form = rows(session, "SELECT CAST(x AS INT) IN (a, b) AS r FROM n")
    or_form = rows(session, "SELECT CAST(x AS INT) = a OR CAST(x AS INT) = b AS r FROM n")
    assert in_form == or_form == [{"r": None}]
    literal = rows(session, "SELECT CAST(x AS INT) IN (NULL, NULL) AS r, CAST(x AS INT) NOT IN (NULL) AS s FROM n")
    assert literal == [{"r": None, "s": None}]


def test_scalar_subquery_sees_only_rows_that_pass_other_conjuncts(session):
    # Key 2 has two inner rows, but j.k = 1 removes it before the cardinality check.
    session.register("inner_rows", pa.table({"k": [1, 2, 2], "v": [1, 6, 7]}))
    sql = ("SELECT o.k FROM o LEFT JOIN (VALUES (1)) j(k) ON o.k = j.k "
           "WHERE j.k = 1 AND (SELECT v FROM inner_rows WHERE inner_rows.k = o.k) = 1")
    assert rows(session, sql) == [{"k": 1}]


def test_output_names_keep_explicit_names(session):
    assert [f.name for f in session.sql("SELECT 1 AS x, 2 AS x, 3 AS x_1").schema.fields] == ["x", "x_2", "x_1"]
    # Suffixes are unique without regard to case, as name lookup is.
    assert [f.name for f in session.sql("SELECT 1 AS x, 2 AS x, 3 AS X_1").schema.fields] == ["x", "x_2", "X_1"]


# An aggregate over the subquery's rows that also reads the outer row cannot be computed
# before the two are joined. Outside the aggregate an outer column is fine.
@pytest.mark.parametrize("sql", [
    "SELECT k, (SELECT sum(i.v * o.val) FROM i WHERE i.k = o.k) AS r FROM o",
    "SELECT k FROM o WHERE val < (SELECT max(i.v + o.val) FROM i WHERE i.k = o.k)",
    "SELECT k FROM o WHERE val IN (SELECT max(i.v + o.val) FROM i WHERE i.k = o.k)",
    "SELECT k, (SELECT count(*) FILTER (WHERE i.v < o.val) FROM i WHERE i.k = o.k) AS r FROM o",
    "SELECT k, (SELECT count(*) FROM i WHERE i.k = o.k HAVING sum(i.v + o.val) > 0) AS r FROM o",
])
def test_aggregate_in_a_correlated_subquery_cannot_read_the_outer_row(session, sql):
    with pytest.raises(NotImplementedError, match="outer"):
        session.sql(sql).collect()
    assert rows(session, "SELECT k, (SELECT sum(i.v) * o.val FROM i WHERE i.k = o.k) AS r FROM o ORDER BY k") == [
        {"k": 1, "r": 70}, {"k": 2, "r": None}]


@pytest.mark.parametrize(("sql", "error"), [
    ("SELECT 1 WHERE missing_identifier > 0", ValueError),
    ("SELECT x LIKE x AS r FROM (VALUES ('a')) t(x)", NotImplementedError),
    ("SELECT first(v) FROM (VALUES (1)) t(v)", NotImplementedError),
    ("SELECT " + "NOT " * 129 + "TRUE", ValueError),
    ("SELECT " + " OR ".join(["TRUE"] * 1002), ValueError),
    ("SELECT k FROM o WHERE EXISTS (SELECT count(*) FROM i WHERE i.k = o.k AND missing_column)", ValueError),
    ("SELECT k, (SELECT val FROM i WHERE i.k = o.k HAVING TRUE) AS r FROM o", ValueError),
    ("SELECT c.k FROM (VALUES (1)) a(k) LEFT JOIN (VALUES (1)) b(k) ON a.k = b.k CROSS JOIN (VALUES (2)) c(k) "
     "WHERE k = 2", ValueError),
    ("SELECT k FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k ORDER BY sum(missing))", ValueError),
    ("SELECT k FROM o WHERE EXISTS (SELECT val, count(*) FROM i WHERE i.k = o.k)", ValueError),
    ("SELECT o.k, (SELECT val FROM i a CROSS JOIN i b WHERE a.k = o.k HAVING TRUE) AS r FROM o", ValueError),
    ("SELECT p FROM t WHERE EXISTS (SELECT count(*) FROM si WHERE si.k = p ORDER BY missing)", ValueError),
    ("SELECT p FROM t WHERE EXISTS (SELECT missing FROM si WHERE si.k = p)", ValueError),
    ("SELECT k FROM o WHERE 1 IN (SELECT count(*) FROM i WHERE i.k = o.k ORDER BY missing)", ValueError),
    ("SELECT k FROM o WHERE EXISTS (SELECT i.k FROM i WHERE i.k = o.k ORDER BY 2)", ValueError),
    ("SELECT k FROM o WHERE k NOT IN (SELECT count(*) FROM i WHERE i.k = o.k HAVING FALSE)", NotImplementedError),
], ids=["unknown-column", "nonliteral-like", "first", "not-depth", "or-chain", "exists-binds",
        "having-ungrouped-inner", "ambiguous-after-pushdown", "exists-order-binds", "exists-ungrouped",
        "inner-ambiguity-not-outer", "exists-aggregate-order", "exists-select-list", "in-aggregate-order",
        "exists-ordinal", "not-in-aggregate-having"])
def test_rejected(session, sql, error):
    with pytest.raises(error):
        session.sql(sql)


def test_ddl_rejects_unknown_catalog_and_schema_without_changes(session):
    session.execute("CREATE TABLE ddl_t AS SELECT 1 AS x")
    for statement in ["DROP TABLE absent.main.ddl_t", "DROP TABLE absent_schema.ddl_t", "CREATE TABLE absent.main.u AS SELECT 1"]:
        with pytest.raises(ValueError, match="unknown"):
            session.execute(statement)
    assert rows(session, "SELECT * FROM ddl_t") == [{"x": 1}]
    session.execute("DROP TABLE quixote.main.ddl_t")
    assert "ddl_t" not in session.tables()


def test_view_ignores_caller_ctes(session):
    session.register("base", pa.table({"x": [1]}))
    session.execute("CREATE VIEW v AS SELECT * FROM base")
    assert rows(session, "WITH base AS (SELECT 2 AS x) SELECT * FROM v") == [{"x": 1}]


def test_drop_reads_the_visible_object(session):
    session.execute("CREATE VIEW v AS SELECT 1 AS x; CREATE TEMP TABLE v AS SELECT 2 AS x")
    with pytest.raises(ValueError, match="not a view"):
        session.execute("DROP VIEW v")
    assert rows(session, "SELECT x FROM main.v") == [{"x": 1}]
    assert rows(session, "SELECT x FROM v") == [{"x": 2}]


def test_temporary_ddl_replaces_registered_query(session):
    session.register("r", session.from_arrow(pa.record_batch({"x": [11]})))
    with pytest.raises(ValueError, match="already exists"):
        session.execute("CREATE TEMP TABLE r AS SELECT 22 AS x")
    session.execute("CREATE OR REPLACE TEMP TABLE r AS SELECT 33 AS x")
    assert rows(session, "SELECT x FROM temp.r") == [{"x": 33}]
    session.execute("DROP TABLE r")
    assert "r" not in session.tables()


def test_register_replaces_visible_name_across_kinds(session):
    session.register("r", session.from_arrow(pa.record_batch({"x": [1]})))
    session.register("r", pa.table({"x": [2]}))
    assert [n for n in session.tables() if n == "r"] == ["r"]
    assert rows(session, "SELECT x FROM r") == [{"x": 2}]
    session.register("r", session.from_arrow(pa.record_batch({"x": [3]})))
    assert [n for n in session.tables() if n == "r"] == ["r"]
    assert rows(session, "SELECT x FROM r") == [{"x": 3}]
    session.register("q", session.from_arrow(pa.record_batch({"x": [3]})))
    assert rows(session, "SELECT x FROM temp.q") == [{"x": 3}]
    session.execute("DROP TABLE q")
    assert "q" not in session.tables()


def test_close_rejects_registration_and_releases_entries():
    class Producer:
        def __init__(self, table):
            self.table = table

        def __arrow_c_array__(self, requested_schema=None):
            return self.table.to_batches()[0].__arrow_c_array__(requested_schema)

    producer = Producer(pa.table({"x": [1]}))
    alive = weakref.ref(producer)
    with make_runtime() as runtime:
        s = qe.Session(runtime)
        bound = s.from_arrow(pa.record_batch({"x": [1]}))
        s.register("p", producer)
        del producer
        s.close()
        gc.collect()
        assert alive() is None
        with pytest.raises(ValueError, match="closed"):
            s.register("new", bound)
        assert s.tables() == []


def test_release_that_closes_the_session_during_register():
    with make_runtime() as runtime:
        s = qe.Session(runtime)

        class ClosesOnRelease:
            def __arrow_c_array__(self, requested_schema=None):
                return pa.record_batch({"x": [1]}).__arrow_c_array__(requested_schema)

            def __del__(self):
                s.close()

        s.register("p", s.from_arrow(ClosesOnRelease()))
        gc.collect()
        # Replacing "p" releases the old producer outside the catalog lock; it closes the session.
        s.register("p", pa.table({"x": [2]}))
        gc.collect()
        assert s.tables() == []
        with pytest.raises(ValueError, match="closed"):
            s.register("q", pa.table({"x": [3]}))


def test_review_sql_semantics_regressions():
    with make_runtime() as runtime:
        s = qe.Session(runtime)
        # H1: checked interval overflow
        with pytest.raises(ValueError, match="overflow"):
            s.sql("SELECT TIMESTAMP '2000-01-01 00:00:00' + INTERVAL '9223372036854775807' SECOND")

        # H2: explicit CAST after window SUM(Float32) and YEAR()
        wsum = pa.table(
            s.sql(
                "SELECT CAST(SUM(x) OVER () AS REAL) AS s "
                "FROM (VALUES (CAST(16777216 AS REAL)), (CAST(1 AS REAL))) t(x)"
            ).collect()
        )
        assert wsum.schema.field("s").type == pa.float32()
        assert wsum["s"].to_pylist() == [16777216.0, 16777216.0]

        yr = pa.table(s.sql("SELECT CAST(YEAR(DATE '2024-05-01') AS INT) AS y").collect())
        assert yr.schema.field("y").type == pa.int32()
        assert yr["y"].to_pylist() == [2024]

        # H3: Unicode ILIKE consistency with and without ESCAPE
        il = pa.table(s.sql("SELECT '\u212a' ILIKE 'k' AS a, '\u212a' ILIKE 'k' ESCAPE '!' AS b").collect())
        assert il.to_pydict() == {"a": [True], "b": [True]}

        # M1: global COUNT(DISTINCT)
        cd = pa.table(s.sql("SELECT COUNT(DISTINCT x) AS n FROM (VALUES (1), (1), (2)) t(x)").collect())
        assert cd.to_pydict() == {"n": [2]}

        # M2: BETWEEN masks operand error when probe is NULL
        btw = pa.table(
            s.sql("SELECT CAST(NULL AS BIGINT) BETWEEN CAST(s AS BIGINT) AND 1 AS b FROM (VALUES ('bad')) t(s)").collect()
        )
        assert btw.to_pydict() == {"b": [None]}

        # M3: ROUND rejects out-of-range digits
        with pytest.raises(ValueError, match="out of range"):
            s.sql("SELECT ROUND(1.25e0, 4294967296)")

        # M4 & M5: single-arg COALESCE and 25-arg CONCAT_WS
        c1 = pa.table(s.sql("SELECT COALESCE(42) AS c").collect())
        assert c1.to_pydict() == {"c": [42]}
        args = ", ".join(f"'a{i}'" for i in range(25))
        ws = pa.table(s.sql(f"SELECT CONCAT_WS(',', {args}) AS s").collect())
        assert ws["s"].to_pylist() == [",".join(f"a{i}" for i in range(25))]

        # M6 & M7: struct-field fallback in join WHERE and __ord alias collision
        s.execute("CREATE TABLE sa AS SELECT 1 AS k")
        s.execute("CREATE TABLE sb AS SELECT struct_pack(v := 9) AS payload")
        sj = pa.table(s.sql("SELECT sb.payload.v AS v FROM sa CROSS JOIN sb WHERE payload.v > 0").collect())
        assert sj.to_pydict() == {"v": [9]}
        ord_res = pa.table(s.sql("SELECT 1 AS __ord1 ORDER BY 2 + 0").collect())
        assert ord_res.to_pydict() == {"__ord1": [1]}

        # Round-2 review regressions (9b6d0eb):
        # Order-independent IN with quoted literal probe and preceding NULL
        in_res = pa.table(
            s.sql(
                "SELECT '2024-01-01' IN (NULL, DATE '2024-01-01') AS a, "
                "'2024-01-01' IN (DATE '2024-01-01', NULL) AS b, "
                "'2024-01-02' IN (NULL, DATE '2024-01-01') AS c, "
                "'1.50' IN (NULL, DECIMAL '1.5') AS d"
            ).collect()
        )
        assert in_res.to_pydict() == {"a": [True], "b": [True], "c": [None], "d": [True]}

        # 3-argument LAG / LEAD over INT column with constant and NULL defaults
        nav_res = pa.table(
            s.sql(
                "SELECT LAG(x, 1, 0) OVER (ORDER BY x) AS l0, "
                "LEAD(x, 1, -1) OVER (ORDER BY x) AS r1, "
                "LAG(x, 1, NULL) OVER (ORDER BY x) AS ln "
                "FROM (VALUES (CAST(10 AS INT)), (CAST(20 AS INT))) t(x) ORDER BY x"
            ).collect()
        )
        assert nav_res.schema.field("l0").type == pa.int32()
        assert nav_res.to_pydict() == {"l0": [0, 10], "r1": [20, -1], "ln": [None, 10]}

        # Deeply nested IS DISTINCT FROM and simple CASE plan/run linearly
        d_expr = "TRUE"
        for _ in range(24):
            d_expr = f"({d_expr} IS DISTINCT FROM FALSE)"
        c_expr = "1"
        for _ in range(24):
            c_expr = f"CASE {c_expr} WHEN 0 THEN 2 WHEN 1 THEN 1 ELSE 3 END"
        lin = pa.table(s.sql(f"SELECT {d_expr} AS d, {c_expr} AS c").collect())
        assert lin.to_pydict() == {"d": [True], "c": [1]}

        # Composed parenthesized OR chains exceed effective AST depth cleanly
        deep = "TRUE"
        for _ in range(5):
            deep = "(" + deep + (" OR TRUE" * 300) + ")"
        with pytest.raises(ValueError, match="depth limit"):
            s.sql(f"SELECT {deep}")


def test_insert_converts_values_like_cast(session):
    session.execute("CREATE TABLE ins (idx INTEGER, day DATE, amount DECIMAL(10, 2), label VARCHAR, n BIGINT NOT NULL)")
    session.execute("INSERT INTO ins (idx, day, amount, label, n) VALUES (1, '2024-01-31', 1.25, 'a', 10)")
    # Unlisted columns are NULL; several rows and a SELECT source append in order.
    session.execute("INSERT INTO ins (n, idx) VALUES (11, 2)")
    session.execute("INSERT INTO ins VALUES (3, NULL, 3, NULL, 12), (4, DATE '2020-02-02', NULL, 'd', 13)")
    session.execute("INSERT INTO ins SELECT idx + 10, day, amount, label, n FROM ins WHERE idx = 1")
    assert rows(session, "SELECT idx, day, amount, label, n FROM ins") == [  # append order
        {"idx": 1, "day": date(2024, 1, 31), "amount": Decimal("1.25"), "label": "a", "n": 10},
        {"idx": 2, "day": None, "amount": None, "label": None, "n": 11},
        {"idx": 3, "day": None, "amount": Decimal("3.00"), "label": None, "n": 12},
        {"idx": 4, "day": date(2020, 2, 2), "amount": None, "label": "d", "n": 13},
        {"idx": 11, "day": date(2024, 1, 31), "amount": Decimal("1.25"), "label": "a", "n": 10},
    ]
    schema = pa.table(session.sql("SELECT * FROM ins").collect()).schema
    assert schema.field("amount").type == pa.decimal128(10, 2) and not schema.field("n").nullable


@pytest.mark.parametrize("statement, message", [
    ("INSERT INTO ins (idx, n) VALUES (1, NULL)", "non-nullable"),
    ("INSERT INTO ins (idx) VALUES (1, 2)", "1 target columns but its query returns 2"),
    ("INSERT INTO ins (idx, idx, n) VALUES (1, 1, 1)", "listed twice"),
    ("INSERT INTO ins (nope, n) VALUES (1, 1)", "unknown column"),
    ("INSERT INTO missing VALUES (1)", "does not exist"),
    ("CREATE TABLE bad (a INT, A INT)", "duplicate column"),
    ("CREATE TABLE bad (a INT PRIMARY KEY)", "unsupported column constraint"),
    ("CREATE TABLE bad (t TIMESTAMP(10))", "precision must be 0 to 9"),
])
def test_insert_and_create_table_errors(session, statement, message):
    session.execute("CREATE TABLE ins (idx INTEGER, n BIGINT NOT NULL)")
    with pytest.raises((ValueError, NotImplementedError), match=message):
        session.execute(statement)
    assert rows(session, "SELECT count(*) AS c FROM ins") == [{"c": 0}]


def test_insert_into_derived_and_temporary_tables(session):
    # CREATE TABLE AS columns from literals are non-null; INSERT still appends to them.
    session.execute("CREATE TABLE derived AS SELECT 1 AS x")
    session.execute("INSERT INTO derived VALUES (2)")
    # A temporary table shadows a main one of the same name, as in queries.
    session.execute("CREATE TEMP TABLE derived (x BIGINT)")
    session.execute("INSERT INTO derived VALUES (7)")
    assert rows(session, "SELECT x FROM derived") == [{"x": 7}]
    assert rows(session, "SELECT x FROM main.derived ORDER BY x") == [{"x": 1}, {"x": 2}]
    session.execute("CREATE TABLE tz (t TIMESTAMP(3) WITH TIME ZONE)")
    session.execute("INSERT INTO tz VALUES (TIMESTAMP WITH TIME ZONE '2023-05-15 13:45:30+00')")
    assert rows(session, "SELECT t FROM tz")[0]["t"].year == 2023


@pytest.mark.parametrize("literal, expected", [
    ("2023-05-15 13:45:30+00", "2023-05-15 13:45:30"),
    ("2023-05-15 13:45:30.12345+00", "2023-05-15 13:45:30.123450"),
    ("2023-05-15 13:45:30+05:30", "2023-05-15 08:15:30"),
    ("2023-05-15 13:45:30-0700", "2023-05-15 20:45:30"),
    ("2023-05-15 13:45:30Z", "2023-05-15 13:45:30"),
])
def test_timestamp_literals_with_utc_offsets(session, literal, expected):
    value = rows(session, f"SELECT TIMESTAMP WITH TIME ZONE '{literal}' AS t")[0]["t"]
    assert value.tzinfo is not None and value.strftime("%Y-%m-%d %H:%M:%S.%f").startswith(expected)


def test_integer_literal_decimal_sizing(session):
    session.register("prices", pa.table({
        "disc": pa.array([Decimal("0.05")], pa.decimal128(15, 2)),
        "hi": pa.array([Decimal("0.05")], pa.decimal128(38, 25)),
    }))
    tbl = pa.table(session.sql("""
        SELECT
            1 - disc AS a,
            -1 - disc AS b,
            00001 - disc AS c,
            1000 * disc AS d,
            CAST(1 AS BIGINT) - disc AS explicit_cast,
            CASE WHEN TRUE THEN disc ELSE 0 END AS case_zero,
            COALESCE(hi, 0) AS coal_zero
        FROM prices
    """).collect())
    assert tbl.schema.field("a").type == pa.decimal128(16, 2)
    assert tbl.schema.field("b").type == pa.decimal128(16, 2)
    assert tbl.schema.field("c").type == pa.decimal128(16, 2)
    assert tbl.schema.field("d").type == pa.decimal128(20, 2)
    assert tbl.schema.field("explicit_cast").type == pa.decimal128(22, 2)
    assert tbl.schema.field("case_zero").type == pa.decimal128(15, 2)
    assert tbl.schema.field("coal_zero").type == pa.decimal128(38, 25)
    assert tbl.to_pylist() == [{
        "a": Decimal("0.95"),
        "b": Decimal("-1.05"),
        "c": Decimal("0.95"),
        "d": Decimal("50.00"),
        "explicit_cast": Decimal("0.95"),
        "case_zero": Decimal("0.05"),
        "coal_zero": Decimal("0.0500000000000000000000000"),
    }]


def test_constant_folding_semantics_and_deferred_errors(session):
    session.register("empty", pa.table({"x": pa.array([], type=pa.int64())}))
    session.register("neg", pa.table({"x": pa.array([-3, 0], type=pa.int64())}))

    # Runtime failures inside constant expressions must stay deferred until a row evaluates them.
    assert rows(session, "SELECT 1 % 0 AS r FROM empty") == []
    assert rows(session, "SELECT CAST(1000 AS DECIMAL(2, 0)) AS r FROM empty") == []
    assert rows(session, "SELECT CAST('abc' AS INTEGER) AS r FROM empty") == []
    assert rows(session, "SELECT CASE WHEN x > 0 THEN 1 % 0 ELSE x END AS r FROM neg ORDER BY x") == [
        {"r": -3},
        {"r": 0},
    ]
    assert rows(session, "SELECT CASE WHEN FALSE THEN 1 % 0 ELSE 42 END AS r") == [{"r": 42}]
    with pytest.raises(ValueError):
        rows(session, "SELECT 1 % 0 AS r FROM neg")
    with pytest.raises(ValueError):
        rows(session, "SELECT CAST(1000 AS DECIMAL(2, 0)) AS r FROM neg")
    with pytest.raises(ValueError):
        rows(session, "SELECT CAST('abc' AS INTEGER) AS r FROM neg")

    # Constant folding covers NULL results, floats, decimals, dates, uint64, and large text.
    session.register("large_src", pa.table({
        "s": pa.array(["x"], type=pa.large_string()),
    }))
    folded = rows(session, """
        SELECT
            1 + CAST(NULL AS INTEGER) AS null_add,
            NULLIF(5, 5) AS null_eq,
            NULLIF(5, 6) AS keep_neq,
            0.06 - 0.01 AS dec_sub,
            LOWER('Quixote') || '!' AS txt,
            CAST(1.5 AS REAL) + CAST(2.25 AS REAL) AS f32,
            CAST('18446744073709551615' AS UBIGINT) + CAST(0 AS UBIGINT) AS u64_max,
            -0.0::DOUBLE AS neg_zero,
            (0.0::DOUBLE / 0.0::DOUBLE) AS nan_val
    """)[0]
    assert folded["null_add"] is None
    assert folded["null_eq"] is None
    assert folded["keep_neq"] == 5
    assert folded["dec_sub"] == Decimal("0.05")
    assert folded["txt"] == "quixote!"
    assert folded["f32"] == pytest.approx(3.75)
    assert folded["u64_max"] == (1 << 64) - 1
    assert math.copysign(1.0, folded["neg_zero"]) == -1.0
    assert math.isnan(folded["nan_val"])
    assert rows(session, "SELECT s FROM large_src WHERE s = LOWER('X')")[0]["s"] == "x"


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_constant_folding_enables_parquet_row_group_pruning(tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "folded_prune.parquet"
    pq.write_table(
        pa.table({
            "x": pa.array([1, 2, 100, 110], type=pa.int64()),
            "d": pa.array(
                [Decimal("0.01"), Decimal("0.02"), Decimal("0.06"), Decimal("0.07")],
                pa.decimal128(15, 2),
            ),
            "s": pa.array(["alpha", "beta", "zebra", "zz"], type=pa.string()),
            "dt": pa.array(
                [date(2024, 1, 1), date(2024, 1, 2), date(2024, 7, 1), date(2024, 7, 2)],
                type=pa.date32(),
            ),
        }),
        path,
        row_group_size=2,
        write_statistics=True,
    )
    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("pq_tbl", s.scan_parquet(path))
        for sql, want_x in [
            ("SELECT x FROM pq_tbl WHERE x >= 50 + 50 ORDER BY x", [100, 110]),
            ("SELECT x FROM pq_tbl WHERE d >= 0.06 - 0.01 AND d <= 0.06 + 0.01 ORDER BY x", [100, 110]),
            ("SELECT x FROM pq_tbl WHERE d < 1 - 0.96 ORDER BY x", [1, 2]),
            ("SELECT x FROM pq_tbl WHERE s = LOWER('ZEBRA')", [100]),
            ("SELECT x FROM pq_tbl WHERE dt >= DATE '2024-01-01' + INTERVAL '150' DAY ORDER BY x", [100, 110]),
        ]:
            result = s.sql(sql).collect(profile=True)
            assert pa.table(result)["x"].to_pylist() == want_x
            scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
            assert scan["row_groups_total"] == 2 and scan["row_groups_pruned"] == 1, sql


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_between_enables_parquet_pruning_page_index_and_fused_q6(tmp_path):
    import pyarrow.parquet as pq

    # Multi-row-group, multi-page Parquet file with statistics and page indexes.
    path = tmp_path / "between_prune.parquet"
    n = 1024
    pq.write_table(
        pa.table({
            "i32": pa.array(list(range(n)), type=pa.int32()),
            "i64": pa.array(list(range(n)), type=pa.int64()),
            "d": pa.array([Decimal(i) / Decimal(100) for i in range(n)], pa.decimal128(15, 2)),
            "dt": pa.array([date(2024, 1, 1) + timedelta(days=i) for i in range(n)], type=pa.date32()),
            "s": pa.array([f"k{i:04d}" for i in range(n)], type=pa.string()),
            "ls": pa.array([f"k{i:04d}" for i in range(n)], type=pa.large_string()),
        }),
        path,
        row_group_size=512,
        max_rows_per_page=128,
        write_batch_size=128,
        use_dictionary=False,
        write_statistics=True,
        write_page_index=True,
        store_decimal_as_integer=True,
        compression="NONE",
    )
    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("bt", s.scan_parquet(path))
        for sql, want in [
            ("SELECT i32 FROM bt WHERE i32 BETWEEN 700 AND 702 ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE i32 BETWEEN SYMMETRIC 702 AND 700 ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE i64 BETWEEN 700 AND 702 ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE d BETWEEN 7.01 - 0.01 AND 7.01 + 0.01 ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE d BETWEEN 7.005 AND 7.025 ORDER BY i32", [701, 702]),
            ("SELECT i32 FROM bt WHERE dt BETWEEN DATE '2024-01-01' + INTERVAL '700' DAY AND DATE '2024-01-01' + INTERVAL '702' DAY ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE s BETWEEN 'k0700' AND 'k0702' ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE ls BETWEEN 'k0700' AND 'k0702' ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE i32 BETWEEN 700.5 AND 702.5 ORDER BY i32", [701, 702]),
        ]:
            res = s.sql(sql).collect(profile=True)
            assert pa.table(res)["i32"].to_pylist() == want, sql
            scan = next(op for op in res.profile.operators if op["name"] == "ParquetScan")
            assert scan["row_groups_total"] == 2 and scan["row_groups_pruned"] == 1, sql
            assert scan["pages_pruned"] > 0, sql

        # Checked errors before or inside BETWEEN (or in an unsplit AND) must not be pruned away.
        for bad_sql in [
            "SELECT i32 FROM bt WHERE 1 % 0 = 0 AND i32 BETWEEN 702 AND 700",
            "SELECT i32 FROM bt WHERE i32 BETWEEN 702 AND (1 % 0)",
            "SELECT i32 FROM bt WHERE (i32 BETWEEN 702 AND 700 AND 1 % 0 = 0) OR FALSE",
        ]:
            with pytest.raises(ValueError):
                s.sql(bad_sql).collect()

    # SQL TPC-H Q06 shape with BETWEEN hits the fused FilterAggregate.PartialSum fast path
    # and prunes disjoint row groups.
    q6_path = tmp_path / "q6_between.parquet"
    pq.write_table(
        pa.table({
            "l_shipdate": pa.array(
                [date(1993, 6, 1)] * 64 + [date(1994, 6, 1)] * 64,
                type=pa.date32(),
            ),
            "l_discount": pa.array(
                [Decimal("0.06")] * 64 + [Decimal("0.04")] * 32 + [Decimal("0.06")] * 32,
                pa.decimal128(15, 2),
            ),
            "l_quantity": pa.array(
                [Decimal("10.00")] * 128,
                pa.decimal128(15, 2),
            ),
            "l_extendedprice": pa.array(
                [Decimal("100.00")] * 128,
                pa.decimal128(15, 2),
            ),
        }),
        q6_path,
        row_group_size=64,
        write_statistics=True,
        store_decimal_as_integer=True,
        use_dictionary=False,
        compression="NONE",
    )
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("lineitem", s.scan_parquet(q6_path))
        res = s.sql("""
            SELECT sum(l_extendedprice * l_discount) AS revenue
            FROM lineitem
            WHERE l_shipdate >= DATE '1994-01-01'
              AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
              AND l_discount BETWEEN 0.06 - 0.01 AND 0.06 + 0.01
              AND l_quantity < 24
        """).collect(profile=True)
        assert pa.table(res).to_pydict() == {"revenue": [Decimal("192.0000")]}
        scan = next(op for op in res.profile.operators if op["name"] == "ParquetScan")
        assert scan["row_groups_total"] == 2 and scan["row_groups_pruned"] == 1
        assert any(span["name"] == "FilterAggregate.PartialSum" for span in res.profile.spans)


def test_sql_right_semi_and_right_anti_joins():
    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("l", pa.table({"k": [1, 2, None, 1], "lv": [10, 20, 30, 40]}))
        s.register("r", pa.table({"k": [1, None, 3, 1, 2], "rv": [5, 15, 25, 35, 45]}))

        # ON equality
        res = pa.table(s.sql("SELECT * FROM l RIGHT SEMI JOIN r ON l.k = r.k ORDER BY rv").collect())
        assert res.to_pydict() == {"k": [1, 1, 2], "rv": [5, 35, 45]}

        res = pa.table(s.sql("SELECT * FROM l RIGHT ANTI JOIN r ON l.k = r.k ORDER BY rv").collect())
        assert res.to_pydict() == {"k": [None, 3], "rv": [15, 25]}

        # ON with residual predicate referencing both sides
        res = pa.table(s.sql("SELECT * FROM l RIGHT SEMI JOIN r ON l.k = r.k AND l.lv > r.rv ORDER BY rv").collect())
        assert res.to_pydict() == {"k": [1, 1], "rv": [5, 35]}

        res = pa.table(s.sql("SELECT * FROM l RIGHT ANTI JOIN r ON l.k = r.k AND l.lv > r.rv ORDER BY rv").collect())
        assert res.to_pydict() == {"k": [None, 3, 2], "rv": [15, 25, 45]}

        # USING
        res = pa.table(s.sql("SELECT * FROM l RIGHT SEMI JOIN r USING (k) ORDER BY rv").collect())
        assert res.to_pydict() == {"k": [1, 1, 2], "rv": [5, 35, 45]}

        res = pa.table(s.sql("SELECT * FROM l RIGHT ANTI JOIN r USING (k) ORDER BY rv").collect())
        assert res.to_pydict() == {"k": [None, 3], "rv": [15, 25]}

        # Left-side columns are not visible in the output of RIGHT SEMI/ANTI JOIN.
        with pytest.raises(ValueError, match="unknown"):
            s.sql("SELECT l.lv FROM l RIGHT SEMI JOIN r ON l.k = r.k").collect()
        with pytest.raises(ValueError, match="unknown"):
            s.sql("SELECT l.lv FROM l RIGHT ANTI JOIN r ON l.k = r.k").collect()


# DATE - DATE is a number of days, and DATE plus or minus an integer is a date, as in
# PostgreSQL and DuckDB.
def test_date_arithmetic_matches_duckdb():
    import datetime
    import duckdb
    table = pa.table({
        "a": pa.array([datetime.date(2024, 3, 1), None, datetime.date(1999, 12, 31), datetime.date(1970, 1, 1)]),
        "b": pa.array([datetime.date(2024, 2, 1), datetime.date(2020, 1, 1), None, datetime.date(2262, 4, 11)]),
        "n": pa.array([3, 4, None, -400], pa.int32()),
        "big": pa.array([1, None, 36525, -1], pa.int64()),
    })
    queries = [
        "SELECT a - b AS r FROM t",
        "SELECT a - DATE '2024-01-01' AS r FROM t",
        "SELECT DATE '2024-01-01' - b AS r FROM t",
        "SELECT a - n AS r FROM t",
        "SELECT a + n AS r FROM t",
        "SELECT n + a AS r FROM t",
        "SELECT a - 1 AS r FROM t",
        "SELECT a + 7 AS r FROM t",
        "SELECT (a - b) * 2 + n AS r FROM t",
        "SELECT avg(a - b) AS r, min(a + 1) AS lo, max(b - a) AS s FROM t",
        "SELECT a FROM t WHERE a - b > 20 ORDER BY a",
        "SELECT a - b AS r, count(*) AS c FROM t GROUP BY 1 ORDER BY 1 NULLS LAST",
        "SELECT NULL - a AS r FROM t",
        "SELECT a - NULL AS r FROM t",
        "SELECT a + NULL AS r FROM t",
        "SELECT NULL + a AS r FROM t",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.register("t", table)
        session.register("t", table)
        for sql in queries:
            got, want = pa.table(session.sql(sql).collect()), db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql
        # DuckDB takes only a 32-bit count of days. Any integer type is taken here.
        days = [None if a is None or n is None else datetime.timedelta(days=n)
                for a, n in zip(table["a"].to_pylist(), table["big"].to_pylist())]
        assert pa.table(session.sql("SELECT a + big AS r, a - big AS s FROM t").collect()).to_pydict() == {
            "r": [None if d is None else a + d for a, d in zip(table["a"].to_pylist(), days)],
            "s": [None if d is None else a - d for a, d in zip(table["a"].to_pylist(), days)]}
        # An integer minus a date has no meaning.
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT n - a FROM t").collect()


def test_sql_cast_rounding_matches_duckdb():
    import duckdb

    doubles = pa.table({
        "d": pa.array([
            178.38, 0.29, 17.999, -17.999, 0.5, 1.5, 2.5, 3.5, 4.5,
            -0.5, -1.5, -2.5, -3.5, -4.5, -0.4, 0.4, -0.0, 0.0,
            2.675, 0.145, 1.005, 0.005, -0.005, 0.015, 0.025,
            1.4999999999999998, 1.5000000000000002, None,
        ], pa.float64()),
    })
    floats = pa.table({
        "f": pa.array([
            178.38, 0.29, 0.5, 1.5, 2.5, 3.5, -0.5, -1.5, -2.5, -3.5,
            -0.4, -0.0, 2.675, 0.005, 0.015, 0.025, None,
        ], pa.float32()),
    })
    decimals = pa.table({
        "d2": pa.array([
            Decimal("0.50"), Decimal("1.50"), Decimal("2.50"), Decimal("3.50"),
            Decimal("-0.50"), Decimal("-1.50"), Decimal("-2.50"), Decimal("-3.50"),
            Decimal("17.99"), Decimal("-17.99"), Decimal("-0.49"), Decimal("0.00"),
            Decimal("0.05"), Decimal("0.15"), Decimal("0.25"), Decimal("0.35"),
            Decimal("-0.05"), Decimal("-0.15"), Decimal("-0.25"), Decimal("-0.35"),
            None,
        ], pa.decimal128(12, 2)),
        "d3": pa.array([
            Decimal("178.380"), Decimal("0.290"), Decimal("17.999"), Decimal("-17.999"),
            Decimal("2.500"), Decimal("3.500"), Decimal("-2.500"), Decimal("0.050"),
            Decimal("-0.050"), Decimal("0.000"), Decimal("0.001"), Decimal("-0.001"),
            Decimal("0.049"), Decimal("0.051"), Decimal("-0.049"), Decimal("-0.051"),
            Decimal("99.940"), Decimal("1.250"), Decimal("-1.250"), Decimal("0.500"),
            None,
        ], pa.decimal128(12, 3)),
    })
    strings = pa.table({
        "s": pa.array([
            "2.5", "3.5", "0.5", "1.5", "-0.5", "-1.5", "-2.5", "-3.5",
            " 2.5\t\n", "+2.5", "17.999", "-17.999", "2.", ".5", "-.5",
            "0.0", "-0.0", "-0.4", "-0", "1e2", "1.5e1", "1.5e0", "2.5e0",
            "5e-1", "1.5e-1", "15e-1", "25e-1", "1e-100",
            "2.49999999999999999999", "2.50000000000000000001", None,
        ], pa.string()),
    })
    large_strings = pa.table({
        "ls": pa.array(["2.5", "-2.5", "17.999", " 0.5 ", None], pa.large_string()),
    })
    unsigned_doubles = pa.table({
        "d": pa.array([0.0, -0.0, -0.4, -0.5, 0.5, 1.5, 2.5, 3.5, 255.4, None], pa.float64()),
    })
    unsigned_decimals = pa.table({
        "d2": pa.array([Decimal("0.00"), Decimal("-0.49"), Decimal("0.50"), Decimal("255.49"), None], pa.decimal128(12, 2)),
    })
    unsigned_strings = pa.table({
        "s": pa.array(["0", "-0", "0.0", "+0.0", "0.5", "2.5", "255.4", "1e2", "1e-5", None], pa.string()),
    })
    edges = pa.table({
        "d_i8": pa.array([127.4, -128.5, -0.5, None], pa.float64()),
        "f_i8": pa.array([127.4, -128.5, -0.5, None], pa.float32()),
        "d_i64": pa.array([9223372036854774784.0, -9223372036854775808.0, 0.0, None], pa.float64()),
        "d_u64": pa.array([18446744073709549568.0, -0.5, 0.0, None], pa.float64()),
        "f_i32": pa.array([2147483520.0, -2147483648.0, 0.0, None], pa.float32()),
        "dec_i64": pa.array([
            Decimal("9223372036854775807.49"), Decimal("-9223372036854775808.49"),
            Decimal("0.00"), None,
        ], pa.decimal128(21, 2)),
        "dec_u64": pa.array([
            Decimal("18446744073709551615.49"), Decimal("-0.49"), Decimal("0.00"), None,
        ], pa.decimal128(22, 2)),
        "s_i64": pa.array([
            "9223372036854775807.4", "-9223372036854775808.4", "0", None,
        ], pa.string()),
        "s_u64": pa.array([
            "18446744073709551615.4", "-0", "0", None,
        ], pa.string()),
        "dec38": pa.array([
            Decimal("0.50000000000000000000000000000000000000"),
            Decimal("-0.50000000000000000000000000000000000000"),
            Decimal("0.49999999999999999999999999999999999999"),
            None,
        ], pa.decimal128(38, 38)),
    })
    empty = pa.table({
        "d": pa.array([], pa.float64()),
        "f": pa.array([], pa.float32()),
        "dec": pa.array([], pa.decimal128(12, 3)),
        "s": pa.array([], pa.string()),
    })

    queries = [
        # Column casts matching DuckDB.
        "SELECT CAST(d AS DECIMAL(12,2)) AS c1, d::DECIMAL(12,0) AS c2, CAST(d AS BIGINT) AS c3, d::INTEGER AS c4, CAST(d AS SMALLINT) AS c5 FROM doubles",
        "SELECT CAST(f AS DECIMAL(12,2)) AS c1, f::DECIMAL(12,0) AS c2, CAST(f AS BIGINT) AS c3, f::INTEGER AS c4 FROM floats",
        "SELECT CAST(d2 AS BIGINT) AS c1, d2::INTEGER AS c2, CAST(d2 AS DECIMAL(12,1)) AS c3, d2::DECIMAL(12,0) AS c4 FROM decimals",
        "SELECT CAST(d3 AS DECIMAL(12,1)) AS c1, d3::DECIMAL(12,0) AS c2, CAST(d3 AS BIGINT) AS c3 FROM decimals",
        "SELECT CAST(s AS INTEGER) AS c1, s::BIGINT AS c2, CAST(s AS SMALLINT) AS c3 FROM strings",
        "SELECT CAST(ls AS INTEGER) AS c1, ls::BIGINT AS c2 FROM large_strings",
        "SELECT CAST(d AS UTINYINT) AS c1, CAST(d AS UBIGINT) AS c2 FROM unsigned_doubles",
        "SELECT CAST(d2 AS UTINYINT) AS c1, CAST(d2 AS UBIGINT) AS c2 FROM unsigned_decimals",
        "SELECT CAST(s AS UTINYINT) AS c1, CAST(s AS UBIGINT) AS c2 FROM unsigned_strings",
        # Boundary values that fit after rounding.
        "SELECT CAST(d_i8 AS TINYINT) AS a, CAST(f_i8 AS TINYINT) AS b, CAST(d_i64 AS BIGINT) AS c, CAST(d_u64 AS UBIGINT) AS d, CAST(f_i32 AS INTEGER) AS e FROM edges",
        "SELECT CAST(dec_i64 AS BIGINT) AS a, CAST(dec_u64 AS UBIGINT) AS b, CAST(s_i64 AS BIGINT) AS c, CAST(s_u64 AS UBIGINT) AS d, CAST(dec38 AS BIGINT) AS e FROM edges",
        # Constant / folded casts (including :: syntax).
        "SELECT CAST(178.38::DOUBLE AS DECIMAL(12,2)) AS a, CAST(0.29::DOUBLE AS DECIMAL(12,2)) AS b, CAST(17.999 AS BIGINT) AS c",
        "SELECT CAST(3.5::DOUBLE AS BIGINT) AS a, CAST(2.5::DOUBLE AS BIGINT) AS b, CAST(-2.5::DOUBLE AS BIGINT) AS c",
        "SELECT CAST(CAST(2.50 AS DECIMAL(12,2)) AS BIGINT) AS a, CAST(CAST(3.50 AS DECIMAL(12,2)) AS BIGINT) AS b, CAST(CAST(-2.50 AS DECIMAL(12,2)) AS BIGINT) AS c",
        "SELECT CAST(CAST(178.380 AS DECIMAL(12,3)) AS DECIMAL(12,1)) AS a, CAST(CAST(0.290 AS DECIMAL(12,3)) AS DECIMAL(12,1)) AS b",
        "SELECT CAST('2.5' AS INTEGER) AS a, '3.5'::BIGINT AS b, '-2.5'::TINYINT AS c, CAST(-0.0::DOUBLE AS DECIMAL(12,2)) AS d, CAST(-0.0::DOUBLE AS BIGINT) AS e",
        "SELECT CAST(1e20::DOUBLE AS DECIMAL(38,2)) AS a, CAST(1e30::DOUBLE AS DECIMAL(38,0)) AS b, CAST(1e-20::DOUBLE AS DECIMAL(38,18)) AS c",
        "SELECT CAST(NULL::DOUBLE AS DECIMAL(12,2)) AS a, CAST(NULL::DOUBLE AS BIGINT) AS b, CAST(NULL::DECIMAL(12,2) AS BIGINT) AS c, CAST(NULL::VARCHAR AS INTEGER) AS d",
        # Empty input preserves schema and defers errors on unreachable constant casts.
        "SELECT CAST(d AS DECIMAL(12,2)) AS a, CAST(f AS BIGINT) AS b, CAST(dec AS DECIMAL(12,1)) AS c, CAST(s AS INTEGER) AS d FROM empty",
        "SELECT CAST(127.5::DOUBLE AS TINYINT) AS a, CAST('abc' AS INTEGER) AS b FROM empty",
    ]

    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, tbl in [
            ("doubles", doubles), ("floats", floats), ("decimals", decimals),
            ("strings", strings), ("large_strings", large_strings),
            ("unsigned_doubles", unsigned_doubles), ("unsigned_decimals", unsigned_decimals),
            ("unsigned_strings", unsigned_strings), ("edges", edges), ("empty", empty),
        ]:
            session.register(name, tbl)
            db.register(name, tbl)

        for sql in queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql

        # Overflow, NaN/Inf, and invalid string errors must fail in both engines.
        bad_queries = [
            "SELECT CAST(127.5::DOUBLE AS TINYINT)",
            "SELECT CAST(-128.6::DOUBLE AS TINYINT)",
            "SELECT CAST(255.5::DOUBLE AS UTINYINT)",
            "SELECT CAST(-0.5000000000000001::DOUBLE AS UTINYINT)",
            "SELECT CAST(9223372036854775807.0::DOUBLE AS BIGINT)",
            "SELECT CAST(-9223372036854777856.0::DOUBLE AS BIGINT)",
            "SELECT CAST(18446744073709551615.0::DOUBLE AS UBIGINT)",
            "SELECT CAST(99.995::DOUBLE AS DECIMAL(4,2))",
            "SELECT CAST(-99.995::DOUBLE AS DECIMAL(4,2))",
            "SELECT CAST(999.5::DOUBLE AS DECIMAL(3,0))",
            "SELECT CAST(1e38::DOUBLE AS DECIMAL(38,0))",
            "SELECT CAST(127.5::FLOAT AS TINYINT)",
            "SELECT CAST(-128.50002::FLOAT AS TINYINT)",
            "SELECT CAST(255.5::FLOAT AS UTINYINT)",
            "SELECT CAST(2147483647.0::FLOAT AS INTEGER)",
            "SELECT CAST(99.995::FLOAT AS DECIMAL(4,2))",
            "SELECT CAST(127.50::DECIMAL(12,2) AS TINYINT)",
            "SELECT CAST(-128.50::DECIMAL(12,2) AS TINYINT)",
            "SELECT CAST(-0.50::DECIMAL(12,2) AS UTINYINT)",
            "SELECT CAST(9223372036854775807.50::DECIMAL(21,2) AS BIGINT)",
            "SELECT CAST(-9223372036854775808.50::DECIMAL(21,2) AS BIGINT)",
            "SELECT CAST(18446744073709551615.50::DECIMAL(22,2) AS UBIGINT)",
            "SELECT CAST(99.95::DECIMAL(4,2) AS DECIMAL(3,1))",
            "SELECT CAST(-99.95::DECIMAL(4,2) AS DECIMAL(3,1))",
            "SELECT CAST('' AS INTEGER)",
            "SELECT CAST('abc' AS INTEGER)",
            "SELECT CAST('.' AS INTEGER)",
            "SELECT CAST('+.' AS INTEGER)",
            "SELECT CAST('-.' AS INTEGER)",
            "SELECT CAST('1e' AS INTEGER)",
            "SELECT CAST('1e+' AS INTEGER)",
            "SELECT CAST('e1' AS INTEGER)",
            "SELECT CAST('1 2' AS INTEGER)",
            "SELECT CAST('2.5.0' AS INTEGER)",
            "SELECT CAST('NaN' AS INTEGER)",
            "SELECT CAST('inf' AS INTEGER)",
            "SELECT CAST('1e100' AS INTEGER)",
            "SELECT CAST('0e999999999999' AS INTEGER)",
            "SELECT CAST('0e2147483647' AS BIGINT)",
            "SELECT CAST('1e-999999999999' AS INTEGER)",
            "SELECT CAST('1e-2147483647' AS BIGINT)",
            "SELECT CAST('127.5' AS TINYINT)",
            "SELECT CAST('-128.5' AS TINYINT)",
            "SELECT CAST('-0.0' AS UTINYINT)",
            "SELECT CAST('-0.4' AS UTINYINT)",
            "SELECT CAST('-0e0' AS UTINYINT)",
            "SELECT CAST('9223372036854775807.5' AS BIGINT)",
            "SELECT CAST('-9223372036854775808.5' AS BIGINT)",
            "SELECT CAST('18446744073709551615.5' AS UBIGINT)",
        ]
        for sql in bad_queries:
            with pytest.raises(Exception), duckdb.connect() as check_db:
                check_db.sql(sql).fetchall()
            with pytest.raises((ValueError, OverflowError)):
                session.sql(sql).collect()

        # Non-finite float columns fail for both integer and decimal targets.
        for bad_val in [float("nan"), float("inf"), float("-inf")]:
            session.register("bad_d", pa.table({"x": pa.array([bad_val], pa.float64())}))
            session.register("bad_f", pa.table({"x": pa.array([bad_val], pa.float32())}))
            for tbl_name in ("bad_d", "bad_f"):
                for target in ("BIGINT", "UBIGINT", "DECIMAL(12,2)"):
                    with pytest.raises((ValueError, OverflowError)):
                        session.sql(f"SELECT CAST(x AS {target}) FROM {tbl_name}").collect()

        # INSERT and UPDATE convert values like CAST, rounding to match DuckDB.
        dml = (
            "CREATE TABLE dml_round (i INTEGER, u UTINYINT, d DECIMAL(6,1));"
            "INSERT INTO dml_round VALUES (2.5::DOUBLE, -0.5::DOUBLE, 178.38::DOUBLE),"
            "  (3.5::DOUBLE, 2.5::DECIMAL(4,1), 0.29::DOUBLE),"
            "  ('2.5', 0.5::DECIMAL(4,1), 178.380::DECIMAL(12,3));"
            "UPDATE dml_round SET i = 17.999, d = 0.290::DECIMAL(12,3) WHERE i = 2;"
        )
        session.execute(dml)
        db.execute(dml)
        got_dml = pa.table(session.sql("SELECT i, u, d FROM dml_round ORDER BY i, u, d").collect())
        want_dml = db.sql("SELECT i, u, d FROM dml_round ORDER BY i, u, d").to_arrow_table()
        assert got_dml.schema.types == want_dml.schema.types
        assert got_dml.to_pylist() == want_dml.to_pylist()

        # Python API cast() retains its documented truncation-toward-zero semantics.
        py_tbl = pa.table({
            "d": pa.array([178.38, 0.29, 17.999, 3.5, -2.5], pa.float64()),
            "dec2": pa.array([Decimal("2.50"), Decimal("3.50"), Decimal("-2.50"), Decimal("0.00"), Decimal("1.99")], pa.decimal128(12, 2)),
            "dec3": pa.array([Decimal("178.380"), Decimal("0.290"), Decimal("-1.999"), Decimal("0.000"), Decimal("1.000")], pa.decimal128(12, 3)),
        })
        q = session.from_arrow(py_tbl).select(
            qe.col("d").cast(qe.Type.decimal128(12, 2)).alias("d_dec"),
            qe.col("d").cast(qe.Type.int64).alias("d_i64"),
            qe.col("dec2").cast(qe.Type.int64).alias("dec2_i64"),
            qe.col("dec3").cast(qe.Type.decimal128(12, 1)).alias("dec3_dec1"),
        )
        py_res = pa.table(q.collect()).to_pydict()
        assert py_res["d_dec"][1:3] == [Decimal("0.28"), Decimal("17.99")]
        assert py_res["d_i64"] == [178, 0, 17, 3, -2]
        assert py_res["dec2_i64"] == [2, 3, -2, 0, 1]
        assert py_res["dec3_dec1"][:3] == [Decimal("178.3"), Decimal("0.2"), Decimal("-1.9")]
        with pytest.raises(ValueError):
            session.from_arrow(pa.table({"s": ["2.5"]})).select(qe.col("s").cast(qe.Type.int32)).collect()
