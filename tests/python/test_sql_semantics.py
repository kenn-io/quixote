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


def test_temporal_casts_and_comparisons_match_duckdb():
    import datetime
    import duckdb

    table = pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6], pa.int32()),
        "d": pa.array([
            datetime.date(2024, 3, 1),
            datetime.date(1970, 1, 1),
            datetime.date(1969, 12, 31),
            datetime.date(1999, 12, 31),
            datetime.date(2000, 2, 29),
            None,
        ], pa.date32()),
        "ts": pa.array([
            datetime.datetime(2024, 3, 1, 0, 0, 0),
            datetime.datetime(1970, 1, 1, 12, 34, 56, 789000),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 999999),
            datetime.datetime(1999, 12, 31, 0, 0, 0, 1),
            datetime.datetime(2000, 2, 28, 23, 59, 59, 999999),
            None,
        ], pa.timestamp("us")),
        "ts_s": pa.array([
            datetime.datetime(2024, 3, 1, 12, 34, 56),
            datetime.datetime(1970, 1, 1, 0, 0, 0),
            datetime.datetime(1969, 12, 31, 23, 59, 59),
            datetime.datetime(2000, 1, 1, 0, 0, 0),
            datetime.datetime(2000, 2, 29, 0, 0, 0),
            None,
        ], pa.timestamp("s")),
        "ts_ms": pa.array([
            datetime.datetime(2024, 3, 1, 12, 34, 56, 780000),
            datetime.datetime(1970, 1, 1, 0, 0, 0, 100000),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 999000),
            datetime.datetime(1999, 12, 31, 0, 0, 0, 0),
            datetime.datetime(2000, 2, 29, 0, 0, 0, 500000),
            None,
        ], pa.timestamp("ms")),
        "ts_ns": pa.array([
            1709296496789000001,
            0,
            -1000,
            946684799999999000,
            951782400000000000,
            None,
        ], pa.timestamp("ns")),
        "ts_tz": pa.array([
            datetime.datetime(2024, 3, 1, 0, 0, 0, tzinfo=datetime.timezone.utc),
            datetime.datetime(1970, 1, 1, 12, 34, 56, 789000, tzinfo=datetime.timezone.utc),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=datetime.timezone.utc),
            datetime.datetime(1999, 12, 31, 0, 0, 0, tzinfo=datetime.timezone.utc),
            datetime.datetime(2000, 2, 29, 1, 2, 3, tzinfo=datetime.timezone.utc),
            None,
        ], pa.timestamp("us", tz="UTC")),
        "tm": pa.array([0, 3661500000, 86399999999, 32701000000, 45296000001, None], pa.time64("us")),
        "s_date": pa.array([
            "2024-03-01",
            " 1970-01-01 ",
            "1969-12-31",
            "2024-3-1",
            "2024-03-01 12:34:56",
            None,
        ], pa.string()),
        "s_ts": pa.array([
            "2024-03-01 12:34:56.789",
            "2024-03-01T12:34:56",
            "2024-03-01",
            "1969-12-31 23:59:59.999999",
            " 2024-03-01 09:05 ",
            None,
        ], pa.string()),
        "s_tz": pa.array([
            "2024-03-01 12:34:56+02:00",
            "2024-03-01 12:34:56Z",
            "2024-03-01 00:00:00-05:30",
            "1970-01-01 00:00:00+00",
            "2024-03-01 12:34:56.123456+00",
            None,
        ], pa.string()),
        "s_time": pa.array([
            "00:00:00",
            "01:01:01.5",
            "23:59:59.999999",
            "09:05",
            " 12:34:56.000001 ",
            None,
        ], pa.string()),
    })
    queries = [
        # Timestamp -> Date and Date -> Timestamp across units and zones
        "SELECT CAST(ts AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_s AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_ms AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_ns AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_tz AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMP) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMP(0)) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMP(3)) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMP(9)) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMPTZ) AS r FROM t ORDER BY id",
        "SELECT CAST(ts AS TIME) AS r FROM t ORDER BY id",
        # Temporal -> VARCHAR
        "SELECT CAST(d AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_s AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_ms AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_ns AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_tz AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(tm AS VARCHAR) AS r FROM t ORDER BY id",
        # VARCHAR -> Temporal
        "SELECT CAST(s_date AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(s_ts AS TIMESTAMP) AS r FROM t ORDER BY id",
        "SELECT CAST(s_tz AS TIMESTAMPTZ) AS r FROM t ORDER BY id",
        "SELECT CAST(s_tz AS TIMESTAMP) AS r FROM t ORDER BY id",
        "SELECT CAST(s_time AS TIME) AS r FROM t ORDER BY id",
        # Date / Timestamp comparisons across all units and zones
        "SELECT d > ts AS gt, d >= ts AS ge, d < ts AS lt, d <= ts AS le, d = ts AS eq, d != ts AS ne FROM t ORDER BY id",
        "SELECT ts > d AS gt, ts = d AS eq, d IS DISTINCT FROM ts AS df FROM t ORDER BY id",
        "SELECT d > ts_s AS s, d > ts_ms AS ms, d > ts_ns AS ns, d > ts_tz AS tz FROM t ORDER BY id",
        "SELECT id FROM t WHERE d >= ts ORDER BY id",
        "SELECT id FROM t WHERE d > TIMESTAMP '1999-12-31 00:00:00' ORDER BY id",
        # BETWEEN, IN, COALESCE, CASE, NULLIF, set ops, JOIN
        "SELECT d BETWEEN TIMESTAMP '1970-01-01 00:00:00' AND TIMESTAMP '2000-02-29 00:00:00' AS r FROM t ORDER BY id",
        "SELECT d IN (TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '1970-01-01 12:00:00', NULL) AS r FROM t ORDER BY id",
        "SELECT COALESCE(d, ts) AS r FROM t ORDER BY id",
        "SELECT CASE WHEN id % 2 = 0 THEN d ELSE ts END AS r FROM t ORDER BY id",
        "SELECT NULLIF(ts, d) AS r FROM t ORDER BY id",
        "SELECT d AS v FROM t UNION ALL SELECT ts AS v FROM t ORDER BY v NULLS LAST",
        "SELECT a.id FROM t a JOIN t b ON a.d = b.ts ORDER BY a.id",
        # Constant / boundary dates including BC and >4-digit years
        "SELECT CAST(DATE '0001-01-01' AS VARCHAR) AS a, CAST(DATE '9999-12-31' AS VARCHAR) AS b,"
        " CAST(DATE '9999-12-31' + 1 AS VARCHAR) AS c, CAST(DATE '0001-01-01' - 1 AS VARCHAR) AS d,"
        " CAST(DATE '0001-01-01' - 367 AS VARCHAR) AS e",
        "SELECT CAST(TIMESTAMP '0000-01-01 12:34:56' AS VARCHAR) AS a,"
        " CAST(TIMESTAMP '2024-03-01 12:34:56.100000' AS VARCHAR) AS b,"
        " CAST(TIMESTAMP '2024-03-01 12:34:56.000000' AS VARCHAR) AS c",
        "SELECT CAST(CAST('0001-12-31 (BC)' AS DATE) AS VARCHAR) AS r",
    ]
    duckdb_unit_map = {
        "TIMESTAMP(0)": "TIMESTAMP_S",
        "TIMESTAMP(3)": "TIMESTAMP_MS",
        "TIMESTAMP(9)": "TIMESTAMP_NS",
    }
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        db.register("t", table)
        session.register("t", table)
        for sql in queries:
            duck_sql = sql
            for qx_t, duck_t in duckdb_unit_map.items():
                duck_sql = duck_sql.replace(qx_t, duck_t)
            got, want = pa.table(session.sql(sql).collect()), db.sql(duck_sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql

        # Sub-microsecond nanosecond timestamps near midnight floor to the UTC day and time
        # (DuckDB rounds through microsecond TIMESTAMP, turning both into the next day/midnight).
        session.register("near_midnight_ns", pa.table({"ns": pa.array([-1, 946684799999999999], pa.timestamp("ns"))}))
        ns_out = pa.table(session.sql(
            "SELECT CAST(ns AS DATE) AS d, CAST(ns AS TIME) AS tm, CAST(ns AS VARCHAR) AS s FROM near_midnight_ns"
        ).collect())
        assert ns_out.to_pydict() == {
            "d": [datetime.date(1969, 12, 31), datetime.date(1999, 12, 31)],
            "tm": [datetime.time(23, 59, 59, 999999), datetime.time(23, 59, 59, 999999)],
            "s": ["1969-12-31 23:59:59.999999999", "1999-12-31 23:59:59.999999999"],
        }

        # Named non-UTC timezone is preserved through unification and casts (UTC calendar semantics).
        session.register("named_tz", pa.table({
            "d": pa.array([datetime.date(1970, 1, 1), datetime.date(2024, 3, 1), None], pa.date32()),
            "ts_ny": pa.array([0, 1709296496789000, None], pa.timestamp("us", tz="America/New_York")),
        }))
        ny_out = pa.table(session.sql(
            "SELECT d = ts_ny AS eq, COALESCE(d, ts_ny) AS coal, CAST(ts_ny AS DATE) AS d_out,"
            " CAST(ts_ny AS VARCHAR) AS s_out FROM named_tz"
        ).collect())
        assert ny_out.schema.field("coal").type == pa.timestamp("us", tz="America/New_York")
        assert ny_out["eq"].to_pylist() == [True, False, None]
        assert ny_out["d_out"].to_pylist() == [datetime.date(1970, 1, 1), datetime.date(2024, 3, 1), None]
        assert ny_out["s_out"].to_pylist() == ["1970-01-01 00:00:00+00", "2024-03-01 12:34:56.789+00", None]

        # Time32(s), Time32(ms), Time64(ns), Timestamp -> Time32, and date-prefixed text -> TIME.
        session.register("times_all", pa.table({
            "ts": pa.array([0, 3661500000, -1, None], pa.timestamp("us")),
            "t_s": pa.array([0, 3661, 86399, None], pa.time32("s")),
            "t_ms": pa.array([0, 3661500, 86399999, None], pa.time32("ms")),
            "t_ns": pa.array([0, 3661000000001, 86399999999999, None], pa.time64("ns")),
            "s_t": pa.array(["00:00:00", "01:01:01.5", "2024-03-01 23:59:59.999999", None], pa.large_string()),
            "s_ts": pa.array(["1970-01-01 00:00:00", "2024-03-01 01:02:03.456", "2024-03-01 1:2:3", None], pa.large_string()),
        }))
        t_out = pa.table(session.sql(
            "SELECT CAST(ts AS TIME(0)) AS ts_s, CAST(ts AS TIME(3)) AS ts_ms,"
            " CAST(t_s AS VARCHAR) AS s0, CAST(t_ms AS VARCHAR) AS s3, CAST(t_ns AS VARCHAR) AS s9,"
            " CAST(s_t AS TIME(0)) AS p0, CAST(s_t AS TIME(3)) AS p3, CAST(s_t AS TIME(9)) AS p9,"
            " CAST(CAST(ts AS VARCHAR) AS TIME) AS ts_rt,"
            " CAST(s_ts AS TIMESTAMP(0)) AS pts0, CAST(s_ts AS TIMESTAMP(3)) AS pts3,"
            " CAST(s_ts AS TIMESTAMP(9)) AS pts9 FROM times_all"
        ).collect())
        assert t_out.schema.types == [
            pa.time32("s"), pa.time32("ms"),
            pa.string(), pa.string(), pa.string(),
            pa.time32("s"), pa.time32("ms"), pa.time64("ns"),
            pa.time64("us"),
            pa.timestamp("s"), pa.timestamp("ms"), pa.timestamp("ns"),
        ]
        assert t_out["ts_s"].cast(pa.int32()).to_pylist() == [0, 3661, 86399, None]
        assert t_out["ts_ms"].cast(pa.int32()).to_pylist() == [0, 3661500, 86399999, None]
        assert t_out["s0"].to_pylist() == ["00:00:00", "01:01:01", "23:59:59", None]
        assert t_out["s3"].to_pylist() == ["00:00:00", "01:01:01.5", "23:59:59.999", None]
        assert t_out["s9"].to_pylist() == ["00:00:00", "01:01:01.000000001", "23:59:59.999999999", None]
        assert t_out["p0"].cast(pa.int32()).to_pylist() == [0, 3661, 86399, None]
        assert t_out["p3"].cast(pa.int32()).to_pylist() == [0, 3661500, 86399999, None]
        assert t_out["p9"].cast(pa.int64()).to_pylist() == [0, 3661500000000, 86399999999000, None]
        assert t_out["ts_rt"].cast(pa.int64()).to_pylist() == [0, 3661500000, 86399999999, None]
        assert t_out["pts0"].cast(pa.int64()).to_pylist() == [0, 1709254923, 1709254923, None]
        assert t_out["pts3"].cast(pa.int64()).to_pylist() == [0, 1709254923456, 1709254923000, None]
        assert t_out["pts9"].cast(pa.int64()).to_pylist() == [0, 1709254923456000000, 1709254923000000000, None]

        # Empty input preserves output types.
        empty = table.slice(0, 0)
        session.register("empty_t", empty)
        out = pa.table(session.sql(
            "SELECT CAST(ts AS DATE) AS a, CAST(d AS TIMESTAMP) AS b, CAST(d AS VARCHAR) AS c,"
            " CAST(s_date AS DATE) AS e, d > ts AS f FROM empty_t"
        ).collect())
        assert out.num_rows == 0
        assert out.schema.types == [pa.date32(), pa.timestamp("us"), pa.string(), pa.date32(), pa.bool_()]

        # Date64 and LargeUtf8 conversions (values asserted for every column).
        session.register("d64", pa.table({
            "d64": pa.array([0, -1, 86400000, None], pa.date64()),
            "ls": pa.array(["2024-03-01", "1969-12-31", "2000-02-29", None], pa.large_string()),
        }))
        out = pa.table(session.sql(
            "SELECT CAST(d64 AS VARCHAR) AS s, CAST(d64 AS LARGE_VARCHAR) AS ls_out,"
            " CAST(ls AS DATE) AS d32, CAST(ls AS DATE64) AS d64_out FROM d64"
        ).collect())
        assert out.schema.types == [pa.string(), pa.large_string(), pa.date32(), pa.date64()]
        assert out["s"].to_pylist() == ["1970-01-01", "1969-12-31", "1970-01-02", None]
        assert out["ls_out"].to_pylist() == ["1970-01-01", "1969-12-31", "1970-01-02", None]
        assert out["d32"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1969, 12, 31), datetime.date(2000, 2, 29), None]
        assert out["d64_out"].cast(pa.int64()).to_pylist() == [19783 * 86400000, -86400000, 11016 * 86400000, None]

        # Date64 compared with Timestamp(0) preserves Date64's millisecond precision.
        session.register("d64_cmp", pa.table({
            "d64": pa.array([1500], pa.date64()),
            "ts_s": pa.array([1], pa.timestamp("s")),
        }))
        assert pa.table(session.sql("SELECT d64 > ts_s AS gt, COALESCE(d64, ts_s) AS c FROM d64_cmp").collect()).to_pydict() == {
            "gt": [True],
            "c": [datetime.datetime(1970, 1, 1, 0, 0, 1, 500000)],
        }

        # Overflow and invalid-input errors: each bad string is tested individually.
        session.register("bad_range", pa.table({
            "d_far": pa.array([datetime.date(1, 1, 1)], pa.date32()),
            "d_max": pa.array([2**31 - 1], pa.int32()).cast(pa.date32()),
            "ts_huge_s": pa.array([2**62], pa.timestamp("s")),
        }))
        for bad_sql in [
            "SELECT CAST(d_far AS TIMESTAMP(9)) FROM bad_range",
            "SELECT CAST(d_max AS TIMESTAMP) FROM bad_range",
            "SELECT CAST(ts_huge_s AS DATE) FROM bad_range",
        ]:
            with pytest.raises(ValueError):
                session.sql(bad_sql).collect()

        for bad_val in ["2023-02-29", "not-a-date", "", "2024-03-01 garbage", "2024-03-01 25:00:00", "0000-01-01 (BC)"]:
            session.register("one_bad", pa.table({"s": pa.array([bad_val], pa.string())}))
            for target_t in ["DATE", "TIMESTAMP", "TIME"]:
                with pytest.raises(ValueError, match="invalid cast"):
                    session.sql(f"SELECT CAST(s AS {target_t}) FROM one_bad").collect()

        # Invalid strings in untaken CASE arms (both column and folded constant) or filtered rows do not fail.
        session.register("bad_deferred", pa.table({
            "s_ok_and_bad": pa.array(["2024-03-01", "not-a-date"], pa.string()),
            "keep": pa.array([True, False]),
        }))
        deferred = pa.table(session.sql(
            "SELECT CASE WHEN keep THEN CAST(s_ok_and_bad AS DATE) ELSE DATE '1970-01-01' END AS r,"
            " CASE WHEN NOT keep THEN DATE '1970-01-01' ELSE"
            "   CASE WHEN keep THEN DATE '2024-03-01' ELSE CAST(CAST(DATE '2024-01-01' AS VARCHAR) || 'y' AS DATE) END"
            " END AS folded_r FROM bad_deferred"
        ).collect())
        assert deferred["r"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1)]
        assert deferred["folded_r"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1)]
        filtered = pa.table(session.sql("SELECT CAST(s_ok_and_bad AS DATE) AS r FROM bad_deferred WHERE keep").collect())
        assert filtered["r"].to_pylist() == [datetime.date(2024, 3, 1)]

        # Incompatible DATE/VARCHAR mixing still raises a type error without an explicit cast.
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT d > s_date FROM t").collect()
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT COALESCE(d, s_date) FROM t").collect()
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT d + ts FROM t").collect()

        # Python expression API casts directly across units, Time32/Time64, and LargeUtf8.
        q = session.from_arrow(table.slice(0, 3))
        py_out = pa.table(q.select(
            qe.col("ts").cast(qe.Type.date32).alias("ts_to_d"),
            qe.col("ts_ns").cast(qe.Type.date32).alias("ns_to_d"),
            qe.col("d").cast(qe.Type.timestamp("s")).alias("d_to_s_ts"),
            qe.col("d").cast(qe.Type.timestamp("us", tz="UTC")).alias("d_to_tz"),
            qe.col("ts").cast(qe.Type.time("s")).alias("ts_to_t32"),
            qe.col("d").cast(qe.Type.large_utf8()).alias("d_to_ls"),
            qe.col("tm").cast(qe.Type.utf8).alias("tm_to_s"),
            qe.col("s_date").cast(qe.Type.large_utf8()).cast(qe.Type.date32).alias("ls_to_d"),
            qe.col("s_ts").cast(qe.Type.timestamp("ms")).alias("s_to_ts_ms"),
        ).collect())
        assert py_out["ts_to_d"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1), datetime.date(1969, 12, 31)]
        assert py_out["ns_to_d"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1), datetime.date(1969, 12, 31)]
        assert py_out["d_to_s_ts"].type == pa.timestamp("s")
        assert py_out["d_to_tz"].type == pa.timestamp("us", tz="UTC")
        assert py_out["ts_to_t32"].cast(pa.int32()).to_pylist() == [0, 45296, 86399]
        assert py_out["d_to_ls"].type == pa.large_string()
        assert py_out["d_to_ls"].to_pylist() == ["2024-03-01", "1970-01-01", "1969-12-31"]
        assert py_out["tm_to_s"].to_pylist() == ["00:00:00", "01:01:01.5", "23:59:59.999999"]
        assert py_out["ls_to_d"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1), datetime.date(1969, 12, 31)]
        assert py_out["s_to_ts_ms"].type == pa.timestamp("ms")
        assert py_out["s_to_ts_ms"].to_pylist() == [
            datetime.datetime(2024, 3, 1, 12, 34, 56, 789000),
            datetime.datetime(2024, 3, 1, 12, 34, 56),
            datetime.datetime(2024, 3, 1, 0, 0),
        ]
