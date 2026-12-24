"""WITH RECURSIVE. The rounds themselves are tested in tests/native/iterate_test.cc."""
import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

EDGES = pa.table({"a": pa.array([1, 2, 3, 4, 2, 9, 5], pa.int64()), "b": pa.array([2, 3, 4, 5, 6, 10, 2], pa.int64())})
STAFF = pa.table({"id": pa.array([1, 2, 3, 4, 5, 6, 7], pa.int64()),
                  "boss": pa.array([None, 1, 1, 2, 2, 4, None], pa.int64()),
                  "name": ["ann", "bob", "cid", "dee", "eve", "fay", "gus"],
                  "pay": pa.array([90, 70, 60, 50, 40, 30, 20], pa.int64())})
TABLES = {"e": EDGES, "staff": STAFF, "t": pa.table({"n": pa.array([100], pa.int64())}),
          "zoned": pa.table({"at": pa.array([0], pa.timestamp("us", "UTC"))})}


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param) as rt, qe.Session(rt) as s:
        for name, table in TABLES.items():
            s.register(name, table)
        yield s


@pytest.fixture(scope="module")
def duck():
    with duckdb.connect(config={"python_enable_replacements": False, "threads": 2}) as con:
        for name, table in TABLES.items():
            con.register(name, table)
        yield con


def rows(query):
    return [tuple(row.values()) for row in query.collect().to_arrow().to_pylist()]


def ordered(found):
    return sorted(found, key=lambda row: [(value is None, str(type(value)), value) for value in row])


COUNT = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) "
REACH = "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e JOIN r ON a = n) "
BELOW = """WITH RECURSIVE below AS (
    SELECT id, name, 0 AS depth, name AS path FROM staff WHERE boss IS NULL
    UNION ALL
    SELECT s.id, s.name, b.depth + 1, b.path || '/' || s.name FROM staff s JOIN below b ON s.boss = b.id) """

SAME = {
    "a table function in the last part": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + i FROM r, range(1, 4) g(i) WHERE n + i < 12) SELECT * FROM r",
    "a series of numbers": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n * 2 + b FROM r, (VALUES (0), (1)) v(b) WHERE n * 2 + b <= 100) SELECT * FROM r",
    "count": COUNT + "SELECT * FROM r",
    "reach": REACH + "SELECT * FROM r",
    "tree": BELOW + "SELECT * FROM below",
    "tree joined and grouped": BELOW + "SELECT depth, count(*), sum(pay) FROM below JOIN staff USING (id) GROUP BY depth",
    "duplicate rows": "WITH RECURSIVE r(n) AS (SELECT * FROM (VALUES (1), (1)) UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
    "duplicates dropped": "WITH RECURSIVE r(n) AS (SELECT * FROM (VALUES (1), (1), (NULL), (NULL)) UNION SELECT n + 1 FROM r WHERE n < 3 OR n IS NULL) SELECT * FROM r",
    "VALUES first": "WITH RECURSIVE r(n) AS (VALUES (1), (10) UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
    "a short list of names": "WITH RECURSIVE r(n) AS (SELECT 1 AS a, 10 AS b UNION ALL SELECT n + 1, b * 2 FROM r WHERE n < 4) SELECT b, n FROM r",
    "a short list in the last part": "WITH RECURSIVE r(n) AS (SELECT 1 AS a, 10 AS b UNION ALL SELECT x.z + 1, x.b + 1 FROM r AS x(z) WHERE x.z < 4) SELECT n, b FROM r",
    "names of the first part": "WITH RECURSIVE r AS (SELECT 1 AS \"N\", 'x' AS s UNION ALL SELECT n + 1, r.s || 'y' FROM r WHERE N < 3) SELECT n, s FROM r",
    # Everything before the last UNION comes first.
    "three parts": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT n + 2 FROM r WHERE n < 6) SELECT * FROM r",
    "two steps": "WITH RECURSIVE r(n) AS (SELECT 1 UNION (SELECT n + 2 FROM r WHERE n < 9 UNION ALL SELECT n * 2 FROM r WHERE n < 9)) SELECT * FROM r",
    "parentheses": "WITH RECURSIVE r(n) AS ((SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3)) SELECT * FROM r",
    # Each read of the name in a round sees the rows of the round before.
    "self join": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT x.n + y.n FROM r x JOIN r y ON x.n = y.n WHERE x.n < 50) SELECT * FROM r",
    "outer join": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT b FROM r LEFT JOIN e ON a = n AND b > a WHERE n IS NOT NULL) SELECT * FROM r",
    "IN": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e WHERE a IN (SELECT n FROM r)) SELECT * FROM r",
    "NOT IN": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e WHERE a IN (SELECT n FROM r) AND b NOT IN (SELECT n + 1 FROM r WHERE n = 3)) SELECT * FROM r",
    "correlated EXISTS": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e WHERE EXISTS (SELECT 1 FROM r WHERE r.n = e.a)) SELECT * FROM r",
    "correlated by another comparison": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e WHERE EXISTS (SELECT 1 FROM r WHERE r.n >= e.a AND r.n < e.b)) SELECT * FROM r",
    "a value for each row": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT (SELECT max(b) FROM e WHERE a = r.n AND b > a) FROM r WHERE n IS NOT NULL) SELECT * FROM r",
    "a value for all": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT (SELECT max(n) + 1 FROM r) WHERE (SELECT max(n) FROM r) < 3) SELECT * FROM r",
    "LATERAL": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT x FROM r CROSS JOIN LATERAL (SELECT max(b) AS x FROM e WHERE a = r.n AND b > a) WHERE x IS NOT NULL) SELECT * FROM r",
    "aggregate": "WITH RECURSIVE r(n, c) AS (SELECT 1, 1 UNION ALL SELECT n + 1, count(*) + sum(c) FROM r, (VALUES (1), (2)) v WHERE n < 4 GROUP BY n) SELECT * FROM r",
    "window": "WITH RECURSIVE r(n, k) AS (SELECT b, a FROM e UNION ALL SELECT n, k + 1 FROM (SELECT n, k, row_number() OVER (ORDER BY n, k) AS i FROM r) WHERE i <= 3 AND k < 6) SELECT * FROM r",
    "sorted and limited rounds": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (SELECT b FROM e JOIN r ON a = n WHERE b > a ORDER BY b DESC LIMIT 1)) SELECT * FROM r",
    # A count has a row for no rows, so it never ends by itself.
    "a round over no rows": "WITH RECURSIVE r(n) AS (SELECT 1 WHERE false UNION ALL SELECT count(*) FROM r) SELECT * FROM r LIMIT 3",
    "LIMIT ends it": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r LIMIT 4",
    # The first part decides on the types.
    "cast to the first type": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1.5 FROM r WHERE n < 5) SELECT * FROM r",
    "cast to a decimal": "WITH RECURSIVE r(n) AS (SELECT 1::DECIMAL(4,1) UNION ALL SELECT n * 1.55 FROM r WHERE n < 4) SELECT * FROM r",
    "cast to text": "WITH RECURSIVE r(n) AS (SELECT 'a' UNION ALL SELECT 5 FROM r WHERE n = 'a') SELECT * FROM r",
    "cast to a date": "WITH RECURSIVE r(d) AS (SELECT DATE '2024-02-27' UNION ALL SELECT d + 1 FROM r WHERE d < DATE '2024-03-02') SELECT * FROM r",
    "NULL in the last part": "WITH RECURSIVE r(n, s) AS (SELECT 1, 'x' UNION ALL SELECT n + 1, NULL FROM r WHERE n < 3) SELECT * FROM r",
    # Without a read of its own name, an expression after RECURSIVE is like any other.
    "not recursive": "WITH RECURSIVE a AS (SELECT 1 AS n UNION ALL SELECT 2), b AS (SELECT n * 10 AS m FROM a) SELECT * FROM a, b",
    "one of several": "WITH RECURSIVE x AS (SELECT 5 AS n), r(n) AS (SELECT n FROM x UNION ALL SELECT r.n - 1 FROM r, x WHERE r.n > x.n - 3), y AS (SELECT max(n) AS m FROM r) SELECT * FROM r, y",
    "MATERIALIZED": "WITH RECURSIVE r(n) AS MATERIALIZED (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
    # The name means another table wherever it is not the recursion.
    "a table in the first part": "WITH RECURSIVE e(a) AS (SELECT a FROM e WHERE b = 2 UNION SELECT a + 1 FROM e WHERE a < 7) SELECT * FROM e",
    "a table without UNION": "WITH RECURSIVE t AS (SELECT n + 1 AS n FROM t) SELECT * FROM t",
    "a table under INTERSECT": "WITH RECURSIVE e AS (SELECT a FROM e INTERSECT SELECT b FROM e) SELECT * FROM e",
    "a schema": "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT u.n + 1 FROM main.t AS u WHERE u.n < 3) SELECT * FROM t",
    "hidden by another WITH": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (WITH r AS (SELECT 7 AS n) SELECT n + 1 FROM r WHERE n < 9)) SELECT * FROM r",
    # WITH inside the expression. In the last part, the name means the recursion in spite of a WITH for both parts.
    "the same name in WITH for both parts": "WITH RECURSIVE r(n) AS (WITH r AS (SELECT 7 AS n) SELECT n FROM r UNION ALL SELECT n + 1 FROM r WHERE n < 9) SELECT * FROM r",
    "read only by a WITH that nothing reads": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (WITH unused AS (SELECT * FROM r) SELECT 2)) SELECT * FROM r",
    "WITH in parentheses": "WITH RECURSIVE t(n) AS ((WITH x AS (SELECT 2 AS k) SELECT k FROM x UNION ALL SELECT n + k FROM t, x WHERE n < 9)) SELECT * FROM t",
    "WITH for both parts": "WITH RECURSIVE r(n) AS (WITH x AS (SELECT 2 AS k) SELECT k FROM x UNION ALL SELECT n + k FROM r, x WHERE n < 9) SELECT * FROM r",
    "WITH in the last part": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (WITH x AS (SELECT * FROM r) SELECT x.n + y.n FROM x, x AS y WHERE x.n < 9)) SELECT * FROM r",
    "one inside another": """WITH RECURSIVE o(n) AS (SELECT 1 UNION ALL (
        WITH RECURSIVE i(m) AS (SELECT n FROM o UNION ALL SELECT m + n FROM i, o WHERE m < 6 * n)
        SELECT max(m) FROM i HAVING max(m) < 300)) SELECT * FROM o""",
    # Where a query can stand.
    "read twice": COUNT + "SELECT x.n, y.n FROM r x JOIN r y ON x.n = y.n + 1",
    "in FROM": "SELECT * FROM (" + COUNT + "SELECT * FROM r) s JOIN e ON n = a",
    "in a subquery": "SELECT a, (" + REACH + "SELECT count(*) FROM r) AS c FROM e WHERE b IN (" + REACH + "SELECT n FROM r)",
    "correlated outside of it": "SELECT a, (" + COUNT + "SELECT count(*) FROM r WHERE n <= a) AS c FROM e",
    "under UNION": COUNT + "SELECT n FROM r UNION ALL SELECT a FROM e",
}


@pytest.mark.parametrize("sql", SAME.values(), ids=SAME)
def test_same_rows_as_duckdb(session, duck, sql):
    found = rows(session.sql(sql))
    assert found
    assert ordered(found) == ordered(duck.execute(sql).fetchall())


def test_parentheses_with_their_own_clauses(session):
    # DuckDB refuses these.
    assert ordered(rows(session.sql("WITH RECURSIVE t(n) AS (WITH y AS (SELECT 1 AS k) ((WITH x AS (SELECT k + 1 AS k FROM y) SELECT k FROM x "
                                    "UNION ALL SELECT n + x.k FROM t, x, y WHERE n < 7))) SELECT * FROM t"))) == [(2,), (4,), (6,), (8,)]
    assert rows(session.sql("WITH RECURSIVE t(n) AS ((WITH x AS (SELECT 2 AS k) SELECT k FROM x UNION ALL SELECT 5 ORDER BY 1 DESC) LIMIT 1) "
                            "SELECT * FROM t")) == [(5,)]


@pytest.mark.parametrize("sql, expected", [
    ("SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 4", [1, 2, 3, 4]),
    ("SELECT 1 UNION SELECT n + 1 FROM r LIMIT 4", [1, 2, 3, 4]),
    # It counts all rows, also those of the first part. A part of a round can be cut off.
    ("SELECT * FROM (VALUES (1), (2), (3)) UNION ALL SELECT n + 10 FROM r LIMIT 2", [1, 2]),
    ("SELECT * FROM (VALUES (1), (2)) UNION ALL SELECT n + 10 FROM r LIMIT 5", None),
    # The rows that OFFSET leaves out still go into the next round.
    ("SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 3 OFFSET 2", [3, 4, 5]),
    ("SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4 OFFSET 2", [3, 4]),
    ("SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 0", []),
    ("((SELECT 1 UNION ALL SELECT n + 1 FROM r) LIMIT 6) LIMIT 3 OFFSET 1", [2, 3, 4]),
])
def test_limit_for_all_rows(session, sql, expected):
    """As in SQLite, a safeguard against a recursion without end. DuckDB and PostgreSQL refuse it."""
    found = rows(session.sql(f"WITH RECURSIVE r(n) AS ({sql}) SELECT * FROM r"))
    assert found == [(n,) for n in expected] if expected is not None else len(found) == 5
    # Whoever reads it sees the same rows.
    twice = session.sql(f"WITH RECURSIVE r(n) AS ({sql}) SELECT count(*) FROM r x JOIN r y ON x.n = y.n")
    assert rows(twice) == [(len(found),)]


@pytest.mark.parametrize("statement", [
    "WITH RECURSIVE r(id, parent, depth) AS (SELECT id, {null}, 0 FROM staff WHERE boss IS NULL UNION ALL "
    "SELECT s.id, r.id, depth + 1 FROM staff s JOIN r ON s.boss = r.id) SELECT * FROM r",
    "WITH RECURSIVE r(id, parent) AS (SELECT id, {null} FROM staff WHERE boss IS NULL UNION "
    "SELECT s.id, coalesce(r.parent, r.id) FROM staff s JOIN r ON s.boss = r.id WHERE parent IS NULL OR parent < 9) SELECT * FROM r",
    # The subqueries are planned with each type that the column could have.
    "WITH RECURSIVE r(id, parent) AS (SELECT 1, {null} UNION ALL SELECT s.id, r.id FROM staff s JOIN r ON s.boss = r.id "
    "WHERE NOT EXISTS (SELECT 1 FROM staff q WHERE q.id = r.parent AND q.pay > 80) AND r.id IN (SELECT boss FROM staff)) SELECT * FROM r",
    # It stays null.
    "WITH RECURSIVE r(n, parent) AS (SELECT 1, {null} UNION ALL SELECT n + 1, parent FROM r WHERE n < 3) SELECT * FROM r",
    "WITH RECURSIVE r(n, parent) AS (SELECT 1, {null} UNION ALL SELECT n + 1, NULL FROM r WHERE n < 3 AND parent IS NULL) SELECT * FROM r",
    "WITH RECURSIVE r(n, parent) AS (SELECT 1, {null} UNION ALL SELECT n + 1, max(parent) FROM r WHERE n < 3 GROUP BY n) SELECT * FROM r",
    # Each takes the type of the one before it.
    "WITH RECURSIVE r(n, a, b, c) AS (SELECT 1, {null}, {null}, {null} UNION ALL SELECT n + 1, n, a, b FROM r WHERE n < 6) SELECT * FROM r",
])
def test_null_takes_the_type_of_the_last_part(session, duck, statement):
    found = session.sql(statement.format(null="NULL"))
    assert ordered(rows(found)) == ordered(duck.execute(statement.format(null="NULL::BIGINT")).fetchall())


def test_types_that_a_null_takes(session):
    for value, kind in (("DATE '2024-01-01'", pa.date32()), ("'x'", pa.string()), ("1.5", pa.decimal128(2, 1)), ("n::INTEGER", pa.int32()),
                        ("n::SMALLINT", pa.int16()), ("n::TINYINT", pa.int8()), ("coalesce(v, n::SMALLINT)", pa.int16()),
                        ("v", pa.int32()), ("max(v) OVER ()", pa.int32()), ("CASE WHEN v IS NULL OR v > DATE '2024-01-01' THEN DATE '2024-02-02' END", pa.date32()),
                        ("CASE WHEN v IS NULL THEN 'x' ELSE v || 'y' END", pa.string()), ("coalesce(v, n > 5)", pa.bool_()), ("struct_pack(a := n)", pa.struct([("a", pa.int64())])), ("n > 1", pa.bool_()),
                        # hour() takes nothing but a timestamp.
                        ("CASE WHEN v IS NULL OR hour(v) = 5 THEN TIMESTAMP '2024-01-01 05:00:00' END", pa.timestamp("us"))):
        table = session.sql(f"WITH RECURSIVE r(n, v) AS (SELECT 1, NULL UNION ALL SELECT n + 1, {value} FROM r WHERE n < 2) "
                            "SELECT v FROM r ORDER BY n").collect().to_arrow()
        assert table.schema.types == [kind] and table["v"].null_count == (2 if value in ("v", "max(v) OVER ()") else 1), value
    # Two columns with functions that take different types.
    assert rows(session.sql("WITH RECURSIVE r(n, t, x) AS (SELECT 1, NULL, NULL UNION ALL SELECT n + 1, TIMESTAMP '2024-01-01 05:00:00', 'a' FROM r "
                            "WHERE n < 3 AND (t IS NULL OR hour(t) = 5) AND (x IS NULL OR upper(x) = 'A')) SELECT count(t), max(x) FROM r")) == [(2, "a")]


def test_a_null_that_can_be_a_date_is_no_timestamp(session):
    # The last part returns the type that it is given for d, and works for a date and for a timestamp. Nothing but a
    # date fits the query around it. The Boolean column keeps the planner from settling d with a second type before.
    sql = ("WITH RECURSIVE r(n, d, b) AS (SELECT 1, NULL, NULL UNION ALL SELECT n + 1, d, year(d) > 2000 FROM r WHERE n < 3) "
           "SELECT count(*) AS n, count(date_add_days(d, 1)) AS d, count(b) AS b FROM r")
    assert rows(session.sql(sql)) == [(3, 0, 0)]


def test_names_types_and_nulls(session):
    query = session.sql("WITH RECURSIVE r AS (SELECT 1::SMALLINT AS n, 'x' AS s, 2 UNION ALL "
                        "SELECT n + 1 AS other, s, 3.5 FROM r WHERE n < 2) SELECT * FROM r")
    assert query.collect().to_arrow().to_pylist() == [{"n": 1, "s": "x", "2": 2}, {"n": 2, "s": "x", "2": 4}]
    schema = query.collect().to_arrow().schema
    assert schema.types == [pa.int16(), pa.string(), pa.int64()] and all(field.nullable for field in schema)
    # Not recursive, so both parts decide on the type.
    assert rows(session.sql("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT 2.5) SELECT sum(n) * 2 FROM r")) == [(7,)]
    # A list of names can be shorter than the columns. The others keep the names of the first part, also for a NULL.
    for last in ("SELECT n + 1, n * 2 FROM r WHERE n < 2", "SELECT 2, 2"):
        table = session.sql(f"WITH RECURSIVE r(n) AS (SELECT 1 AS a, NULL AS b UNION ALL {last}) SELECT * FROM r").collect().to_arrow()
        assert table.to_pylist() == [{"n": 1, "b": None}, {"n": 2, "b": 2}]


def test_columns_without_a_name_keep_their_text(session):
    sql = "WITH RECURSIVE r AS (SELECT 1 + 1, upper('a') UNION ALL SELECT \"1 + 1\" + 1, 'b' FROM r WHERE \"1 + 1\" < 4) SELECT * FROM r"
    expected = [{"1 + 1": 2, "upper('a')": "A"}, {"1 + 1": 3, "upper('a')": "b"}, {"1 + 1": 4, "upper('a')": "b"}]
    assert session.sql(sql).collect().to_arrow().to_pylist() == expected
    session.execute("CREATE TEMP VIEW unnamed AS " + sql)
    assert session.sql("SELECT * FROM unnamed").collect().to_arrow().to_pylist() == expected
    both = session.sql("SELECT * FROM unnamed UNION ALL SELECT * FROM unnamed").collect().to_arrow()
    assert both.column_names == ["1 + 1", "upper('a')"] and both.num_rows == 6
    session.execute("DROP VIEW unnamed")


def test_many_nested_selects_in_each_round(session):
    # Each level uses its column three times. Written out, one round would compute 3^40 of them.
    levels = ", ".join(f"c{i} AS (SELECT CASE WHEN k > 5 THEN k - 3 ELSE k + 4 END AS k, i FROM c{i - 1})" for i in range(1, 41))
    found = rows(session.sql(f"WITH RECURSIVE r(n, i) AS (SELECT 1, 0 UNION ALL (WITH c0(k) AS (SELECT * FROM r), {levels} "
                             "SELECT k + 1, i + 1 FROM c40 WHERE i < 5)) SELECT n FROM r ORDER BY i"))
    expected = [1]
    for _ in range(5):
        k = expected[-1]
        for _ in range(40):
            k = k - 3 if k > 5 else k + 4
        expected.append(k + 1)
    assert found == [(n,) for n in expected]


def test_views_and_tables(session):
    session.execute("CREATE TABLE edge AS SELECT * FROM (VALUES (1, 2), (2, 3), (3, 1)) v(a, b)")
    session.execute("CREATE VIEW reach(node) AS WITH RECURSIVE r(n) AS "
                    "(SELECT 1 UNION SELECT b FROM edge JOIN r ON a = n) SELECT n FROM r")
    assert ordered(rows(session.sql("SELECT x.node, y.node FROM reach x JOIN reach y ON x.node = y.node + 1"))) == [(2, 1), (3, 2)]
    # A name of the caller does not reach into the view, nor the other way round.
    assert rows(session.sql("WITH RECURSIVE edge(a) AS (SELECT max(node) FROM reach UNION ALL SELECT a - 1 FROM edge WHERE a > 2) "
                            "SELECT a FROM edge")) == [(3,), (2,)]
    session.execute("INSERT INTO edge WITH RECURSIVE r(n) AS (SELECT 3 UNION ALL SELECT n + 1 FROM r WHERE n < 5) "
                    "SELECT n, n + 1 FROM r")
    assert ordered(rows(session.sql("SELECT * FROM reach"))) == [(1,), (2,), (3,), (4,), (5,), (6,)]
    session.execute("DELETE FROM edge WHERE a IN (WITH RECURSIVE r(n) AS "
                    "(SELECT 3 UNION SELECT b FROM edge JOIN r ON a = n) SELECT n FROM r)")
    assert rows(session.sql("SELECT count(*) FROM edge")) == [(0,)]
    session.execute("CREATE TABLE numbers AS " + COUNT + "SELECT * FROM r")
    assert rows(session.sql("SELECT sum(n) FROM numbers")) == [(15,)]
    for drop in ("VIEW reach", "TABLE edge", "TABLE numbers"):
        session.execute("DROP " + drop)


def test_parameters():
    dbapi = pytest.importorskip("quixote.adbc")
    with dbapi.connect() as con, con.cursor() as cur:
        sql = "WITH RECURSIVE r(n) AS (SELECT ? UNION ALL SELECT n * ? FROM r WHERE n < ?) SELECT * FROM r"
        assert cur.adbc_prepare(sql).types[:2] == [pa.int64()] * 2
        cur.execute(sql, (3, 2, 10))
        assert cur.fetchall() == [(3,), (6,), (12,)]
        # What the last part does with a column says what the parameter in the first part is.
        for last in ("d + 1 FROM r WHERE d < DATE '2024-03-01'", "DATE '2024-03-01' FROM r WHERE d IS NULL"):
            sql = f"WITH RECURSIVE r(d) AS (SELECT ? UNION ALL SELECT {last}) SELECT count(*) FROM r"
            assert cur.adbc_prepare(sql).types == [pa.date32()]
        # Two parameters in one column have one type, which the rest of the statement can tell.
        sql = "WITH RECURSIVE r(d) AS (SELECT ? UNION ALL SELECT ? FROM r WHERE false) SELECT * FROM r WHERE d = DATE '2024-01-01'"
        assert cur.adbc_prepare(sql).types == [pa.date32()] * 2
        sql = "WITH RECURSIVE r(n, p) AS (SELECT 1, ? UNION ALL SELECT n + 1, n FROM r WHERE n < 3) SELECT * FROM r"
        assert cur.adbc_prepare(sql).types == [pa.int64()]
        cur.execute(sql, (None,))
        assert cur.fetchall() == [(1, None), (2, 1), (3, 2)]
        cur.execute("WITH RECURSIVE r(n) AS (SELECT NULL UNION ALL SELECT ? FROM r) SELECT * FROM r LIMIT 2", (7,))
        assert cur.fetchall() == [(None,), (7,)]


def test_a_stream_is_read_once(session):
    def edges():
        return pa.RecordBatchReader.from_batches(EDGES.schema, EDGES.to_batches(max_chunksize=2))

    reached = [(1,), (2,), (3,), (4,), (5,), (6,)]
    assert ordered(rows(session.sql(REACH + "SELECT * FROM r", tables={"e": edges()}))) == reached
    assert ordered(rows(session.sql(
        "WITH RECURSIVE r(n) AS (SELECT min(a) FROM e UNION SELECT b FROM e JOIN r ON a = n) "
        "SELECT r.n FROM r WHERE n IN (SELECT b FROM e)", tables={"e": edges()}))) == reached[1:]


def test_explain(session):
    plan = session.sql("EXPLAIN " + REACH + "SELECT * FROM r").collect().to_arrow().to_pylist()[0]["plan"]
    assert "recursive union (" in plan and "working table" in plan


ERRORS = {
    "WITH r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r":
        (ValueError, "line 1, column 52: unknown table or view: r; a common table expression can only read itself after WITH RECURSIVE"),
    "WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT n + 1 FROM r) SELECT * FROM r":
        (ValueError, "column 39: unknown table or view: r; a recursive query can only read itself after its last UNION"),
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r UNION ALL SELECT n + 2 FROM r) SELECT * FROM r":
        (ValueError, "column 62: unknown table or view: r; a recursive query can only read itself after its last UNION"),
    "WITH RECURSIVE r(n) AS (SELECT 1 INTERSECT SELECT n FROM r) SELECT * FROM r": (ValueError, "only read itself after its last UNION"),
    "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL BY NAME SELECT n FROM r) SELECT * FROM r":
        (ValueError, "only read itself after its last UNION"),
    "WITH RECURSIVE r(n) AS (SELECT n + 1 FROM r) SELECT * FROM r": (ValueError, "only read itself after its last UNION"),
    "WITH RECURSIVE a AS (SELECT * FROM b), b AS (SELECT * FROM a) SELECT * FROM a": (ValueError, "unknown table or view: b$"),
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r ORDER BY 1) SELECT * FROM r":
        (NotImplementedError, "write ORDER BY where 'r' is read"),
    # With a table of that name around it, these must not read the table.
    "WITH RECURSIVE t(n) AS ((SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3 ORDER BY 1) LIMIT 2) SELECT * FROM t":
        (NotImplementedError, "write ORDER BY where 't' is read, or put the last part in parentheses to sort each round"),
    # No type of p fits both.
    "WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, 'x' FROM r WHERE p < 5 AND p = n::VARCHAR || 'x') SELECT * FROM r":
        (ValueError, "column 'p' of the recursive query 'r' starts as a NULL without a type; write NULL::BIGINT, for example"),
    "WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, nothing FROM r WHERE n < 3) SELECT * FROM r":
        (ValueError, "unknown column: nothing$"),
    # The error can come from the NULL, and then says how to give it a type.
    "WITH RECURSIVE r(n, l) AS (SELECT 1, NULL UNION ALL SELECT n + 1, (SELECT list(a) FROM e) FROM r WHERE list_contains(l, 1)) SELECT * FROM r":
        (TypeError, "list_contains requires a list. Column 'l' of the recursive query 'r' starts as a NULL without a type. "
                    "If this is about it, write for example CAST\\(NULL AS TIMESTAMP\\)$"),
    # Only the recursion with the error says it, and not those around it.
    "WITH RECURSIVE o(k) AS (SELECT NULL UNION ALL (WITH RECURSIVE i(k) AS (SELECT NULL UNION ALL SELECT list_contains(k, 1) FROM i) SELECT k FROM i)) SELECT * FROM o":
        (TypeError, "requires a list. Column 'k' of the recursive query 'i' starts as a NULL without a type. If this is about it, write for example CAST\\(NULL AS TIMESTAMP\\)$"),
    "WITH RECURSIVE r(n, p, q) AS (SELECT 1, NULL, NULL UNION ALL SELECT n + 1, 2, struct_pack(a := n) FROM r WHERE q.a = 1) SELECT * FROM r":
        (ValueError, "unknown column: q.a. Column 'q' of the recursive query 'r' starts as a NULL without a type."),
    "WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, a FROM r LEFT JOIN e ON a = n AND (b = 1 OR p IN (SELECT n FROM t)) WHERE p > 1) SELECT * FROM r":
        (NotImplementedError, "subquery in this expression context is not supported"),
    "WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, a FROM r, e WHERE n = DATE '2024-01-01') SELECT * FROM r":
        (TypeError, "incompatible SQL types: int64 and date32. Column 'p' of the recursive query 'r' starts as a NULL without a type. If this is about it,"),
    "WITH RECURSIVE r(n, p, q) AS (SELECT 1, NULL, NULL UNION ALL SELECT n + 1, a, a FROM r, e WHERE n = DATE '2024-01-01') SELECT * FROM r":
        (TypeError, "int64 and date32. Columns 'p', 'q' of the recursive query 'r' start as a NULL without a type. If this is about one of them,"),
    "WITH RECURSIVE r(n, d) AS (SELECT 1, 5 UNION ALL SELECT n, TIMESTAMP '2024-01-01 00:00:00' FROM r) SELECT * FROM r":
        (TypeError, "column 40: column 'd' of the recursive query 'r' is int64 in its first part and cannot be timestamp.* in its last"),
    "WITH RECURSIVE r(n, d) AS (SELECT 1, TIMESTAMP '2024-01-01 00:00:00' UNION ALL SELECT n, 5 FROM r) SELECT * FROM r":
        (TypeError, "is timestamp.* in its first part and cannot be int64 in its last"),
    "WITH RECURSIVE r(l) AS (SELECT list(a) FROM e UNION ALL SELECT 5 FROM r) SELECT * FROM r":
        (TypeError, "is list.* in its first part and cannot be int64 in its last"),
    "WITH RECURSIVE r(n, c) AS (SELECT 1, TIME '01:02:03' UNION ALL SELECT n, at FROM r, zoned) SELECT * FROM r":
        (TypeError, "is time.* in its first part and cannot be timestamp.* in its last"),
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n, n FROM r) SELECT * FROM r":
        (ValueError, "the same number of columns \\(1 vs 2\\)"),
    "WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n FROM r) SELECT * FROM r":
        (ValueError, "the same number of columns \\(2 vs 1\\)"),
    "WITH RECURSIVE r(n, m) AS (SELECT 1 UNION ALL SELECT n FROM r) SELECT * FROM r":
        (ValueError, "column 16: CTE 'r': column alias list has 2 names, but there is only 1 column"),
    "WITH RECURSIVE r(n, m) AS (SELECT 1 UNION ALL SELECT 2) SELECT * FROM r":
        (ValueError, "CTE 'r': column alias list has 2 names, but there is only 1 column"),
    "WITH RECURSIVE r(n) AS (SELECT 1 AS a, 2 AS b UNION ALL SELECT a + 1, b FROM r WHERE n < 3) SELECT * FROM r":
        (ValueError, "unknown column: a"),
    "WITH RECURSIVE r(n) AS (SELECT 1 AS a, NULL AS b UNION ALL SELECT n + 1, 'x' FROM r WHERE b < 5 AND b = n::VARCHAR || 'x') SELECT * FROM r":
        (ValueError, "column 'b' of the recursive query 'r' starts as a NULL without a type"),
    "WITH RECURSIVE r(n, s) AS (SELECT 1, NULL UNION ALL SELECT n + 1, lag(s, 1, repeat('x', 100000000)) OVER () FROM r WHERE n < 3) SELECT * FROM r":
        (qe.ResourceLimitError, "a constant takes more than 16 MiB"),
    "WITH RECURSIVE r(n) AS (SELECT list(a) FROM e UNION SELECT n FROM r) SELECT * FROM r":
        (TypeError, "UNION cannot compare lists, structs or maps"),
    "WITH RECURSIVE r(n) USING KEY (n) AS (SELECT 1 UNION SELECT n + 1 FROM r) SELECT * FROM r":
        (NotImplementedError, "USING KEY is not supported"),
    "SELECT (WITH RECURSIVE r(n) AS (SELECT a UNION ALL SELECT n + 1 FROM r WHERE n < 6) SELECT count(*) FROM r) FROM e":
        (NotImplementedError, "a subquery cannot read 'a' in a common table expression"),
    "SELECT (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < a) SELECT count(*) FROM r) FROM e":
        (NotImplementedError, "a subquery cannot read 'a' in a common table expression"),
}


@pytest.mark.parametrize("sql", ERRORS)
def test_errors(session, sql):
    kind, message = ERRORS[sql]
    with pytest.raises(kind, match=message):
        session.sql(sql)


def test_a_row_that_cannot_be_cast_fails_the_query(session):
    query = session.sql("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT name FROM r JOIN staff ON n = id) SELECT * FROM r")
    with pytest.raises(ValueError, match="ann"):
        query.collect()
    assert rows(query.limit(1)) == [(1,)]


def test_an_unknown_table_in_a_view_is_no_matter_of_the_recursion(session):
    session.execute("CREATE TABLE gone(n BIGINT); CREATE VIEW reader AS SELECT * FROM gone; DROP TABLE gone")
    with pytest.raises(ValueError, match="unknown table or view: gone$"):
        session.sql("WITH RECURSIVE gone(n) AS (SELECT n FROM reader UNION ALL SELECT n + 1 FROM gone WHERE n < 3) SELECT * FROM gone")
    session.execute("DROP VIEW reader")


def test_nested_types_that_differ_in_nulls_and_names(session):
    """Arrow tells apart what SQL cannot: whether an inner field can be null, its metadata and the name of a list's item."""
    def one(value, kind):
        return pa.table({"v": pa.array([value], kind)})

    required = pa.field("a", pa.int64(), nullable=False)
    pairs = [
        (one([("k", 1)], pa.map_(pa.string(), pa.field("value", pa.int64(), nullable=False))),
         one([("k", None)], pa.map_(pa.string(), pa.int64()))),
        (one([("k", {"a": 1})], pa.map_(pa.string(), pa.struct([required]))),
         one([("k", {"a": None})], pa.map_(pa.string(), pa.struct([("a", pa.int64())])))),
        (one({"a": 1}, pa.struct([required.with_metadata({"unit": "m"})])), one({"a": None}, pa.struct([("a", pa.int64())]))),
        (one([1], pa.list_(pa.field("element", pa.int64(), nullable=False))), one([None, 2], pa.list_(pa.int64()))),
        (one([{"a": [1]}], pa.list_(pa.field("element", pa.struct([pa.field("a", pa.list_(pa.field("x", pa.int64(), False)))])))),
         one([{"a": [None]}, None], pa.list_(pa.struct([("a", pa.list_(pa.int64()))])))),
    ]
    for first, last in pairs:
        for x, y in ((first, last), (last, first)):
            query = session.sql("WITH RECURSIVE r(v, n) AS (SELECT v, 1 FROM x UNION ALL SELECT y.v, n + 1 FROM r, y WHERE n < 3) "
                                "SELECT v FROM r ORDER BY n", tables={"x": x, "y": y})
            found = query.collect().to_arrow()["v"].to_pylist()
            assert found == x["v"].to_pylist() + y["v"].to_pylist() * 2


def test_binary_of_both_widths(session):
    tables = {"x": pa.table({"v": pa.array([b"a"], pa.binary())}), "y": pa.table({"v": pa.array([b"b"], pa.large_binary())})}
    assert ordered(rows(session.sql("WITH RECURSIVE r(v, n) AS (SELECT v, 1 FROM x UNION ALL SELECT y.v, n + 1 FROM r, y WHERE n < 2) "
                                    "SELECT v FROM r", tables=tables))) == [(b"a",), (b"b",)]


def test_lists_and_structs_with_union_all(session):
    assert rows(session.sql(
        "WITH RECURSIVE r(l, s, n) AS (SELECT list(a), struct_pack(f := 1, g := 'x'), 1 FROM t2 UNION ALL "
        "SELECT l, struct_pack(f := s.f + n, g := s.g), n + 1 FROM r WHERE n < 3) SELECT s.f, l, n FROM r",
        tables={"t2": pa.table({"a": [7, 8]})})) == [(1, [7, 8], 1), (2, [7, 8], 2), (4, [7, 8], 3)]
