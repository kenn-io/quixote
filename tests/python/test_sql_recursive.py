"""WITH RECURSIVE beside Arrow, parameters, views and changes of tables. The answers of the many forms are in tests/sql_templates/recursion.py, and the
rounds themselves are tested in tests/native/iterate_test.cc."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

EDGES = pa.table({"a": pa.array([1, 2, 3, 4, 2, 9, 5], pa.int64()), "b": pa.array([2, 3, 4, 5, 6, 10, 2], pa.int64())})


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param) as rt, qe.Session(rt) as s:
        s.register("e", EDGES)
        yield s


def rows(query):
    return [tuple(row.values()) for row in query.collect().to_arrow().to_pylist()]


def ordered(found):
    return sorted(found, key=lambda row: [(value is None, str(type(value)), value) for value in row])


COUNT = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) "
REACH = "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e JOIN r ON a = n) "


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
