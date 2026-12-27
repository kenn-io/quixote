# SPDX-License-Identifier: MIT
"""How often a query evaluates a part that it reads several times."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, memory_limit="256 MiB") as runtime, qe.Session(runtime) as s:
        s.execute("CREATE TABLE t AS SELECT * FROM (VALUES (1::BIGINT, 2::BIGINT), (3, 4)) v(x, y)")
        yield s


def rows(session, sql):
    return sorted(tuple(r.values()) for r in session.sql(sql).collect().to_arrow().to_pylist())


def chain(level, last, levels=24):
    below = "".join(f", c{i} AS ({level.format(c=f'c{i - 1}')})" for i in range(1, levels + 1))
    return f"WITH c0 AS (SELECT x, y FROM t){below} {last.format(c=f'c{levels}')}"


JOIN = "SELECT a.x, b.y FROM {c} a JOIN {c} b USING (x)"
TWICE = "SELECT * FROM {c} UNION ALL SELECT * FROM {c}"


# Each level reads the one below twice. If each reader evaluated it again, these would not end.
@pytest.mark.parametrize("level, last", [
    (JOIN, "SELECT * FROM {c}"),
    (JOIN, "SELECT * FROM {c} LIMIT 5"),
    (JOIN, "SELECT * FROM {c} UNION ALL SELECT 0, 0 WHERE false"),
    (JOIN, "SELECT 0 AS x, 0 AS y WHERE false UNION ALL SELECT * FROM {c}"),
    ("SELECT a.x, b.y FROM {c} a LEFT JOIN {c} b USING (x) WHERE a.y > 0", "SELECT * FROM {c} LIMIT 5"),
    ("SELECT a.x, b.y, a.y + 1 AS unread FROM {c} a JOIN {c} b USING (x)", "SELECT x, y FROM {c} LIMIT 5"),
    ("SELECT * FROM {c} WHERE x IN (SELECT x FROM {c})", "SELECT * FROM {c} LIMIT 5"),
    ("SELECT * FROM {c} WHERE y <= (SELECT max(y) FROM {c})", "SELECT * FROM {c} LIMIT 5"),
    ("SELECT x, max(y) AS y FROM (SELECT * FROM {c} UNION ALL SELECT * FROM {c}) GROUP BY x", "SELECT * FROM {c}"),
    ("SELECT * FROM {c} UNION SELECT * FROM {c}", "SELECT * FROM {c}"),
    ("SELECT * FROM {c} INTERSECT SELECT * FROM {c}", "SELECT * FROM {c}"),
], ids=["join", "limit", "first branch", "second branch", "left join", "unread column", "in", "scalar subquery", "groups", "union", "intersect"])
def test_each_level_reads_the_one_below_twice(session, level, last):
    assert rows(session, chain(level, last)) == [(1, 2), (3, 4)]


@pytest.mark.parametrize("first, level", [
    ("SELECT * FROM endless", TWICE),
    ("SELECT * FROM endless", f"SELECT c.* FROM ({TWICE}) c JOIN t USING (x) WHERE c.y > 0"),
    ("SELECT e.* FROM endless e JOIN ends USING (x)", TWICE),
    ("SELECT e.* FROM (SELECT * FROM endless) e JOIN (SELECT * FROM endless LIMIT 1) one USING (x)", TWICE),
    ("WITH RECURSIVE r AS (SELECT 1::BIGINT AS x, 2::BIGINT AS y UNION ALL SELECT x, y FROM r) SELECT * FROM r", TWICE),
], ids=["stream", "joins between", "join with a stream that ends", "join with its first row", "recursion"])
def test_what_never_ends_still_gives_its_first_rows(session, first, level):
    batch = pa.record_batch({"x": [1, 1], "y": [2, 2]})

    def endless():
        while True:
            yield batch

    sql = chain(level, "SELECT * FROM {c} LIMIT 1", 9).replace("SELECT x, y FROM t)", first + ")")
    tables = {"endless": pa.RecordBatchReader.from_batches(batch.schema, endless()),
              "ends": pa.RecordBatchReader.from_batches(batch.schema, [batch])}
    assert session.execute(sql, tables={k: v for k, v in tables.items() if k in first}).table.to_arrow().to_pylist() == [{"x": 1, "y": 2}]


# Only the second branch has a text that is not a number.
FAILS_LATE = "SELECT x, y FROM t UNION ALL SELECT x, CAST(s AS BIGINT) AS y FROM (SELECT 1::BIGINT AS x, 'text' AS s FROM t) u"


def test_what_a_limit_does_not_read_cannot_fail(session):
    sql = chain(TWICE, "SELECT * FROM {c} LIMIT 1", 9).replace("SELECT x, y FROM t)", FAILS_LATE + ")")
    assert rows(session, sql) in ([(1, 2)], [(3, 4)])
    with pytest.raises(ValueError, match="invalid cast"):
        rows(session, sql.replace(" LIMIT 1", ""))


ENDLESS = "WITH RECURSIVE r AS (SELECT 1::BIGINT AS x, 2::BIGINT AS y UNION ALL SELECT x, y FROM r) SELECT * FROM r"


@pytest.mark.parametrize("last", [
    "SELECT x FROM {c} GROUP BY x LIMIT 1", "SELECT x FROM (SELECT x, count(*) AS n FROM {c} GROUP BY x) LIMIT 1",
], ids=["groups", "groups with an unread count"])
def test_groups_that_a_limit_stops(session, last):
    assert rows(session, chain(TWICE, last, 9).replace("SELECT x, y FROM t)", ENDLESS + ")")) == [(1,)]


def test_branches_that_never_run(session):
    # They would read all of c0, which fails in its second half. Only the first row of it is needed.
    never = "SELECT x FROM (SELECT x FROM n LIMIT 0)"
    last = f", n AS (SELECT max(y) AS x FROM {{c}}) SELECT y FROM c0 UNION ALL {never} UNION ALL {never} LIMIT 1"
    for levels in range(5, 10):
        assert rows(session, chain(TWICE, last, levels).replace("SELECT x, y FROM t)", FAILS_LATE + ")")) in ([(2,)], [(4,)])


def test_a_subquery_with_too_many_rows(session):
    with pytest.raises(ValueError, match="more than one row"):
        rows(session, chain(TWICE, "SELECT (SELECT x FROM {c}) AS x", 9).replace("SELECT x, y FROM t)", ENDLESS + ")"))


def joins(session, sql):
    return sum(op["name"] == "HashJoin" for op in session.sql(sql).collect(profile=True).profile.operators)


def test_a_part_is_not_held_without_need(session):
    part = "WITH c AS (SELECT a.x, b.y FROM t a JOIN t b USING (x)) "
    # Each branch needs all rows, but none has to hold them.
    branches = " UNION ALL ".join(f"SELECT {i} AS n, sum(y) AS y FROM c WHERE x > {i}" for i in range(4))
    assert joins(session, f"{part}{branches} ORDER BY n") == 4
    # Side by side under a LIMIT: three times the part, and the two joins of them.
    assert joins(session, f"{part}SELECT a.x FROM c a JOIN c b USING (x) JOIN c d USING (x) LIMIT 1") == 5
    # Seven parts inside each other. The right side of each join reads all rows, but may need little memory for that.
    nested = "SELECT x, y FROM {c} WHERE y <= (SELECT max(y) FROM {c})"
    assert joins(session, chain(nested, "SELECT * FROM {c} LIMIT 1", 7).replace("FROM t)", "FROM t JOIN t u USING (x, y))")) == 255
    # The first rows are enough here, so nothing is evaluated for the others.
    assert joins(session, chain(TWICE, "SELECT * FROM {c} LIMIT 1", 6).replace("FROM t)", "FROM t JOIN t u USING (x, y))")) == 64
