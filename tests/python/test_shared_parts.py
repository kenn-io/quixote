# SPDX-License-Identifier: MIT
"""How often a query evaluates a part that it reads several times, and streams without an end. The answers are in
tests/sql_templates/repeated_parts.py."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, memory_limit="256 MiB") as runtime, qe.Session(runtime) as s:
        s.execute("CREATE TABLE t AS SELECT * FROM (VALUES (1::BIGINT, 2::BIGINT), (3, 4)) v(x, y)")
        yield s


def chain(level, last, levels):
    below = "".join(f", c{i} AS ({level.format(c=f'c{i - 1}')})" for i in range(1, levels + 1))
    return f"WITH c0 AS (SELECT x, y FROM t){below} {last.format(c=f'c{levels}')}"


TWICE = "SELECT * FROM {c} UNION ALL SELECT * FROM {c}"


@pytest.mark.parametrize("first, level", [
    ("SELECT * FROM endless", TWICE),
    ("SELECT * FROM endless", f"SELECT c.* FROM ({TWICE}) c JOIN t USING (x) WHERE c.y > 0"),
    ("SELECT e.* FROM endless e JOIN ends USING (x)", TWICE),
    ("SELECT e.* FROM (SELECT * FROM endless) e JOIN (SELECT * FROM endless LIMIT 1) one USING (x)", TWICE),
], ids=["stream", "joins between", "join with a stream that ends", "join with its first row"])
def test_what_never_ends_still_gives_its_first_rows(session, first, level):
    batch = pa.record_batch({"x": [1, 1], "y": [2, 2]})

    def endless():
        while True:
            yield batch

    sql = chain(level, "SELECT * FROM {c} LIMIT 1", 9).replace("SELECT x, y FROM t)", first + ")")
    tables = {"endless": pa.RecordBatchReader.from_batches(batch.schema, endless()),
              "ends": pa.RecordBatchReader.from_batches(batch.schema, [batch])}
    assert session.execute(sql, tables={k: v for k, v in tables.items() if k in first}).table.to_arrow().to_pylist() == [{"x": 1, "y": 2}]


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
