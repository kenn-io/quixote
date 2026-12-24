"""An as-of join below and beside other steps, compared with the same rows as a plain table.

Planning rewrites queries by what it knows about the steps in them, so a mistake shows only in a nested query."""
import random

import pyarrow as pa
import pytest

import quixote as qe

STATEMENTS = """
SELECT * FROM j
SELECT v, k FROM j WHERE v IS NULL
SELECT count(*), count(v), sum(v), min(n) FROM j
SELECT k, count(*), max(v) FROM j GROUP BY k
SELECT DISTINCT v FROM j
SELECT DISTINCT k, t FROM j WHERE v > 5
SELECT n FROM j WHERE v = (SELECT max(v) FROM j)
SELECT n FROM j WHERE EXISTS (SELECT 1 FROM b WHERE b.v = j.v)
SELECT n FROM j WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.v = j.v AND b.t > 10)
SELECT n FROM j WHERE v IN (SELECT v FROM b WHERE t > 8)
SELECT n FROM j WHERE v NOT IN (SELECT v FROM b WHERE t > 8)
SELECT a.n, (SELECT max(v) FROM j WHERE j.k = a.k) FROM a
SELECT a.n, (SELECT count(*) FROM j WHERE j.n = a.n AND j.v IS NOT NULL) FROM a
SELECT a.n, j.v FROM a JOIN j ON a.n = j.n
SELECT a.n, j.v FROM a LEFT JOIN j ON a.n = j.n AND j.v > 3
SELECT x.n, y.v FROM j x JOIN j y ON x.v = y.n
SELECT j.n, b.t FROM j LEFT JOIN b ON j.v = b.v
SELECT n, v FROM j UNION ALL SELECT n, v FROM j
SELECT v FROM j UNION SELECT v FROM b
SELECT v FROM b EXCEPT SELECT v FROM j
SELECT v FROM j INTERSECT SELECT v FROM b
SELECT n, v FROM j ORDER BY n LIMIT 7
SELECT n, v FROM j ORDER BY v DESC NULLS LAST, n LIMIT 5 OFFSET 2
SELECT count(*) FROM (SELECT * FROM j LIMIT 9)
SELECT sum(n) FROM (SELECT n FROM j ORDER BY t, n LIMIT 9)
SELECT n, sum(v) OVER (PARTITION BY k ORDER BY n) FROM j
SELECT n, row_number() OVER (ORDER BY n) FROM j WHERE v IS NOT NULL
WITH c AS (SELECT k, count(*) AS c FROM j GROUP BY k) SELECT j.n, c.c FROM j JOIN c USING (k)
SELECT n FROM (SELECT n, v FROM j UNION ALL SELECT n, k FROM a) WHERE v > 2 GROUP BY n HAVING count(*) > 1
""".strip().splitlines()


def tables(seed):
    """`a` has the unique number n. The match of a row can have any time, and many rows have none."""
    pick = random.Random(seed).randrange
    a = pa.table({"n": range(40), "k": [pick(5) for _ in range(40)], "t": [pick(20) for _ in range(40)]},
                 schema=pa.schema([(c, pa.int64()) for c in "nkt"]))
    b = pa.table({"k": [pick(4) for _ in range(12)], "t": [pick(20) for _ in range(12)], "v": range(12)},
                 schema=pa.schema([(c, pa.int64()) for c in "ktv"]))
    return a, b


def rows(result):
    return sorted(result.to_arrow().to_pylist(), key=lambda row: [(v is not None, v or 0) for v in row.values()])


@pytest.mark.parametrize("seed", range(4))
def test_same_answers_as_a_table_of_the_same_rows(seed):
    a, b = tables(seed)
    left, right = a.to_pylist(), b.to_pylist()

    def match(row):
        earlier = [r for r in right if r["k"] == row["k"] and r["t"] <= row["t"]]
        # max() keeps the first of equal rows, and an as-of join takes the last.
        return max(reversed(earlier), key=lambda r: r["t"])["v"] if earlier else None

    joined = pa.table({**a.to_pydict(), "v": [match(row) for row in left]},
                      schema=pa.schema([(c, pa.int64()) for c in "nktv"]))

    def answers(make_joined):
        session = qe.Session()
        session.register("a", a, primary_key="n")
        session.register("b", b, primary_key="v")
        session.register("j", make_joined(session))
        return {statement: rows(session.sql(statement).collect()) for statement in STATEMENTS}

    plain = answers(lambda session: joined)
    nested = answers(lambda session: session.sql("SELECT * FROM a").asof_join(
        session.sql("SELECT * FROM b"), "t", by="k").select("n", "k", "t", "v"))
    assert nested == plain
    assert len(plain["SELECT * FROM j"]) == 40 and any(row["v"] is None for row in plain["SELECT * FROM j"])
