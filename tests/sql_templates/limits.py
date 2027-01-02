"""LIMIT is applied before the select list, so that no expression runs for a row that is left out. The text of row 40 is no number, so a
cast of it fails."""
import functools

import pyarrow as pa

N = "CAST(s AS BIGINT)"
FROM_T = [
    f"SELECT {N} AS n FROM t LIMIT 10", f"SELECT {N} AS n, i, s || '!' AS u FROM t LIMIT 40", f"SELECT {N} + i AS n FROM t LIMIT 5 OFFSET 7",
    # Nor for the rows that OFFSET skips.
    f"SELECT {N} AS n FROM t LIMIT 10 OFFSET 41", f"SELECT {N} AS n FROM t LIMIT 100 OFFSET 98", f"SELECT {N} AS n FROM t LIMIT 5 OFFSET 200", f"SELECT {N} AS n FROM t LIMIT 0",
    # Constants, for which no column is read. The second one is too long to be computed once for the query.
    "SELECT CAST('abc' AS INTEGER) AS n FROM t LIMIT 1 OFFSET 200", "SELECT length(r) AS n FROM (SELECT repeat('ab', 40000) AS r FROM t LIMIT 2) q",
    "SELECT CAST('abc' AS INTEGER) AS n FROM t WHERE i < 9 LIMIT 5 OFFSET 9", "SELECT CAST('abc' AS INTEGER) AS n FROM (SELECT i FROM t ORDER BY g) q LIMIT 0",
    f"SELECT {N} AS n FROM t WHERE g = 3 LIMIT 3", f"SELECT i + 1 AS j, {N} AS n FROM t WHERE i > 40 LIMIT 3",
    # Through more than one select list, and more than one limit.
    f"SELECT n + 1 AS m FROM (SELECT {N} AS n, i FROM t) q LIMIT 4", f"SELECT n * 2 AS m FROM (SELECT {N} AS n FROM t LIMIT 20) q LIMIT 3 OFFSET 2",
    f"SELECT n + 1 AS m FROM (SELECT {N} AS n, g FROM t) q WHERE g < 5 LIMIT 12", "SELECT upper(u) AS v FROM (SELECT s || 'a' AS u FROM t LIMIT 7 OFFSET 3) q LIMIT 2",
    # Next to a sort, a grouping, a join and a window.
    f"SELECT {N} AS n FROM (SELECT * FROM t ORDER BY i DESC) q LIMIT 20", f"SELECT {N} AS n FROM (SELECT s FROM t ORDER BY g, i LIMIT 50) q LIMIT 4",
    f"SELECT {N} AS n, c FROM (SELECT s, count(*) AS c, min(i) AS m FROM t GROUP BY s ORDER BY m) q LIMIT 30",
    f"SELECT {N} AS n FROM (SELECT t.s FROM t JOIN t AS u ON t.i = u.i ORDER BY t.i) q LIMIT 6",
    f"SELECT {N} * r AS n FROM (SELECT s, row_number() OVER (ORDER BY i) AS r FROM t ORDER BY r) q LIMIT 11",
    f"SELECT i, (SELECT max(n) FROM (SELECT {N} AS n FROM t LIMIT 5) q) AS m FROM t LIMIT 2",
    f"SELECT * FROM (SELECT {N} AS n FROM t LIMIT 3) a UNION ALL SELECT * FROM (SELECT {N} FROM t LIMIT 2) b",
    # The rows that OFFSET skips and those that LIMIT takes come from different parts of a UNION.
    "SELECT i + 1 AS j FROM (SELECT i FROM t UNION ALL SELECT i + 100 FROM t UNION ALL SELECT i + 200 FROM t) q LIMIT 20 OFFSET 95",
    "SELECT upper(s) AS u FROM (SELECT s, i FROM t ORDER BY g, i) q LIMIT 3"]
SERIES = [
    "WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM r) SELECT k * 2 AS d FROM r LIMIT 5",
    # A limit of more than a batch of rows.
    *(f"SELECT count(*) AS c, min(n) AS a, max(n) AS b, sum(n) AS s FROM ({query}) q" for query in (
        "SELECT r + 1 AS n FROM range(90000) t(r) WHERE r % 2 = 0 LIMIT 40000", "SELECT length(r::VARCHAR) AS n FROM range(90000) t(r) WHERE r % 2 = 0 LIMIT 40000 OFFSET 3",
        "SELECT CAST(CASE WHEN r = 89000 THEN 'x' ELSE '1' END AS BIGINT) AS n FROM range(90000) t(r) WHERE r % 2 = 0 LIMIT 34000"))]
ERRORS = [
    f"SELECT {N} AS n FROM t", "SELECT CAST('x' AS INTEGER) AS n FROM t LIMIT 1 OFFSET 99", f"SELECT {N} AS n FROM t LIMIT 41", f"SELECT {N} AS n FROM t LIMIT 1 OFFSET 40",
    # What decides about the rows is computed before the limit.
    f"SELECT i FROM t WHERE {N} < 90 AND i >= 40 LIMIT 5", f"SELECT {N} AS n FROM t ORDER BY n LIMIT 5", f"SELECT sum({N}) AS n FROM t LIMIT 1",
    f"SELECT DISTINCT {N} AS n FROM t ORDER BY ALL LIMIT 5", f"SELECT {N} AS n, row_number() OVER (ORDER BY {N}) AS r FROM t LIMIT 5"]


def one_table(file):
    file.statement("CREATE TABLE t AS SELECT i, i % 10 AS g, CASE WHEN i = 40 THEN 'x' ELSE i::VARCHAR END AS s FROM range(100) AS r(i)")


def batches(file):
    """Each INSERT makes a batch of its own."""
    file.statement("CREATE TABLE t (i BIGINT, g BIGINT, s VARCHAR)")
    for first in range(0, 100, 7):
        file.statement(f"INSERT INTO t SELECT i, i % 10, CASE WHEN i = 40 THEN 'x' ELSE i::VARCHAR END FROM range({first}, {min(first + 7, 100)}) AS r(i)")


def parquet(file):
    rows = range(100)
    file.parquet("t", pa.table({"i": pa.array(rows, pa.int64()), "g": pa.array([i % 10 for i in rows], pa.int64()), "s": ["x" if i == 40 else str(i) for i in rows]}), row_group_size=30)


def write(source, file):
    source(file)
    for query in FROM_T:
        file.query(query)
    file.refused("Invalid", "a string cannot be converted to int", *ERRORS)


def series(file):
    for query in SERIES:
        file.query(query, whole="int64")


FILES = {source.__name__: functools.partial(write, source) for source in (one_table, batches, parquet)} | {"series": series}
