"""LIMIT is applied before the select list, so that no expression runs for a row that is left out."""
import os

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

# The text of row 40 is no number. The metadata is what a table from pandas has, and every stage must hand it on.
T = pa.table([pa.array(range(100), pa.int64()), [k % 10 for k in range(100)], ["x" if k == 40 else str(k) for k in range(100)]],
             schema=pa.schema([pa.field("i", pa.int64(), metadata={"of": "field"}), ("g", pa.int64()), ("s", pa.string())], metadata={"pandas": "{}"}))
N = "CAST(s AS INTEGER)"


@pytest.fixture(scope="module", params=["table", "batches"] + (["parquet"] if os.environ.get("QUIXOTE_TEST_PARQUET") else []))
def engines(request, tmp_path_factory):
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        if request.param == "parquet":
            path = tmp_path_factory.mktemp("limit") / "t.parquet"
            pq.write_table(T, path, row_group_size=30)
            session.register("t", str(path))
        else:
            session.register("t", T if request.param == "table" else pa.Table.from_batches(T.to_batches(max_chunksize=7)))
        db.register("t", T)
        yield session, db


def rows(result):
    return [tuple(row.values()) for row in result.to_pylist()]


def check(session, db, sql):
    """The rows are those of DuckDB, collected and as a stream."""
    expected = rows(db.sql(sql).to_arrow_table())
    assert rows(pa.table(session.sql(sql).collect())) == expected
    with session.sql(sql).stream() as stream:
        assert rows(pa.table(stream)) == expected


@pytest.mark.parametrize("sql", [
    f"SELECT {N} AS n FROM t LIMIT 10", f"SELECT {N} AS n, i, s || '!' AS u FROM t LIMIT 40", f"SELECT {N} + i AS n FROM t LIMIT 5 OFFSET 7",
    # Nor for the rows that OFFSET skips.
    f"SELECT {N} AS n FROM t LIMIT 10 OFFSET 41", f"SELECT {N} AS n FROM t LIMIT 100 OFFSET 98", f"SELECT {N} AS n FROM t LIMIT 5 OFFSET 200",
    f"SELECT {N} AS n FROM t LIMIT 0",
    # Constants, for which no column is read. The second one is too long to be computed once for the query.
    "SELECT CAST('abc' AS INTEGER) AS n FROM t LIMIT 1 OFFSET 200", "SELECT repeat('ab', 40000) AS r FROM t LIMIT 2",
    "SELECT CAST('abc' AS INTEGER) AS n FROM t WHERE i < 9 LIMIT 5 OFFSET 9", "SELECT CAST('abc' AS INTEGER) AS n FROM (SELECT i FROM t ORDER BY g) q LIMIT 0",
    f"SELECT {N} AS n FROM t WHERE g = 3 LIMIT 3", f"SELECT i + 1 AS j, {N} AS n FROM t WHERE i > 40 LIMIT 3",
    # Through more than one select list, and more than one limit.
    f"SELECT n + 1 AS m FROM (SELECT {N} AS n, i FROM t) q LIMIT 4", f"SELECT n * 2 AS m FROM (SELECT {N} AS n FROM t LIMIT 20) q LIMIT 3 OFFSET 2",
    f"SELECT n + 1 AS m FROM (SELECT {N} AS n, g FROM t) q WHERE g < 5 LIMIT 12", f"SELECT upper(u) AS v FROM (SELECT s || 'a' AS u FROM t LIMIT 7 OFFSET 3) q LIMIT 2",
    # Next to a sort, a grouping, a join and a window.
    f"SELECT {N} AS n FROM (SELECT * FROM t ORDER BY i DESC) q LIMIT 20", f"SELECT {N} AS n FROM (SELECT s FROM t ORDER BY g, i LIMIT 50) q LIMIT 4",
    f"SELECT {N} AS n, c FROM (SELECT s, count(*) AS c, min(i) AS m FROM t GROUP BY s ORDER BY m) q LIMIT 30",
    f"SELECT {N} AS n FROM (SELECT t.s FROM t JOIN t AS u ON t.i = u.i ORDER BY t.i) q LIMIT 6",
    f"SELECT {N} * r AS n FROM (SELECT s, row_number() OVER (ORDER BY i) AS r FROM t ORDER BY r) q LIMIT 11",
    f"SELECT i, (SELECT max(n) FROM (SELECT {N} AS n FROM t LIMIT 5) q) AS m FROM t LIMIT 2",
    f"SELECT * FROM (SELECT {N} AS n FROM t LIMIT 3) a UNION ALL SELECT * FROM (SELECT {N} FROM t LIMIT 2) b",
])
def test_rows_that_a_limit_leaves_out_are_not_computed(engines, sql):
    check(*engines, sql)


# These do not read the table, so they run once and not for each of its layouts.
@pytest.mark.parametrize("sql", [
    "WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM r) SELECT k * 2 AS d FROM r LIMIT 5",
    # A limit of more than a batch of rows.
    "SELECT r + 1 AS n FROM range(90000) r WHERE r % 2 = 0 LIMIT 40000", "SELECT length(r::VARCHAR) AS n FROM range(90000) r WHERE r % 2 = 0 LIMIT 40000 OFFSET 3",
    "SELECT CAST(CASE WHEN r = 89000 THEN 'x' ELSE '1' END AS INTEGER) AS n FROM range(90000) r WHERE r % 2 = 0 LIMIT 34000",
])
def test_rows_that_a_limit_leaves_out_of_a_series_are_not_computed(sql):
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        check(session, db, sql)


@pytest.mark.parametrize("sql", [
    f"SELECT {N} AS n FROM t", "SELECT CAST('x' AS INTEGER) AS n FROM t LIMIT 1 OFFSET 99", f"SELECT {N} AS n FROM t LIMIT 41", f"SELECT {N} AS n FROM t LIMIT 1 OFFSET 40",
    # What decides about the rows is computed before the limit.
    f"SELECT i FROM t WHERE {N} < 90 AND i >= 40 LIMIT 5", f"SELECT {N} AS n FROM t ORDER BY n LIMIT 5", f"SELECT sum({N}) AS n FROM t LIMIT 1",
    f"SELECT DISTINCT {N} AS n FROM t ORDER BY ALL LIMIT 5", f"SELECT {N} AS n, row_number() OVER (ORDER BY {N}) AS r FROM t LIMIT 5",
])
def test_errors_that_remain(engines, sql):
    session, db = engines
    with pytest.raises(ValueError, match="a string cannot be converted to int32"):
        session.sql(sql).collect()
    with pytest.raises(duckdb.ConversionException):
        db.sql(sql).fetchall()


def test_a_limit_reaches_the_sort_below_a_select_list(engines):
    session, _ = engines
    result = session.sql("SELECT upper(s) AS u FROM (SELECT s, i FROM t ORDER BY g, i) q LIMIT 3").collect(profile=True)
    assert rows(pa.table(result)) == [("0",), ("10",), ("20",)]
    assert "TopK" in [op["name"] for op in result.profile.operators]


def test_the_same_with_expressions_in_python(engines):
    session, _ = engines
    query = session.sql("SELECT * FROM t").select(qe.col("s").cast(qe.Type.int32).alias("n"), "i")
    assert rows(pa.table(query.limit(2, offset=41).collect())) == [(41, 41), (42, 42)]
    assert rows(pa.table(query.limit(30).filter(qe.col("n") > 27).collect())) == [(28, 28), (29, 29)]
    with pytest.raises(ValueError, match="a string cannot be converted"):
        query.limit(41).collect()
