"""References to one file in a SQL statement share its metadata."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="Parquet component not selected")


@pytest.fixture
def path(tmp_path):
    path = tmp_path / "t.parquet"
    # One row to a row group makes the footer far larger than a planned query. Columns that
    # no query names make it larger than what is decoded of the others.
    pq.write_table(pa.table({"k": range(400), "g": [i % 4 for i in range(400)], "v": range(400),
                             **{f"unused{i}": ["text"] * 400 for i in range(12)}}), path, row_group_size=1)
    return path


@pytest.fixture
def session(path):
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        # References share a scan when they spell the path alike. On Windows str(path) has
        # backslashes, so register the spelling that the statements below use.
        s.register("t", path.as_posix())
        s.execute("CREATE VIEW by_group AS SELECT g, sum(v) AS total FROM t GROUP BY g")
        yield s


def rows(query):
    return [tuple(row.values()) for row in pa.table(query.collect()).to_pylist()]


def footer_bytes(path):
    return int.from_bytes(path.read_bytes()[-8:-4], "little")


SHARED = {
    "self_join": ("SELECT count(*) FROM t AS a JOIN t AS b ON a.k = b.v WHERE a.g = 1 AND b.g < 3", [(100,)]),
    "scalar_subquery": ("SELECT count(*) FROM t WHERE v > (SELECT avg(v) FROM t)", [(200,)]),
    "exists": ("SELECT count(*) FROM t AS a WHERE a.k < 10 AND NOT EXISTS "
               "(SELECT 1 FROM t AS b WHERE b.g = a.g AND b.k <> a.k AND b.v < 3)", [(5,)]),
    "in_group": ("SELECT count(*) FROM t WHERE g IN (SELECT g FROM t GROUP BY g HAVING sum(v) > 19900)", [(200,)]),
    "union_all": ("SELECT sum(v) FROM (SELECT v FROM t WHERE k < 2 UNION ALL SELECT g AS v FROM t WHERE k > 397)",
                  [(6,)]),
    "view": ("SELECT count(*) FROM t JOIN by_group ON t.g = by_group.g WHERE t.v < 8 AND total > 19900", [(4,)]),
    "table_function": ("SELECT count(*) FROM read_parquet('{path}') AS a JOIN read_parquet('{path}') AS b ON a.k = b.k "
                       "WHERE b.v < 5", [(5,)]),
    "table_and_function": ("SELECT count(*) FROM t JOIN read_parquet('{path}') AS b ON t.k = b.k WHERE b.v < 5",
                           [(5,)]),
}


@pytest.mark.parametrize("name", SHARED)
def test_references_to_one_file_read_its_footer_once(session, path, name):
    sql, expected = SHARED[name]
    before = session.runtime.stats()["metadata_logical_bytes"]
    query = session.sql(sql.format(path=path.as_posix()))
    held = session.runtime.stats()["metadata_logical_bytes"] - before
    assert footer_bytes(path) <= held < 1.5 * footer_bytes(path)
    assert rows(query) == expected


@pytest.mark.parametrize("statement", [
    "CREATE TABLE made AS WITH unused AS (SELECT * FROM t) SELECT x FROM live",
    "INSERT INTO target WITH unused AS (SELECT * FROM t) SELECT x FROM live",
    "COPY (WITH unused AS (SELECT * FROM t) SELECT x FROM live) TO '{out}' (FORMAT PARQUET)",
])
def test_a_running_statement_does_not_hold_a_file_it_does_not_read(session, path, tmp_path, statement):
    held = []

    def batches():
        held.append(session.runtime.stats()["metadata_logical_bytes"])
        yield pa.record_batch({"x": pa.array([1], pa.int64())})

    session.execute("CREATE TABLE target (x BIGINT)")
    session.register("live", session.from_arrow(
        pa.RecordBatchReader.from_batches(pa.schema({"x": pa.int64()}), batches())))
    before = session.runtime.stats()["metadata_logical_bytes"]
    session.execute(statement.format(out=(tmp_path / "out.parquet").as_posix()))
    assert len(held) == 1
    assert held[0] - before < footer_bytes(path) // 2


def test_each_reference_keeps_its_own_filter_and_columns(session):
    query = session.sql("""
        SELECT a.k, b.v, c.g FROM t AS a, t AS b, t AS c
        WHERE a.k = b.k AND b.k = c.k AND a.v >= 10 AND b.v < 13 AND c.g <> 3 ORDER BY a.k
    """)
    assert rows(query) == [(10, 10, 2), (12, 12, 0)]
    assert rows(query) == [(10, 10, 2), (12, 12, 0)]


def test_different_files_are_read_separately(session, tmp_path):
    other = tmp_path / "other.parquet"
    pq.write_table(pa.table({"k": [1, 2], "v": [10, 20]}), other)
    session.register("other", other)
    assert rows(session.sql("SELECT t.v, other.v FROM t JOIN other ON t.k = other.k ORDER BY 1")) == [(1, 10), (2, 20)]


def test_the_next_statement_reads_a_replaced_file(session, path):
    sql = "SELECT count(*), max(b.v) FROM t AS a JOIN t AS b ON a.k = b.k"
    assert rows(session.sql(sql)) == [(400, 399)]
    pq.write_table(pa.table({"k": [1, 2, 3], "g": [0, 0, 0], "v": [7, 8, 9]}), path)
    assert rows(session.sql(sql)) == [(3, 9)]
