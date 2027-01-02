# SPDX-License-Identifier: MIT
"""MERGE INTO from Python: parameters, streams, limits, and other statements at the same time. tests/sql_templates/table_changes.py has what it does."""

import threading

import pyarrow as pa
import pytest
import quixote as qe
from quixote import adbc
from runtime_factory import make_runtime

JOIN = "MERGE INTO t USING s ON t.k = s.k "


@pytest.fixture
def cur():
    with adbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as conn, conn.cursor() as cursor:
        cursor.execute("CREATE TABLE t (k INTEGER, v INTEGER, note VARCHAR)")
        cursor.execute("INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (NULL, 30, 'n'), (3, 40, 'c')")
        cursor.execute("CREATE TABLE s (k INTEGER, v INTEGER)")
        cursor.execute("INSERT INTO s VALUES (2, 200), (NULL, 300), (5, 500)")
        yield cursor


def table(cur, query="SELECT * FROM t"):
    cur.execute(query)
    return cur.fetchall()


A, B, N, C = (1, 10, "a"), (2, 20, "b"), (None, 30, "n"), (3, 40, "c")


def test_types_of_parameters_beside_an_unknown_file(cur):
    cur.execute("CREATE TABLE typed (k INTEGER, v BIGINT, d DATE)")
    cur.adbc_statement.set_sql_query(
        "MERGE INTO typed t USING read_parquet(?) s ON t.k = s.k WHEN MATCHED AND ? THEN UPDATE SET v = ? "
        "WHEN NOT MATCHED THEN INSERT (d, k) VALUES (?, ?)")
    cur.adbc_statement.prepare()
    handle = cur.adbc_statement.get_parameter_schema()
    assert pa.Schema._import_from_c(handle.address).types == [pa.string(), pa.bool_(), pa.int64(), pa.date32(), pa.int32()]


def test_parameters(cur):
    statement = ("MERGE INTO t USING (SELECT CAST(? AS INTEGER) AS k, CAST(? AS INTEGER) AS v) s ON t.k = s.k AND t.k > ? "
                 "WHEN MATCHED AND t.v <> ? THEN UPDATE SET v = s.v, note = ? "
                 "WHEN NOT MATCHED THEN INSERT VALUES (s.k, ?, ?)")
    cur.execute(statement, (2, 7, 0, 5, "p", 1, "q"))
    assert (cur.rowcount, table(cur)) == (1, [A, (2, 7, "p"), N, C])
    cur.execute(statement, (6, 7, 0, 5, None, 1, None))
    assert (cur.rowcount, table(cur)) == (1, [A, (2, 7, "p"), N, C, (6, 1, None)])
    cur.adbc_statement.set_sql_query(statement)
    cur.adbc_statement.prepare()
    handle = cur.adbc_statement.get_parameter_schema()
    assert pa.Schema._import_from_c(handle.address).types == [pa.int32()] * 4 + [pa.string(), pa.int32(), pa.string()]
    cur.executemany("MERGE INTO t USING (SELECT CAST(? AS INTEGER) AS k) s ON t.k = s.k WHEN MATCHED THEN DELETE "
                    "WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k)", [(6,), (7,), (7,)])
    assert table(cur) == [A, (2, 7, "p"), N, C]


@pytest.fixture(params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


def rows_of(session, query="SELECT * FROM t"):
    return [tuple(row.values()) for row in pa.table(session.sql(query).collect()).to_pylist()]


def test_a_stream_is_read_once(session):
    session.execute("CREATE TABLE t AS SELECT * FROM (VALUES (1, 1), (2, 2), (3, 3)) v(k, v)")
    batches = [pa.record_batch({"k": [i, i + 1], "v": [10 * i, 10 * i + 1]}) for i in (3, 5)]
    source = pa.RecordBatchReader.from_batches(batches[0].schema, iter(batches))
    session.execute(JOIN + "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v) "
                           "WHEN NOT MATCHED BY SOURCE THEN DELETE", tables={"s": source})
    assert sorted(rows_of(session)) == [(3, 30), (4, 31), (5, 50), (6, 51)]


# All of the new version counts, although it is made piece by piece.
def test_the_new_version_has_to_fit_the_memory_limit(session):
    rows = pa.table({"k": range(4096), "v": ["a" * 256] * 4096})
    batches = pa.RecordBatchReader.from_batches(rows.schema, rows.to_batches(max_chunksize=512))
    session.execute("CREATE TABLE t AS SELECT * FROM s", tables={"s": batches})
    statement = "MERGE INTO t USING (SELECT 1 AS k) s ON t.k % 512 = s.k WHEN MATCHED THEN UPDATE SET v = 'b'"
    with pytest.raises(qe.ResourceLimitError):
        session.execute(statement, memory_limit=700_000)
    assert rows_of(session, "SELECT count(*), count(*) FILTER (WHERE v = 'b') FROM t") == [(4096, 0)]
    session.execute(statement, memory_limit=4 << 20)
    assert rows_of(session, "SELECT count(*), count(*) FILTER (WHERE v = 'b') FROM t") == [(4096, 8)]


# New rows and changed ones come from two steps, and the limit holds for both together: about 1 MiB of texts that are
# written again, and 250 KiB of new ones.
def test_new_and_changed_rows_have_to_fit_together(session):
    rows = pa.table({"k": range(4096), "v": ["a" * 256] * 4096})
    batches = pa.RecordBatchReader.from_batches(rows.schema, rows.to_batches(max_chunksize=512))
    session.execute("CREATE TABLE t AS SELECT * FROM s", tables={"s": batches})
    source = pa.table({"k": [*range(0, 4096, 512), *range(5000, 6000)], "v": ["b" * 256] * 1008})
    session.execute("CREATE TABLE s AS SELECT * FROM x", tables={"x": source})
    update, insert = "WHEN MATCHED THEN UPDATE SET v = s.v ", "WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v)"
    with pytest.raises(qe.ResourceLimitError):
        session.execute(JOIN + update + insert, memory_limit=1_200_000)
    assert rows_of(session, "SELECT count(*), max(v) FROM t") == [(4096, "a" * 256)]
    # Each alone fits.
    session.execute(JOIN + update, memory_limit=1_200_000)
    session.execute(JOIN + insert, memory_limit=1_200_000)
    assert rows_of(session, "SELECT count(*), count(*) FILTER (WHERE v LIKE 'b%') FROM t") == [(5096, 1008)]


# Even new rows depend on the keys that the table had.
def test_another_change_meanwhile_fails_the_statement(session):
    for clause in ("MATCHED THEN DELETE", "NOT MATCHED THEN INSERT VALUES (s.k)"):
        for other in ("INSERT INTO t VALUES (7)", "MERGE INTO t USING (SELECT 7 AS k) n ON t.k = n.k WHEN NOT MATCHED THEN INSERT VALUES (n.k)"):
            change_meanwhile(session, clause, other)


def change_meanwhile(session, clause, other):
    session.execute("CREATE OR REPLACE TABLE t AS SELECT 1 AS k")
    reading, changed = threading.Event(), threading.Event()
    batch = pa.record_batch({"k": pa.array([1, 7], pa.int32())})

    def batches():
        reading.set()
        changed.wait(60)
        yield batch

    def change():
        reading.wait(60)
        session.execute(other)
        changed.set()

    thread = threading.Thread(target=change)
    thread.start()
    with pytest.raises(ValueError, match="table t changed"):
        session.execute(JOIN + f"WHEN {clause}", tables={"s": pa.RecordBatchReader.from_batches(batch.schema, batches())})
    thread.join()
    assert rows_of(session) == [(1,), (7,)]
