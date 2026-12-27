# SPDX-License-Identifier: MIT
"""UPDATE and DELETE from Python: parameters, limits, and other statements at the same time. tests/sql_templates/table_changes.py has which rows change."""

import threading

import pyarrow as pa
import pytest
import quixote as qe
from adbc_driver_manager import dbapi
from quixote import adbc
from runtime_factory import make_runtime

@pytest.fixture
def cur():
    with adbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as conn, conn.cursor() as cursor:
        cursor.execute("CREATE TABLE t (k INTEGER, v INTEGER, note VARCHAR)")
        cursor.execute("INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (NULL, 30, 'n'), (3, 40, 'c')")
        yield cursor


def table(cur, query="SELECT * FROM t"):
    cur.execute(query)
    return cur.fetchall()


# Arrow data can have two columns that SQL cannot tell apart.
def test_a_name_for_two_columns_is_refused():
    with adbc.connect() as conn, conn.cursor() as cursor:
        cursor.adbc_ingest("t", pa.table({"k": [1], "K": ["B"], "v": [12]}), mode="create")
        for statement in ('UPDATE t SET "K" = 8', "INSERT INTO t (K, v) VALUES (8, 1)", "DELETE FROM t WHERE k = 1",
                          "MERGE INTO t USING (SELECT 1 AS x) s ON t.v = 12 WHEN MATCHED THEN UPDATE SET k = 8"):
            with pytest.raises(dbapi.Error, match="(?i)ambiguous column.*k"):
                cursor.execute(statement)
        cursor.execute("UPDATE t SET v = v + 1 WHERE v = 12")
        assert (cursor.rowcount, table(cursor)) == (1, [(1, "B", 13)])


def test_types_of_parameters(cur):
    cur.execute("CREATE TABLE typed (k INTEGER, v BIGINT, d DATE)")
    for statement, types in [
        ("UPDATE typed SET v = ?, d = ? WHERE k = ?", [pa.int64(), pa.date32(), pa.int32()]),
        ("DELETE FROM typed WHERE d < ? AND ?", [pa.date32(), pa.bool_()]),
        # The file is not known yet, but the columns are.
        ("UPDATE typed SET v = ? WHERE k IN (SELECT k FROM read_parquet(?))", [pa.int64(), pa.string()]),
    ]:
        cur.adbc_statement.set_sql_query(statement)
        cur.adbc_statement.prepare()
        handle = cur.adbc_statement.get_parameter_schema()
        assert pa.Schema._import_from_c(handle.address).types == types


@pytest.fixture(params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


def rows_of(session, query="SELECT * FROM t"):
    return [tuple(row.values()) for row in pa.table(session.sql(query).collect()).to_pylist()]


# A subquery that waits gives another statement the time to change the table.
def test_another_change_meanwhile_fails_the_statement(session):
    for statement in ("UPDATE t SET k = 0 WHERE k IN (SELECT k FROM s)", "DELETE FROM t WHERE k IN (SELECT k FROM s)"):
        change_meanwhile(session, statement)


def change_meanwhile(session, statement):
    session.execute("CREATE OR REPLACE TABLE t AS SELECT 1 AS k")
    reading, changed = threading.Event(), threading.Event()
    batch = pa.record_batch({"k": pa.array([1], pa.int32())})

    def batches():
        reading.set()
        changed.wait(60)
        yield batch

    def change():
        reading.wait(60)
        session.execute("INSERT INTO t VALUES (7)")
        changed.set()

    thread = threading.Thread(target=change)
    thread.start()
    with pytest.raises(ValueError, match="table t changed"):
        session.execute(statement, tables={"s": pa.RecordBatchReader.from_batches(batch.schema, batches())})
    thread.join()
    assert rows_of(session) == [(1,), (7,)]


def store(session, rows, rows_in_a_batch):
    rows = pa.table(rows)
    batches = pa.RecordBatchReader.from_batches(rows.schema, rows.to_batches(max_chunksize=rows_in_a_batch))
    session.execute("CREATE OR REPLACE TABLE t AS SELECT * FROM s", tables={"s": batches})


# The limits below lie well between what a statement needs and what it would need if it forgot something.
@pytest.mark.parametrize(
    ("rows", "rows_in_a_batch", "statement", "too_little"),
    [
        # The places of all rows, while it looks for the changes.
        ({"k": range(4096)}, 4096, "DELETE FROM t WHERE k <> 17", 65_000),
        # The changes, with what each small batch of them needs, while it writes the new version.
        ({"k": range(400), "v": ["a" * 400] * 400}, 2, "UPDATE t SET v = 'b' WHERE k % 2 = 0", 180_000),
        # Both the values that it has computed and the batches that it makes.
        ({"k": range(512), "v": ["a" * 256] * 512}, 64, "UPDATE t SET v = v || 'b'", 230_000),
        # The places again: without a condition the changes share them, so they stay while small batches are joined.
        ({"k": range(2048)}, 32, "UPDATE t SET k = k + 1", 125_000),
    ],
)
def test_the_memory_limit_holds_for_all_steps_together(session, rows, rows_in_a_batch, statement, too_little):
    store(session, rows, rows_in_a_batch)
    before = rows_of(session)
    with pytest.raises(qe.ResourceLimitError):
        session.execute(statement, memory_limit=too_little)
    assert rows_of(session) == before
    session.execute(statement, memory_limit=1 << 20)
    assert rows_of(session) != before


# Texts of 128 KiB that a statement does not change, or that the table already has, take none of it.
def test_values_that_the_table_has_take_no_memory(session):
    texts = ["a" * 256] * 512
    rows = {"k": range(512), "v": texts, "w": ["b"] * 512, "l": [[x] for x in texts], "s": [{"x": x, "y": [x]} for x in texts]}
    for change in ("k = k + 512", "w = v", "l = l", "s = s"):
        store(session, rows, 512)
        session.execute(f"UPDATE t SET {change}", memory_limit=100_000)
        found = rows_of(session, "SELECT sum(k), max(length(w)), min(length(l[1])), min(length(s.x)), min(length(s.y[1])) FROM t")
        assert found == [(511 * 256 + (512 * 512 if change.startswith("k") else 0), 256 if change == "w = v" else 1, 256, 256, 256)]


# A table that was filled row by row does not stay that way if a statement changes much of it. Each batch would cost
# every later query.
def test_tiny_batches_are_joined(session):
    store(session, {"k": range(6), "v": range(6)}, 1)
    session.execute("DELETE FROM t WHERE k % 3 = 1 OR k = 2")
    assert rows_of(session) == [(0, 0), (3, 3), (5, 5)]
    assert pa.table(session.sql("SELECT * FROM t").collect()).column("k").num_chunks == 1
