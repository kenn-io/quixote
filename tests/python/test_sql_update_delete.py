# SPDX-License-Identifier: MIT
"""UPDATE and DELETE: which rows change, what they see, how many are reported, and what an early end leaves."""

import random
import threading

import pyarrow as pa
import pytest
import quixote as qe
from adbc_driver_manager import dbapi
from quixote import adbc
from runtime_factory import make_runtime

A, B, N, C = (1, 10, "a"), (2, 20, "b"), (None, 30, "n"), (3, 40, "c")


@pytest.fixture
def cur():
    with adbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as conn, conn.cursor() as cursor:
        cursor.execute("CREATE TABLE t (k INTEGER, v INTEGER, note VARCHAR)")
        cursor.execute("INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (NULL, 30, 'n'), (3, 40, 'c')")
        yield cursor


def table(cur, query="SELECT * FROM t"):
    cur.execute(query)
    return cur.fetchall()


@pytest.mark.parametrize(
    ("statement", "count", "expected"),
    [
        ("UPDATE t SET v = v + k, k = v", 4, [(10, 11, "a"), (20, 22, "b"), (30, None, "n"), (40, 43, "c")]),
        ("UPDATE t SET note = note || v WHERE k >= 2", 2, [A, (2, 20, "b20"), N, (3, 40, "c40")]),
        ("UPDATE t SET v = '7' WHERE k IS NULL", 1, [A, B, (None, 7, "n"), C]),
        ("UPDATE t SET v = 0 WHERE false", 0, [A, B, N, C]),
        ("UPDATE t SET v = v WHERE k = 1", 1, [A, B, N, C]),
        # NULL is not true.
        ("UPDATE t SET v = 0 WHERE k <> 2", 2, [(1, 0, "a"), B, N, (3, 0, "c")]),
        ("DELETE FROM t WHERE k <> 2", 2, [B, N]),
        ("DELETE FROM t WHERE NOT (k = 2)", 2, [B, N]),
        ("DELETE FROM t", 4, []),
        ("DELETE FROM t WHERE v > 100", 0, [A, B, N, C]),
        # Subqueries see the table as it was, in the condition and in the values.
        ("DELETE FROM t WHERE v > (SELECT avg(v) FROM t)", 2, [A, B]),
        ("DELETE FROM t WHERE k IN (SELECT k + 1 FROM t)", 2, [A, N]),
        ("UPDATE t SET v = (SELECT sum(o.v) FROM t o WHERE o.k <= t.k) WHERE EXISTS (SELECT 1 FROM t o WHERE o.k > t.k)",
         2, [A, (2, 30, "b"), N, C]),
        ("UPDATE t SET v = (SELECT max(v) FROM t), note = (SELECT min(note) FROM t)", 4,
         [(1, 40, "a"), (2, 40, "a"), (None, 40, "a"), (3, 40, "a")]),
        # A cast fails only for the rows that change.
        ("UPDATE t SET v = CAST(replace(note, 'b', '5') AS INTEGER) WHERE k = 2", 1, [A, (2, 5, "b"), N, C]),
        # One condition keeps rows from the next, as in a SELECT.
        ("UPDATE t SET v = 0 WHERE k = 2 AND CAST(replace(note, 'b', '5') AS INTEGER) = 5", 1, [A, (2, 0, "b"), N, C]),
        ("DELETE FROM t WHERE k = 2 AND CAST(replace(note, 'b', '5') AS INTEGER) = 5", 1, [A, N, C]),
        ("DELETE FROM t WHERE v <> 20 AND 100 // (v - 20) > 6", 1, [A, B, C]),
    ],
)
def test_statements(cur, statement, count, expected):
    cur.execute(statement)
    assert cur.rowcount == count
    assert table(cur) == expected


@pytest.mark.parametrize(
    ("statement", "message"),
    [
        ("UPDATE t SET v = CAST(note AS INTEGER) WHERE k = 1", "UPDATE t: .*cast"),
        ("DELETE FROM t WHERE CAST(note AS INTEGER) = 1", "DELETE from t: .*cast"),
        ("UPDATE t SET v = (SELECT v FROM t)", "UPDATE t: .*more than one row"),
        ("UPDATE t SET nope = 1", "nope"),
        ("UPDATE t SET v = 1, V = 2", "twice"),
        ("UPDATE t SET v = sum(v)", "aggregate or window"),
        ("UPDATE t SET v = row_number() OVER ()", "aggregate or window"),
        ("UPDATE t SET v = other.v", "other"),
        # Names of our own are none of the user's.
        ("UPDATE t SET k = 9, v = __qx_value0", "__qx_value0"),
        ("DELETE FROM t WHERE __qx_place = 1", "__qx_place"),
        ("UPDATE nope SET v = 1", "does not exist: nope"),
        ("DELETE FROM seen", "not a stored table"),
    ],
)
def test_what_fails_changes_nothing(cur, statement, message):
    cur.execute("CREATE VIEW seen AS SELECT * FROM t")
    with pytest.raises(dbapi.Error, match=f"(?is){message}"):
        cur.execute(statement)
    assert table(cur) == [A, B, N, C]


def test_a_required_column(cur):
    cur.execute("CREATE TABLE strict (k INTEGER NOT NULL, v INTEGER)")
    cur.execute("INSERT INTO strict VALUES (1, NULL), (2, 5)")
    with pytest.raises(dbapi.Error, match="null"):
        cur.execute("UPDATE strict SET k = v")
    cur.execute("UPDATE strict SET k = v WHERE v IS NOT NULL")
    assert table(cur, "SELECT * FROM strict") == [(1, None), (5, 5)]


def test_a_table_can_have_names_like_our_own(cur):
    cur.execute("CREATE TABLE odd (__qx_row INTEGER, __qx_place INTEGER, __qx_value0 INTEGER)")
    cur.execute("INSERT INTO odd VALUES (1, 2, 3), (4, 5, 6)")
    cur.execute("UPDATE odd SET __qx_row = __qx_value0, __qx_value0 = __qx_place WHERE __qx_place = 5")
    cur.execute("DELETE FROM odd WHERE __qx_row = 1")
    assert table(cur, "SELECT * FROM odd") == [(6, 5, 5)]


# Arrow data can have two columns that SQL cannot tell apart.
@pytest.mark.parametrize("statement", ['UPDATE t SET "K" = 8', "INSERT INTO t (K, v) VALUES (8, 1)", "DELETE FROM t WHERE k = 1",
                                       "MERGE INTO t USING (SELECT 1 AS x) s ON t.v = 12 WHEN MATCHED THEN UPDATE SET k = 8"])
def test_a_name_for_two_columns_is_refused(statement):
    with adbc.connect() as conn, conn.cursor() as cursor:
        cursor.adbc_ingest("t", pa.table({"k": [1], "K": ["B"], "v": [12]}), mode="create")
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
@pytest.mark.parametrize("statement", ["UPDATE t SET k = 0 WHERE k IN (SELECT k FROM s)", "DELETE FROM t WHERE k IN (SELECT k FROM s)"])
def test_another_change_meanwhile_fails_the_statement(session, statement):
    session.execute("CREATE TABLE t AS SELECT 1 AS k")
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


# Columns that do not change are shared, so only the others have to fit.
def test_the_memory_limit(session):
    rows = pa.table({"k": range(4096), "v": ["a" * 256] * 4096})
    batches = pa.RecordBatchReader.from_batches(rows.schema, rows.to_batches(max_chunksize=512))
    session.execute("CREATE TABLE t AS SELECT * FROM s", tables={"s": batches})
    with pytest.raises(qe.ResourceLimitError):
        session.execute("UPDATE t SET v = v || 'b'", memory_limit=700_000)
    assert rows_of(session, "SELECT count(*), max(length(v)) FROM t") == [(4096, 256)]
    session.execute("UPDATE t SET k = k + 1", memory_limit=700_000)
    assert rows_of(session, "SELECT sum(k), max(length(v)) FROM t") == [(4096 * 4097 // 2, 256)]


def store(session, rows, rows_in_a_batch):
    batches = pa.RecordBatchReader.from_batches(rows.schema, rows.to_batches(max_chunksize=rows_in_a_batch))
    session.execute("CREATE TABLE t AS SELECT * FROM s", tables={"s": batches})


# What a statement holds from one of its steps to the next counts, too: the places of all rows while it looks for
# the changes, and the changes, with what each small batch of them needs, while it writes the new version.
@pytest.mark.parametrize(
    ("rows", "rows_in_a_batch", "statement", "too_little"),
    [
        ({"k": range(32768)}, 32768, "DELETE FROM t WHERE k <> 17", 400_000),
        ({"k": range(2000), "v": ["a" * 400] * 2000}, 2, "UPDATE t SET v = 'b' WHERE k % 2 = 0", 700_000),
    ],
)
def test_the_memory_limit_holds_for_all_steps_together(session, rows, rows_in_a_batch, statement, too_little):
    store(session, pa.table(rows), rows_in_a_batch)
    before = rows_of(session)
    with pytest.raises(qe.ResourceLimitError):
        session.execute(statement, memory_limit=too_little)
    assert rows_of(session) == before
    session.execute(statement, memory_limit=8 << 20)
    assert rows_of(session) != before


# A column that takes the values of another one shares them.
def test_values_that_the_table_has_take_no_memory(session):
    store(session, pa.table({"k": range(4096), "v": ["a" * 256] * 4096, "w": ["b"] * 4096}), 4096)
    session.execute("UPDATE t SET w = v", memory_limit=700_000)
    assert rows_of(session, "SELECT count(*), min(length(w)), max(length(v)) FROM t WHERE v = w") == [(4096, 256, 256)]


# A table that was filled row by row does not stay that way. Each batch would cost every later query.
def test_tiny_batches_are_joined(session):
    store(session, pa.table({"k": range(6), "v": range(6)}), 1)
    session.execute("DELETE FROM t WHERE k = 4")
    session.execute("UPDATE t SET v = -1 WHERE k = 3")
    assert rows_of(session) == [(0, 0), (1, 1), (2, 2), (3, -1), (5, 5)]
    assert pa.table(session.sql("SELECT * FROM t").collect()).column("k").num_chunks == 1


def nullable(f):
    return lambda *x: None if None in x else f(*x)


VALUES = [
    ("k", lambda k, v: k),
    ("v * 2 + 1", lambda k, v: nullable(lambda v: v * 2 + 1)(v)),
    ("k + v", lambda k, v: nullable(int.__add__)(k, v)),
    ("coalesce(v, -1)", lambda k, v: -1 if v is None else v),
    ("NULL", lambda k, v: None),
]
CONDITIONS = [
    ("k > 3", lambda k, v: k is not None and k > 3),
    ("v IS NULL", lambda k, v: v is None),
    ("k <> v", lambda k, v: None not in (k, v) and k != v),
    ("k = 5 OR v < 2", lambda k, v: k == 5 or (v is not None and v < 2)),
    ("k IN (SELECT x FROM few)", lambda k, v: k in (1, 4, 6)),
    ("v = (SELECT max(x) FROM few)", lambda k, v: v == 6),
    ("true", lambda k, v: True),
]


# Several statements one after the other on one table, so that they meet the batches that the ones before have made.
def test_random_statements_match_the_model(session):
    rng = random.Random(663)
    schema = pa.schema([("k", pa.int32()), ("v", pa.int32())])
    session.execute("CREATE TABLE few AS SELECT * FROM (VALUES (1), (4), (6), (NULL)) x(x)")
    for _ in range(40):
        rows = [tuple(rng.choice([None, *range(8)]) for _ in "kv") for _ in range(rng.randrange(1, 60))]
        cuts = sorted(rng.sample(range(len(rows) + 1), min(len(rows), rng.randrange(5))))
        parts = [rows[a:b] for a, b in zip([0, *cuts], [*cuts, len(rows)], strict=True)]
        batches = [pa.record_batch([[r[c] for r in part] for c in (0, 1)], schema=schema) for part in parts]
        session.execute("CREATE OR REPLACE TABLE t AS SELECT * FROM x", tables={"x": pa.Table.from_batches(batches, schema)})
        for _ in range(6):
            where, fits = rng.choice(CONDITIONS)
            if rng.random() < 0.3:
                statement = f"DELETE FROM t WHERE {where}"
                rows = [row for row in rows if not fits(*row)]
            else:
                values = {c: rng.choice(VALUES) for c in rng.sample([0, 1], rng.randrange(1, 3))}
                statement = "UPDATE t SET " + ", ".join(f"{'kv'[c]} = {v[0]}" for c, v in values.items()) + f" WHERE {where}"
                rows = [tuple(values[c][1](*row) if c in values else row[c] for c in (0, 1)) if fits(*row) else row for row in rows]
            session.execute(statement)
            assert rows_of(session) == rows, statement
