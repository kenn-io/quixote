# SPDX-License-Identifier: MIT
"""MERGE INTO: one join, the first clause that fits takes each row, and one new version of the table."""

import random
import threading

import pyarrow as pa
import pytest
import quixote as qe
from adbc_driver_manager import dbapi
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


# Rows that stay keep their place. New rows come after them, in no promised order.
@pytest.mark.parametrize(
    ("clauses", "count", "kept", "added"),
    [
        ("WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
         3, [A, (2, 200, "b"), N, C], [(None, 300, None), (5, 500, None)]),
        ("WHEN MATCHED THEN DELETE", 1, [A, N, C], []),
        ("WHEN MATCHED THEN UPDATE SET k = t.k + s.k, v = t.k + 1, note = 'x' || note",
         1, [A, (4, 3, "xb"), N, C], []),
        ("WHEN NOT MATCHED THEN INSERT VALUES (k, v + 1, 'new')",
         2, [A, B, N, C], [(None, 301, "new"), (5, 501, "new")]),
        ("WHEN NOT MATCHED BY TARGET AND v > 300 THEN INSERT (note, k) VALUES (v, k)",
         1, [A, B, N, C], [(5, None, "500")]),
        ("WHEN NOT MATCHED BY SOURCE THEN DELETE", 3, [B], []),
        ("WHEN NOT MATCHED BY SOURCE AND k IS NULL THEN UPDATE SET k = 0, v = v + 1", 1, [A, B, (0, 31, "n"), C], []),
        ("WHEN NOT MATCHED BY SOURCE AND v > 30 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v "
         "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET note = NULL WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v, 'new')",
         6, [(1, 10, None), (2, 200, "b"), (None, 30, None)], [(None, 300, "new"), (5, 500, "new")]),
        # The first clause that fits takes the row, whatever it does. A condition that is NULL does not fit.
        ("WHEN MATCHED AND s.v > 100 THEN DO NOTHING WHEN MATCHED THEN DELETE", 0, [A, B, N, C], []),
        ("WHEN MATCHED AND NULL THEN DELETE WHEN MATCHED THEN UPDATE SET v = 0", 1, [A, (2, 0, "b"), N, C], []),
        ("WHEN NOT MATCHED AND k IS NULL THEN DO NOTHING WHEN NOT MATCHED THEN INSERT (k) VALUES (k)",
         1, [A, B, N, C], [(5, None, None)]),
        ("WHEN MATCHED THEN DO NOTHING", 0, [A, B, N, C], []),
        ("WHEN MATCHED AND t.v = 0 THEN DO NOTHING WHEN NOT MATCHED AND k = 5 THEN INSERT (k) VALUES (k)",
         1, [A, B, N, C], [(5, None, None)]),
        # Values convert to the type of the column, as in INSERT and UPDATE.
        ("WHEN MATCHED THEN UPDATE SET v = '7' WHEN NOT MATCHED THEN INSERT VALUES ('9', 1.0, NULL)",
         3, [A, (2, 7, "b"), N, C], [(9, 1, None), (9, 1, None)]),
    ],
)
def test_clauses(cur, clauses, count, kept, added):
    cur.execute(JOIN + clauses)
    assert cur.rowcount == count
    rows = table(cur)
    assert rows[:len(kept)] == kept
    assert sorted(rows[len(kept):], key=repr) == sorted(added, key=repr)


@pytest.mark.parametrize(
    ("source", "on", "clauses", "expected"),
    [
        # The target can be read again. All of the statement sees it as it was.
        ("t AS s", "t.k = s.k + 1", "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN "
         "INSERT VALUES (s.k + 1, s.v, 'new')", [A, (2, 10, "b"), N, (3, 20, "c"), (None, 30, "new"), (4, 40, "new")]),
        ("(SELECT k + 1 AS k FROM t WHERE k < 3) s", "t.k = s.k", "WHEN MATCHED THEN DELETE", [A, N]),
        ("(VALUES (1, 5), (9, 6)) AS s(k, v)", "t.k = s.k", "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED "
         "THEN INSERT (k, v) VALUES (s.k, s.v)", [(1, 5, "a"), B, N, C, (9, 6, None)]),
        ("s JOIN (SELECT 5 AS k, 'five' AS name) n ON s.k = n.k", "t.k = s.k",
         "WHEN NOT MATCHED THEN INSERT VALUES (n.k, s.v, name)", [A, B, N, C, (5, 500, "five")]),
        # Each row of the table that matches changes, and each new row counts, also with equal keys.
        ("(VALUES (1), (2), (2)) s(k)", "t.k = s.k + 2 AND s.k = 1 OR t.k = 1 AND s.k = 1", "WHEN MATCHED THEN "
         "UPDATE SET v = 0 WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k)",
         [(1, 0, "a"), B, N, (3, 0, "c"), (2, None, None), (2, None, None)]),
        # One statement removes a row and adds one with the same key.
        ("(VALUES (2, false), (2, true)) s(k, new)", "t.k = s.k AND NOT s.new", "WHEN MATCHED THEN DELETE "
         "WHEN NOT MATCHED THEN INSERT VALUES (s.k, 0, 'again')", [A, N, C, (2, 0, "again")]),
        # NULL matches NULL if the condition says so.
        ("s", "t.k IS NOT DISTINCT FROM s.k", "WHEN MATCHED THEN UPDATE SET v = s.v",
         [A, (2, 200, "b"), (None, 300, "n"), C]),
        # Any condition can join the tables.
        ("s", "false", "WHEN NOT MATCHED BY SOURCE THEN DELETE WHEN NOT MATCHED THEN INSERT (v) VALUES (s.v)",
         [(None, 200, None), (None, 300, None), (None, 500, None)]),
        ("s", "t.k < s.k AND s.k < 5", "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN "
         "INSERT (k) VALUES (s.k) WHEN NOT MATCHED BY SOURCE THEN UPDATE SET note = 'alone'",
         [(1, 200, "a"), (2, 20, "alone"), (None, 30, "alone"), (3, 40, "alone"), (5, None, None), (None, None, None)]),
        ("(SELECT 1)", "true", "WHEN MATCHED THEN UPDATE SET v = 0", [(1, 0, "a"), (2, 0, "b"), (None, 0, "n"), (3, 0, "c")]),
        # A side without rows.
        ("(SELECT * FROM s WHERE false) s", "t.k = s.k", "WHEN MATCHED THEN DELETE WHEN NOT MATCHED BY SOURCE AND t.k = 1 "
         "THEN DELETE WHEN NOT MATCHED THEN INSERT (k) VALUES (0)", [B, N, C]),
    ],
)
def test_sources_and_conditions(cur, source, on, clauses, expected):
    cur.execute(f"MERGE INTO t USING {source} ON {on} {clauses}")
    assert sorted(table(cur), key=repr) == sorted(expected, key=repr)


def test_into_an_empty_table(cur):
    cur.execute("DELETE FROM t")
    cur.execute(JOIN + "WHEN MATCHED THEN DELETE WHEN NOT MATCHED BY SOURCE THEN DELETE "
                       "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)")
    assert cur.rowcount == 3
    assert sorted(table(cur), key=repr) == [(2, 200, None), (5, 500, None), (None, 300, None)]


def test_an_alias_hides_the_name(cur):
    cur.execute("MERGE INTO t AS old USING s new ON old.k = new.k WHEN MATCHED THEN UPDATE SET v = old.v + new.v")
    assert table(cur) == [A, (2, 220, "b"), N, C]
    with pytest.raises(dbapi.ProgrammingError, match=r"t\.k"):
        cur.execute("MERGE INTO t AS old USING s ON t.k = s.k WHEN MATCHED THEN DELETE")


@pytest.mark.parametrize("action", ["UPDATE SET v = s.v", "DELETE"])
def test_two_rows_cannot_change_one_row(cur, action):
    cur.execute("INSERT INTO s VALUES (2, 201)")
    with pytest.raises(dbapi.ProgrammingError, match="more than one row"):
        cur.execute(JOIN + f"WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k) WHEN MATCHED THEN {action}")
    assert table(cur) == [A, B, N, C]
    # Only rows that change something count.
    cur.execute(JOIN + f"WHEN MATCHED AND s.v = 200 THEN DO NOTHING WHEN MATCHED THEN {action}")
    assert cur.rowcount == 1
    assert table(cur) == ([A, (2, 201, "b"), N, C] if action != "DELETE" else [A, N, C])


def test_two_clauses_cannot_change_one_row(cur):
    cur.execute("INSERT INTO s VALUES (2, 201)")
    with pytest.raises(dbapi.ProgrammingError, match="more than one row"):
        cur.execute(JOIN + "WHEN MATCHED AND s.v = 200 THEN UPDATE SET v = 1 WHEN MATCHED THEN DELETE")
    assert table(cur) == [A, B, N, C]


def test_equal_new_rows_are_all_inserted(cur):
    cur.execute("INSERT INTO s VALUES (5, 501)")
    cur.execute(JOIN + "WHEN NOT MATCHED AND k = 5 THEN INSERT (k, v) VALUES (k, v)")
    assert sorted(table(cur)[4:]) == [(5, 500, None), (5, 501, None)]


@pytest.mark.parametrize(
    ("statement", "message"),
    [
        (JOIN, "WHEN"),
        ("MERGE INTO t USING s WHEN MATCHED THEN DELETE", "keyword on"),
        (JOIN + "WHEN MATCHED THEN INSERT (k) VALUES (1)", "INSERT.*WHEN NOT MATCHED"),
        (JOIN + "WHEN NOT MATCHED THEN DELETE", "WHEN NOT MATCHED.*INSERT"),
        (JOIN + "WHEN NOT MATCHED BY SOURCE THEN INSERT (k) VALUES (1)", "INSERT.*WHEN NOT MATCHED"),
        (JOIN + "WHEN NOT MATCHED BY SOMEONE THEN DELETE", "SOURCE or TARGET"),
        (JOIN + "WHEN MATCHED THEN DELETE WHEN MATCHED AND s.v = 1 THEN DO NOTHING", "never"),
        (JOIN + "WHEN MATCHED THEN UPDATE SET nope = 1", "nope"),
        (JOIN + "WHEN MATCHED THEN UPDATE SET v = 1, V = 2", "twice"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT (k, nope) VALUES (1, 2)", "nope"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT (k, K) VALUES (1, 2)", "twice"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (1)", "2 columns but 1 value"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT VALUES (1, 2)", "3 columns but 2 values"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT (k) VALUES (1), (2)", "one row"),
        (JOIN + "WHEN MATCHED THEN UPDATE SET *", r"SET \* is not supported"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT *", r"INSERT \* is not supported"),
        # Each kind of clause sees the rows that it has.
        (JOIN + "WHEN MATCHED THEN UPDATE SET v = k + 1", "ambiguous"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT (k) VALUES (t.k)", r"t\.k.*WHEN NOT MATCHED"),
        (JOIN + "WHEN NOT MATCHED AND t.v = 1 THEN DO NOTHING", r"t\.v.*WHEN NOT MATCHED"),
        (JOIN + "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = s.v", r"s\.v.*WHEN NOT MATCHED BY SOURCE"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT (k) VALUES ((SELECT max(q.k) FROM s q WHERE q.k < t.k))", r"t\.k"),
        (JOIN + "WHEN MATCHED THEN UPDATE SET v = sum(s.v)", "aggregate or window"),
        (JOIN + "WHEN MATCHED AND count(*) > 1 THEN DELETE", "aggregate or window"),
        (JOIN + "WHEN NOT MATCHED THEN INSERT (k) VALUES (row_number() OVER ())", "aggregate or window"),
        # Names of our own are none of the user's.
        (JOIN + "WHEN MATCHED THEN UPDATE SET v = __qx_place", "__qx_place"),
        (JOIN + "WHEN MATCHED THEN UPDATE SET k = 9, v = __qx_value0", "__qx_value0"),
        # With one name for both, a condition could mean either.
        ("MERGE INTO t USING t ON true WHEN MATCHED THEN DELETE", "alias"),
        ("MERGE INTO t AS x USING (s AS y JOIN s AS X ON x.k = y.k) ON true WHEN MATCHED THEN DELETE", "alias"),
        ("MERGE INTO nope USING s ON true WHEN MATCHED THEN DELETE", "does not exist: nope"),
        ("MERGE INTO seen USING s ON true WHEN MATCHED THEN DELETE", "not a stored table"),
    ],
)
def test_what_is_refused(cur, statement, message):
    cur.execute("CREATE VIEW seen AS SELECT * FROM t")
    with pytest.raises(dbapi.Error, match=f"(?is){message}"):
        cur.execute(statement)
    assert table(cur) == [A, B, N, C]


def test_an_error_leaves_the_table(cur):
    cur.execute("CREATE TABLE strict (k INTEGER NOT NULL, v INTEGER)")
    cur.execute("INSERT INTO strict VALUES (2, 1)")
    for clauses, message in [
        ("WHEN MATCHED THEN UPDATE SET v = 9 WHEN NOT MATCHED THEN INSERT VALUES (s.k, 0)", "null"),
        ("WHEN MATCHED THEN UPDATE SET k = NULL", "null"),
        ("WHEN MATCHED THEN UPDATE SET v = 9 WHEN NOT MATCHED THEN INSERT VALUES (1, 'x' || s.v)", "cast"),
        ("WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (v) VALUES (1)", "null"),
    ]:
        with pytest.raises(dbapi.Error, match=f"(?s)MERGE INTO strict: .*{message}"):
            cur.execute(f"MERGE INTO strict AS t USING s ON t.k = s.k {clauses}")
        assert table(cur, "SELECT * FROM strict") == [(2, 1)]


# In DuckDB, a conversion fails for every row of the join.
def test_only_rows_of_a_clause_can_fail_in_it(cur):
    cur.execute("CREATE TABLE raw (k INTEGER, x VARCHAR)")
    cur.execute("INSERT INTO raw VALUES (1, 'word'), (2, '7'), (8, '8'), (9, 'text')")
    cur.execute("MERGE INTO t USING raw ON t.k = raw.k "
                "WHEN MATCHED AND x = 'word' THEN UPDATE SET note = x "
                "WHEN MATCHED AND CAST(x AS INTEGER) > 5 THEN UPDATE SET v = CAST(x AS INTEGER) "
                "WHEN NOT MATCHED AND x = 'text' THEN INSERT (k, note) VALUES (raw.k, x) "
                "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (raw.k, CAST(x AS INTEGER))")
    assert cur.rowcount == 4
    rows = table(cur)
    assert rows[:4] == [(1, 10, "word"), (2, 7, "b"), N, C]
    assert sorted(rows[4:]) == [(8, 8, None), (9, None, "text")]


def test_subqueries(cur):
    cur.execute("CREATE TABLE names (k INTEGER, name VARCHAR)")
    cur.execute("INSERT INTO names VALUES (2, 'two'), (5, 'five'), (3, 'three'), (3, 'drei')")
    cur.execute(JOIN +
                "WHEN MATCHED AND EXISTS (SELECT 1 FROM names n WHERE n.k = s.k) THEN "
                "UPDATE SET v = (SELECT max(v) FROM t), note = (SELECT name FROM names n WHERE n.k = t.k) "
                "WHEN NOT MATCHED AND s.k IN (SELECT k FROM names) THEN "
                "INSERT VALUES (s.k, (SELECT count(*) FROM t q WHERE q.k < s.k), (SELECT name FROM names n WHERE n.k = s.k)) "
                # Two names for 3, but only the row without a key gets here.
                "WHEN NOT MATCHED BY SOURCE AND t.k IS NULL THEN UPDATE SET note = (SELECT name FROM names n WHERE n.k = t.k)")
    assert cur.rowcount == 3
    assert table(cur) == [A, (2, 40, "two"), (None, 30, None), C, (5, 3, "five")]


def test_names_like_our_own_and_like_functions(cur):
    cur.execute("CREATE TABLE odd (__qx_place INTEGER, __qx_value0 INTEGER, \"current_date\" DATE)")
    cur.execute("INSERT INTO odd VALUES (2, 7, NULL)")
    cur.execute("MERGE INTO odd USING s ON odd.__qx_place = s.k WHEN MATCHED THEN UPDATE SET __qx_value0 = __qx_value0 + __qx_place "
                "WHEN NOT MATCHED AND s.k = 5 THEN INSERT VALUES (s.k, 0, current_date)")
    assert table(cur, "SELECT __qx_place, __qx_value0, \"current_date\" IS NULL FROM odd") == [(2, 9, True), (5, 0, False)]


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


def test_a_temporary_table_comes_first(cur):
    cur.execute("CREATE TEMP TABLE t AS SELECT 2 AS k, 0 AS v")
    cur.execute(JOIN + "WHEN MATCHED THEN DELETE")
    assert table(cur, "SELECT * FROM temp.t") == []
    cur.execute("MERGE INTO main.t USING s ON t.k = s.k WHEN MATCHED THEN DELETE")
    assert table(cur, "SELECT * FROM main.t") == [A, N, C]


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
@pytest.mark.parametrize("clause", ["MATCHED THEN DELETE", "NOT MATCHED THEN INSERT VALUES (s.k)"])
@pytest.mark.parametrize("other", ["INSERT INTO t VALUES (7)",
                                   "MERGE INTO t USING (SELECT 7 AS k) n ON t.k = n.k WHEN NOT MATCHED THEN INSERT VALUES (n.k)"])
def test_another_change_meanwhile_fails_the_statement(session, clause, other):
    session.execute("CREATE TABLE t AS SELECT 1 AS k")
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


# A small model of the statement: SQL text beside what it means for a row of each table.
def both(f):
    return lambda *x: None if None in x else f(*x)


ON = [
    ("t.k = s.k", lambda t, s: both(int.__eq__)(t[0], s[0])),
    ("s.k = t.k AND s.v > 1", lambda t, s: None not in (t[0], s[0], s[1]) and t[0] == s[0] and s[1] > 1),
    ("t.k = s.k AND t.v <> s.v", lambda t, s: None not in t + s and t[0] == s[0] and t[1] != s[1]),
    ("t.k + 1 = s.k AND t.v = 2", lambda t, s: None not in (*t, s[0]) and t[0] + 1 == s[0] and t[1] == 2),
    ("t.k > s.k", lambda t, s: both(int.__gt__)(t[0], s[0])),
    ("false", lambda t, s: False),
]
SEEN = {"MATCHED": "ts", "NOT MATCHED": "s", "NOT MATCHED BY SOURCE": "t"}


def value(rng, seen):
    side, column = rng.choice(seen), rng.randrange(2)
    name = f"{side}.{'kv'[column]}"
    return rng.choice([
        (name, lambda row: row[side][column]),
        (f"{name} * 2 + 1", lambda row: both(lambda x: x * 2 + 1)(row[side][column])),
        ("7", lambda row: 7),
        ("NULL", lambda row: None),
    ])


def condition(rng, seen):
    (a, fa), limit = value(rng, seen), rng.randrange(6)
    return rng.choice([
        (f"{a} > {limit}", lambda row: both(int.__gt__)(fa(row), limit)),
        (f"{a} IS NULL", lambda row: fa(row) is None),
        (f"{a} <> {limit}", lambda row: both(int.__ne__)(fa(row), limit)),
    ])


def random_clauses(rng):
    clauses = []
    for kind, seen in SEEN.items():
        for left in reversed(range(rng.randrange(3))):
            when = condition(rng, seen) if left or rng.random() < 0.6 else None
            action = rng.choice(["DO NOTHING", "INSERT"] if kind == "NOT MATCHED" else ["DO NOTHING", "DELETE", "UPDATE", "UPDATE"])
            columns = rng.sample([0, 1], rng.randrange(1, 3))
            values = {c: value(rng, seen) for c in columns}
            sql = f"WHEN {kind}" + (f" AND {when[0]}" if when else "") + " THEN " + action
            if action == "UPDATE":
                sql += " SET " + ", ".join(f"{'kv'[c]} = {v[0]}" for c, v in values.items())
            elif action == "INSERT":
                sql += f" ({', '.join('kv'[c] for c in columns)}) VALUES ({', '.join(v[0] for v in values.values())})"
            clauses.append((kind, when, action, values, sql))
    # The order between kinds means nothing, and that within a kind stays.
    by_kind = {kind: [c for c in clauses if c[0] == kind] for kind in SEEN}
    order = [c[0] for c in clauses]
    rng.shuffle(order)
    return [by_kind[kind].pop(0) for kind in order]


def merged(target, source, on, clauses):
    """The rows that stay in order, the new rows, and None if one row would change twice."""
    changes, added = {}, []
    pairs = [("MATCHED", i, {"t": t, "s": s}) for i, t in enumerate(target) for s in source if on(t, s)]
    pairs += [("NOT MATCHED", None, {"s": s}) for s in source if not any(on(t, s) for t in target)]
    pairs += [("NOT MATCHED BY SOURCE", i, {"t": t}) for i, t in enumerate(target) if not any(on(t, s) for s in source)]
    for kind, i, row in pairs:
        taken = next((c for c in clauses if c[0] == kind and (c[1] is None or c[1][1](row))), None)
        if taken is None or taken[2] == "DO NOTHING":
            continue
        new = {c: v[1](row) for c, v in taken[3].items()}
        if taken[2] == "INSERT":
            added.append((new.get(0), new.get(1)))
        elif i in changes:
            return None
        else:
            changes[i] = None if taken[2] == "DELETE" else tuple(new.get(c, target[i][c]) for c in (0, 1))
    kept = [changes.get(i, row) for i, row in enumerate(target)]
    return [row for row in kept if row is not None], added


def batches_of(rng, rows):
    schema = pa.schema([("k", pa.int32()), ("v", pa.int32())])
    cuts = sorted(rng.sample(range(len(rows) + 1), min(len(rows), rng.randrange(3))))
    parts = [rows[a:b] for a, b in zip([0, *cuts], [*cuts, len(rows)], strict=True)]
    return pa.Table.from_batches([pa.record_batch([[r[c] for r in part] for c in (0, 1)], schema=schema) for part in parts], schema)


def test_random_statements_match_the_model(session):
    rng, outcomes = random.Random(625), {"error": 0, "changed": 0, "same": 0}
    for _ in range(250):
        def rows(spread):
            return [tuple(rng.choice([None, *range(spread)]) for _ in "kv") for _ in range(rng.randrange(9))]
        target, source, (on_sql, on), clauses = rows(5), rows(5), rng.choice(ON), random_clauses(rng)
        if not clauses:
            continue
        session.execute("CREATE OR REPLACE TABLE t AS SELECT * FROM x", tables={"x": batches_of(rng, target)})
        statement = f"MERGE INTO t USING s ON {on_sql} " + " ".join(c[4] for c in clauses)
        expected = merged(target, source, on, clauses)
        if expected is None:
            with pytest.raises(ValueError, match="more than one row"):
                session.execute(statement, tables={"s": batches_of(rng, source)})
            expected = target, []
            outcomes["error"] += 1
        else:
            session.execute(statement, tables={"s": batches_of(rng, source)})
            outcomes["same" if expected == (target, []) else "changed"] += 1
        found, kept = rows_of(session), len(expected[0])
        assert found[:kept] == expected[0], (statement, target, source)
        assert sorted(found[kept:], key=repr) == sorted(expected[1], key=repr), (statement, target, source)
    assert min(outcomes.values()) > 10, outcomes  # each of them is tested
