# SPDX-License-Identifier: MIT
"""range and generate_series over the rows of a table: in FROM, and below unnest, where no list is made."""

import datetime as dt

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 40
T = pa.table({
    "id": pa.array(range(ROWS), pa.int64()),
    "n": pa.array([None if i % 9 == 4 else i % 7 - 1 for i in range(ROWS)], pa.int32()),
    "step": pa.array([None if i % 11 == 3 else (-3, -1, 1, 2, 5)[i % 5] for i in range(ROWS)], pa.int64()),
    "d": pa.array([None if i % 8 == 5 else dt.date(2024, 1, 31) + dt.timedelta(days=3 * i) for i in range(ROWS)]),
    "name": [f"name {i}" for i in range(ROWS)],
    "l": pa.array([None if i % 6 == 2 else [i] * (i % 4) for i in range(ROWS)], pa.list_(pa.int64())),
})
U = pa.table({"id": pa.array([0, 3, 5, 17], pa.int64()), "m": pa.array([2, 1, 3, None], pa.int64())})


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        # Batches that do not begin at a full byte of a bitmap.
        session.register("t", pa.concat_tables([T.slice(0, 5), T.slice(5)]))
        session.register("u", U)
        db.register("t", T)
        db.register("u", U)
        yield session, db


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    table.validate(full=True)
    return table.column_names, list(zip(*(column.to_pylist() for column in table.columns)))


@pytest.mark.parametrize("sql", [
    "SELECT * FROM t, range(t.n)", "SELECT * FROM t, range(t.n) r", "SELECT * FROM t, range(t.n) r(i)", "SELECT id, range FROM t, range(n) r", "SELECT id, r.range FROM t, range(n) r",
    "SELECT id, i FROM t, LATERAL generate_series(id, id + n, 2) g(i)", "SELECT id, i FROM t CROSS JOIN main.range(20, id, step) r(i)", "SELECT id, i FROM t, range(id, 20, step) r(i)",
    "SELECT id, i FROM t LEFT JOIN range(t.n) r(i) ON true", "SELECT id, i FROM t LEFT JOIN range(t.n) r(i) ON i > 1", "SELECT id, i FROM t JOIN range(t.n) r(i) ON i > 1",
    "SELECT id, day FROM t, generate_series(d, d + n, INTERVAL 1 DAY) g(day)", "SELECT id, day::DATE AS x FROM t, generate_series(d, DATE '2024-05-31', INTERVAL 1 MONTH) g(day)",
    "SELECT t.id, m, i FROM t JOIN u ON t.id = u.id, range(t.n * u.m) r(i)", "SELECT id, a, b FROM t, range(n) x(a), range(a + 1) y(b)", "SELECT id, i, o FROM t, range(t.n) WITH ORDINALITY r(i, o)",
    "SELECT * FROM range(3) WITH ORDINALITY", "SELECT * FROM generate_series(9, 1, -3) WITH ORDINALITY AS g(v, place)", "SELECT id, i, o FROM t LEFT JOIN range(t.n) WITH ORDINALITY r(i, o) ON true",
    "SELECT * FROM range((SELECT max(n) FROM t)) r(i)", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM range(t.n) r(i) WHERE i = 2)", "SELECT id FROM t WHERE 2 IN (SELECT * FROM generate_series(1, t.n))",
    "SELECT id, (SELECT count(*) FROM range(t.n) a, generate_series(1, t.n) b WHERE a.range < b.generate_series) AS c FROM t",
    "SELECT id, unnest(range(n)) AS a, unnest(l) AS b, unnest(generate_series(id, 0, -9)) AS c, name FROM t", "SELECT unnest(range(n)) AS a, name FROM t WHERE id % 3 = 1",
    "SELECT id, unnest(range(id, id * 1000, 200)) AS a FROM t", "SELECT unnest(range(n)) + id AS a, count(*) AS c FROM t GROUP BY a", "SELECT count(*) AS c FROM t, range(id * 5000)",
    "SELECT unnest(range(9223372036854775800 + n, 9223372036854775807, 3)) AS a FROM t", "SELECT unnest(generate_series(n, -9223372036854775807, -9223372036854775807)) AS a FROM t",
    "SELECT unnest(range(range)) AS a FROM range(5)", "SELECT id, unnest(CASE WHEN id > 9 THEN range(n) END) AS a FROM t", "SELECT id, unnest(range(n) || [7]) AS a FROM t",
])
def test_rows(engines, sql):
    (names, ours), (expected, theirs) = rows(engines[0], sql), rows_of_duckdb(engines[1], sql)
    assert names == expected
    assert sorted(ours, key=repr) == sorted(theirs, key=repr)


def rows_of_duckdb(db, sql):
    table = db.sql(sql).to_arrow_table()
    return table.column_names, list(zip(*(column.to_pylist() for column in table.columns)))


def test_order_and_limit(engines):
    # The rows of a table come in its order, and those of a series in theirs.
    assert rows(engines[0], "SELECT id, i FROM t, range(id, id + 3) r(i)")[1] == [(i, i + j) for i in range(ROWS) for j in range(3)]
    assert rows(engines[0], "SELECT id, i FROM t, range(n) r(i) LIMIT 4")[1] == [(2, 0), (3, 0), (3, 1), (5, 0)]


def test_long_series_need_no_memory():
    limit = 32 << 20
    with make_runtime(cpu_threads=2, memory_limit=2 * limit) as runtime, qe.Session(runtime, query_memory_limit=limit) as session:
        session.register("t", T)
        # 80 million elements of 8 bytes, and many more that nobody reads.
        assert rows(session, "SELECT count(i), min(i), max(i) FROM t, range(id, id + 2000000) r(i)")[1] == [(ROWS * 2_000_000, 0, ROWS + 1_999_998)]
        assert rows(session, "SELECT unnest(range(id, 1000000000000000)) AS i FROM t LIMIT 3")[1] == [(0,), (1,), (2,)]


def test_schema(engines):
    result = pa.table(engines[0].sql("SELECT i, g FROM t, range(n) r(i), generate_series(d, d, INTERVAL 1 DAY) g").collect())
    assert result.schema.types == [pa.int64(), pa.timestamp("us")]
