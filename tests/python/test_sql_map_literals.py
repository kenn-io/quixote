# SPDX-License-Identifier: MIT
"""MAP {key: value} and MAP(keys, values), checked against DuckDB."""

import datetime as dt
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 30
KEYS = [None if i % 11 == 4 else [f"k{(i * 7 + j) % 40}" for j in range(i % 6)] for i in range(ROWS)]
T = pa.table({
    "id": pa.array(range(ROWS), pa.int64()),
    "k": pa.array([None if i % 7 == 3 else f"key {i % 5}" for i in range(ROWS)]),
    "n": pa.array([None if i % 4 == 1 else i - 9 for i in range(ROWS)], pa.int32()),
    "f": pa.array([i / 4 for i in range(ROWS)], pa.float64()),
    "d": pa.array([Decimal(i) / 4 for i in range(ROWS)], pa.decimal128(8, 2)),
    "day": pa.array([dt.date(2024, 1, 1) + dt.timedelta(days=i) for i in range(ROWS)]),
    "ks": pa.array(KEYS, pa.list_(pa.string())),
    "vs": pa.array([None if i % 13 == 6 else [None if j == 2 else i + j for j in range(len(x or []))] for i, x in enumerate(KEYS)], pa.large_list(pa.int64())),
    "s": pa.array([{"a": i, "b": [i, None]} for i in range(ROWS)], pa.struct([("a", pa.int64()), ("b", pa.list_(pa.int64()))])),
    # More keys than are compared in pairs, in no order. In one row the first one comes again.
    "many": pa.array([[f"{j * 17 % 50} {i}" for j in range(50)] + ([f"0 {i}"] if i == 20 else []) for i in range(ROWS)]),
})


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        # Batches that do not begin at a full byte of a bitmap.
        session.register("t", pa.concat_tables([T.slice(0, 3), T.slice(3)]))
        db.register("t", T)
        yield session, db


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    table.validate(full=True)
    return list(zip(*(column.to_pylist() for column in table.columns)))


def theirs(db, sql):
    return [tuple(row.values()) for row in db.sql(sql).to_arrow_table().to_pylist()]


@pytest.mark.parametrize("value", [
    "MAP {'a': 1, 'b': 2}", "map{'a':n}", "MAP {}", "MAP()", "MAP {'a': NULL, 'b': n}", "MAP {id: k}", "MAP {f: n, 0.1 + id: 1}", "MAP {d: day}", "MAP {day: d, day + 1: 0}",
    "MAP {id: s, -1: {'a': 7, 'b': [8]}}", "MAP {s: id}", "MAP {[id, n]: [k]}", "MAP {'x': MAP {id: k}, 'y': MAP {}, 'z': NULL}", "MAP {coalesce(k, 'none'): n, 'k' || id: id}",
    "MAP {'b': 1, 'a': 2}", "MAP(['a', 'b'], [n, id])", "MAP(ks, vs)", "MAP(ks, ks)", "MAP(['x' || id], [s])", "MAP(NULL, ks)", "MAP([], [])", "MAP(ks[2:], vs[2:])",
    "MAP([id, id + 1], [ks, NULL])", "[MAP {'a': id}, MAP {}, NULL]", "{'m': MAP(ks, vs), 'n': n}", "coalesce(MAP(ks, vs), MAP {'none': 0})", "coalesce(MAP(ks, vs), MAP {})",
    "CASE WHEN id % 3 = 0 THEN MAP {'a': id} WHEN id % 3 = 1 THEN MAP {} END", "MAP {'a': id}['a']", "MAP {'a': id, 'b': n}[k]",
    "MAP {'key 1': id, 'key 2': n, 'key 3': NULL}[k]", "MAP {'key 1': 'x', 'key 4': k}[k]", "MAP {3: 'x', -5: 'y'}[n]", "MAP {3: 1, 4: 2}[f]", "MAP {1.25: 1, 2: 7}[d]",
    "MAP {DATE '2024-01-03': 1.5, DATE '2024-01-09': 2}[day]", "MAP {true: 1}[n > 3]", "MAP {0.5::DOUBLE: 1}[f]", "MAP {[1]: 2}[[id]]", "MAP {'a': 1}[NULL]",
    "MAP(ks, vs)['k7']", "MAP {id: k}[id]",
    "map_keys(MAP {'a': n, 'b': 1})", "map_values(MAP {'a': n, id::VARCHAR: 1})", "map_keys(MAP(ks, vs))", "map_values(MAP(ks, vs))[2:]",
    "CASE WHEN id % 2 = 0 THEN map_keys(MAP {'a': n, 'b': 1}) ELSE ['c', k] END", "CASE WHEN id % 2 = 1 THEN map_keys(MAP {'a': n, 'b': 1}) ELSE ['c', k] END",
    "CASE WHEN id % 3 = 0 THEN map_keys(MAP {'a': 'b'}) ELSE map_values(MAP {'a': 'b'}) END", "[map_keys(MAP {'a': 'b'}), ['x'], map_values(MAP {'y': k})]",
    "cardinality(MAP(ks, vs))", "MAP {'a': n} = MAP {'a': id - 9}", "MAP {'a': 1, 'b': 2} = MAP {'b': 2, 'a': 1}", "MAP(many[1:50], many[1:50])",
])
def test_values(engines, value):
    for sql in (f"SELECT id, {value} AS x FROM t ORDER BY id", f"SELECT id, {value} AS x FROM t WHERE id % 3 = 1 ORDER BY id"):
        assert rows(engines[0], sql) == theirs(engines[1], sql)


@pytest.mark.parametrize("sql", [
    "SELECT MAP {'a': id % 2} AS m, count(*) AS c FROM t GROUP BY m ORDER BY c, m", "SELECT max(MAP {'a': id}) AS m, min(MAP(ks, vs)) AS n FROM t",
    "SELECT count(DISTINCT MAP {id % 3: 'x'}) AS c FROM t", "SELECT id FROM t WHERE MAP {'key 1': 1, 'key 2': 2}[k] = 2 ORDER BY id", "SELECT id FROM t ORDER BY MAP {'a': -id}",
    "SELECT * FROM (VALUES (1, MAP {'a': 1}), (2, MAP {'b': 2, 'c': NULL})) v(i, m) ORDER BY i", "SELECT MAP(list(id ORDER BY id), list(f ORDER BY id)) AS m FROM t WHERE id < 5",
    "SELECT MAP {'top': (SELECT max(id) FROM t)} AS m",
])
def test_queries(engines, sql):
    assert rows(engines[0], sql) == theirs(engines[1], sql)


def test_arrow_type(engines):
    types = pa.table(engines[0].sql("SELECT MAP {'a': 1} AS x, MAP {} AS y, MAP(ks, vs) AS z FROM t").collect()).schema.types
    assert types == [pa.map_(pa.string(), pa.int64()), pa.map_(pa.int32(), pa.int32()), pa.map_(pa.string(), pa.int64())]
    assert not types[0].key_field.nullable and types[0].item_field.nullable


@pytest.mark.parametrize(("value", "error", "message"), [
    ("MAP {NULL: 1}", ValueError, "a key of a map cannot be NULL"), ("MAP {k: 1}", ValueError, "a key of a map cannot be NULL"),
    ("MAP {'a': 1, 'a': 2}", ValueError, "the keys of a map must be different"), ("MAP {1: 'x', 1.0: 'y'}", ValueError, "the keys of a map must be different"),
    ("MAP {id: 1, 7: 2}", ValueError, "the keys of a map must be different"), ("MAP {0.0::DOUBLE: 1, -0.0::DOUBLE: 2}", ValueError, "the keys of a map must be different"),
    ("MAP {'nan'::DOUBLE: 1, 'nan'::DOUBLE: 2}", ValueError, "the keys of a map must be different"), ("MAP(many, many)", ValueError, "the keys of a map must be different"),
    ("MAP(['a', 'b'], [1])", ValueError, "MAP requires as many values as keys"), ("MAP(ks, many)", ValueError, "MAP requires as many values as keys"),
    ("MAP {'key 1': 1, 'key 1': 2}[k]", ValueError, "the keys of a map must be different"), ("MAP {'key 1': 1, NULL: 2}[k]", ValueError, "a key of a map cannot be NULL"),
    ("MAP {'none': 1 // (id - 5), 'key 1': 2}[k]", ValueError, "invalid integer division"),
    ("MAP {1 // (id - 5): 1}", ValueError, "invalid integer division"), ("MAP(ks)", ValueError, "a list of keys and a list of values"),
    ("MAP(id, ks)", TypeError, "a list of keys and a list of values, got int64"), ("MAP {'a': 1, 'b': 'x'}", ValueError, "'x' cannot be converted to int64"),
    ("MAP {'a': 1, 'b'}", ValueError, "expected ':'"), ("MAP {'a': 1", ValueError, "expected '}'"),
])
def test_errors(engines, value, error, message):
    with pytest.raises(error, match=message):
        engines[0].sql(f"SELECT {value} FROM t").collect()


def test_only_rows_that_are_read_can_fail(engines):
    values = {"MAP {k: id}": "k IS NOT NULL", "MAP {id: 1, 7: 2}": "id <> 7", "MAP(many, many)": "id <> 20", "MAP(ks, vs)": "id < 100"}
    for value, good in values.items():
        for sql in (f"SELECT id, CASE WHEN {good} THEN {value} END AS x FROM t ORDER BY id", f"SELECT id, {value} AS x FROM t WHERE {good} ORDER BY id"):
            assert rows(engines[0], sql) == theirs(engines[1], sql)


def test_a_table_and_a_column_may_be_called_map():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("map", pa.table({"map": [1, 2]}))
        assert rows(session, "SELECT map, MAP {'a': map}['a'] AS x FROM map WHERE map.map > 1") == [(2, 2)]


def test_parameters():
    dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        assert cursor.adbc_prepare("SELECT MAP {'a': 1.5, 'b': ?}['b'] AS x").types == [pa.decimal128(2, 1)]
        cursor.execute("SELECT MAP {?: 1, 'b': 2}[?] AS x, cardinality(MAP {1: ?}) AS n", ("a", "a", None))
        assert cursor.fetchall() == [(1, 1)]
        with pytest.raises(dbapi.Error, match="a key of a map cannot be NULL"):
            cursor.execute("SELECT MAP {?: 1, 'b': 2} AS x", (None,)).fetchall()
