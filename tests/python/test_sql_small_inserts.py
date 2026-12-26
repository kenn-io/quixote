"""Rows that arrive a few at a time: their values, their order, and how many batches they leave."""
import datetime
import decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

D = decimal.Decimal
VALUES = {
    "i": (pa.int64(), [1, None, -(2**63), 2**63 - 1]), "b": (pa.bool_(), [True, False, None, True, True]), "x": (pa.float64(), [0.5, float("inf"), None]),
    "p": (pa.decimal128(9, 2), [D("1.25"), None, D("-9999999.99")]), "q": (pa.decimal128(38, 0), [D(10**37), None, D(-1)]),
    "t": (pa.string(), ["", "one", None, "äöü €", "a longer text than fits in twelve bytes"]), "u": (pa.large_string(), [None, "ß", ""]), "r": (pa.binary(), [b"", b"\x00\xff", None]),
    "d": (pa.date32(), [datetime.date(2024, 2, 29), None]), "z": (pa.timestamp("us", "UTC"), [datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc), None]),
    "l": (pa.list_(pa.string()), [[], ["a", None], None, ["ä"]]), "s": (pa.struct([("a", pa.int32()), ("b", pa.string())]), [{"a": 1, "b": None}, None, {"a": None, "b": "x"}]),
    "m": (pa.map_(pa.string(), pa.int64()), [[("k", 1)], [], None]),
}


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session


def rows(session, sql="SELECT * FROM t"):
    return pa.table(session.sql(sql).collect())


def part(first, count):
    return pa.table({"k": pa.array(range(first, first + count), pa.int64())}
                    | {name: pa.array([values[k % len(values)] for k in range(first, first + count)], kind) for name, (kind, values) in VALUES.items()})


def test_every_type_a_few_rows_at_a_time(session):
    session.register("empty", part(0, 0))
    session.execute("CREATE TABLE t AS SELECT * FROM empty")
    total = 0
    for count in [1] * 20 + [2, 0, 5, 1, 40, 1, 0, 3]:  # Past 64 rows, one word of nulls.
        session.register("more", part(total, count))
        session.execute("INSERT INTO t SELECT * FROM more")
        total += count
    got = rows(session)
    assert got.to_pylist() == part(0, total).to_pylist()  # In the order of the statements.
    assert got["k"].num_chunks <= 7  # The rows of 28 statements.


def test_changes_between_inserts(session):
    session.execute("CREATE TABLE t (k BIGINT, s VARCHAR)")
    expected = []
    for k in range(30):
        session.execute(f"INSERT INTO t VALUES ({k}, 'row {k}')")
        expected.append([k, f"row {k}"])
        if k % 10 == 9:
            session.execute(f"DELETE FROM t WHERE k = {k - 3}")
            session.execute(f"UPDATE t SET s = 'new' WHERE k = {k - 1}")
            expected = [[a, "new" if a == k - 1 else b] for a, b in expected if a != k - 3]
    assert [list(row.values()) for row in rows(session).to_pylist()] == expected


def test_a_query_keeps_the_rows_it_began_with(session):
    session.execute("CREATE TABLE t (k BIGINT)")
    for k in range(10):
        session.execute(f"INSERT INTO t VALUES ({k})")
    before = session.sql("SELECT k FROM t")
    session.execute("INSERT INTO t VALUES (10)")
    assert pa.table(before.collect())["k"].to_pylist() == list(range(10))
    assert rows(session)["k"].to_pylist() == list(range(11))


@pytest.mark.parametrize(("size", "batches"), [(40_000, 6), (20_000, 2)])
def test_large_rows_stay_as_they_are(session, size, batches):
    """To copy a long text takes longer than what a query saves with one batch less."""
    session.register("one", pa.table({"s": ["x" * size]}))
    session.execute("CREATE TABLE t (s VARCHAR)")
    for _ in range(6):
        session.execute("INSERT INTO t SELECT s FROM one")
    got = rows(session)["s"]
    assert got.to_pylist() == ["x" * size] * 6 and got.num_chunks == batches


def test_executemany_leaves_few_batches():
    adbc = pytest.importorskip("adbc_driver_manager.dbapi")
    assert adbc
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE t (k BIGINT, s VARCHAR)")
        cursor.executemany("INSERT INTO t VALUES (?, ?)", [(k, f"row {k}") for k in range(40)])
        cursor.execute("SELECT * FROM t")
        got = cursor.fetch_arrow_table()
    assert got.to_pydict() == {"k": list(range(40)), "s": [f"row {k}" for k in range(40)]}
    assert got["k"].num_chunks <= 6
