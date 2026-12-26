"""A number is looked up in a list in one of three ways, by the size of the list and how far its numbers lie apart."""
import datetime as dt

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

DAY = dt.date(2024, 1, 1)
VALUES = [0, 1, 2, 3, 5, 8, 9, 63, 64, 65, 100, 127, 128, 1000, 9000, None, 9215, 9216, 30_000, 7, 4, 65]
# Few close numbers, a bit for each number in between, just too far apart for that, and far apart.
LISTS = {
    "eight": [1, 3, 5, 8, 9, 64, 65, 100],
    "close": [0, 1, 3, 5, 8, 63, 64, 100, 128, 7000],
    "far": [1, 2, 5, 8, 9, 64, 100, 128, 30_000],
    "twice": [5, 5, 8, 8, 1, 1, 64, 64, 9, 9, 3, 3],
    "one_of_many": list(range(10_000, 29_000, 1000)) + [5],
    "none": [6, 10, 11, 12, 13, 14, 15, 16, 17, 18],
}
TYPES = {
    "BIGINT": lambda n: n, "INTEGER": lambda n: n, "SMALLINT": lambda n: n, "USMALLINT": lambda n: n, "UINTEGER": lambda n: n,
    "UBIGINT": lambda n: n, "DATE": lambda n: DAY + dt.timedelta(days=n), "TIMESTAMP": lambda n: dt.datetime(2024, 1, 1) + dt.timedelta(microseconds=n),
}


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        columns = {"id": pa.array(range(len(VALUES)), pa.int64())}
        arrow = {"BIGINT": pa.int64(), "INTEGER": pa.int32(), "SMALLINT": pa.int16(), "USMALLINT": pa.uint16(), "UINTEGER": pa.uint32(),
                 "UBIGINT": pa.uint64(), "DATE": pa.date32(), "TIMESTAMP": pa.timestamp("us")}
        for name, make in TYPES.items():
            columns[name] = pa.array([None if v is None else make(v) for v in VALUES], arrow[name])
        s.register("t", s.from_arrow(pa.table(columns)).collect())
        yield s


def literal(type_name, n):
    value = TYPES[type_name](n)
    return f"{type_name} '{value}'" if type_name in ("DATE", "TIMESTAMP") else str(value)


def ids(session, condition):
    return pa.table(session.sql(f"SELECT id FROM t WHERE {condition} ORDER BY id").collect())["id"].to_pylist()


@pytest.mark.parametrize("name", LISTS)
@pytest.mark.parametrize("type_name", TYPES)
def test_a_list_finds_its_numbers(session, type_name, name):
    values = ", ".join(literal(type_name, n) for n in LISTS[name])
    found = [i for i, v in enumerate(VALUES) if v in LISTS[name]]
    others = [i for i, v in enumerate(VALUES) if v is not None and v not in LISTS[name]]
    condition = f'"{type_name}" IN ({values})'
    assert ids(session, condition) == found
    assert ids(session, f'"{type_name}" NOT IN ({values})') == others
    # Behind another condition only some rows are looked at, and a result has NULL for NULL.
    assert ids(session, f"id % 3 = 1 AND {condition}") == [i for i in found if i % 3 == 1]
    result = session.sql(f"SELECT {condition} AS found FROM t ORDER BY id").to_arrow()["found"].to_pylist()
    assert result == [None if v is None else v in LISTS[name] for v in VALUES]


def test_a_null_in_the_list_leaves_other_numbers_unknown(session):
    values = ", ".join(map(str, LISTS["close"]))
    result = session.sql(f'SELECT "BIGINT" IN ({values}, NULL) AS found FROM t ORDER BY id').to_arrow()["found"].to_pylist()
    assert result == [True if v in LISTS["close"] else None for v in VALUES]


def test_numbers_at_the_ends_of_their_types(session):
    ends = [-(2**63), -(2**63) + 5, -1, 0, 2**63 - 1]
    session.register("ends", session.from_arrow(pa.table({"n": pa.array(ends, pa.int64())})).collect())
    table = session.sql("SELECT n FROM ends")
    n = qe.col("n")
    # As patterns of 64 bits, the numbers beyond a BIGINT look like the negative ones.
    beyond = [2**63 + i for i in range(10)]
    assert pa.table(table.filter(n.is_in(beyond)).collect()).num_rows == 0
    assert pa.table(table.filter(n.is_in([*beyond, 2**63 - 1])).collect())["n"].to_pylist() == [2**63 - 1]
    assert pa.table(table.filter(n.is_in([*ends[:2], *range(100, 109)])).collect())["n"].to_pylist() == ends[:2]
    assert pa.table(table.filter(n.is_in([*ends, *range(100, 109)])).collect())["n"].to_pylist() == ends
