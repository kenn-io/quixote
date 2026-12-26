# SPDX-License-Identifier: MIT
"""Lists that a query makes, as they come back to the caller."""

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 200
EPOCH = dt.datetime(2024, 1, 2, 3, 4, 5)
VALUES = {
    "int8": (pa.int8(), lambda i: i % 100 - 50),
    "uint16": (pa.uint16(), lambda i: 65535 - i),
    "int32": (pa.int32(), lambda i: i * 1000003 % 2**31),
    "int64": (pa.int64(), lambda i: 2**62 - i),
    "uint64": (pa.uint64(), lambda i: 2**64 - 1 - i),
    "float32": (pa.float32(), lambda i: i / 4),
    "float64": (pa.float64(), lambda i: i / 7),
    "bool": (pa.bool_(), lambda i: i % 3 == 0),
    "small_decimal": (pa.decimal128(9, 2), lambda i: Decimal(i) / 4),
    "decimal": (pa.decimal128(38, 3), lambda i: Decimal(10**30 + i)),
    "date": (pa.date32(), lambda i: dt.date(2024, 1, 1) + dt.timedelta(days=i)),
    "timestamp": (pa.timestamp("us"), lambda i: EPOCH + dt.timedelta(seconds=i)),
    "text": (pa.string(), lambda i: "" if i % 5 == 0 else "text " * (i % 4) + str(i)),
    "large_text": (pa.large_string(), lambda i: "ä" * (i % 20)),
    "bytes": (pa.binary(), lambda i: bytes([i % 256, 0])),
}


def table(name, nulls):
    kind, value = VALUES[name]
    a = [None if nulls and i % 7 == 0 else value(i) for i in range(ROWS)]
    b = [None if nulls and i % 11 == 3 else value(i + 1) for i in range(ROWS)]
    data = pa.table({"id": range(ROWS), "a": pa.array(a, kind), "b": pa.array(b, kind)})
    # Batches that do not begin at a full byte of a bitmap.
    return pa.concat_tables([data.slice(0, 75), data.slice(75, 3), data.slice(78)]), a, b


@pytest.fixture(scope="module")
def rows():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime:

        def run(sql, data):
            with qe.Session(runtime) as session:
                session.register("t", data)
                result = pa.table(session.sql(sql).collect())
            result.validate(full=True)
            return result.column(0).to_pylist()

        yield run


@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("name", VALUES)
def test_lists_of_values(rows, name, nulls):
    data, a, b = table(name, nulls)
    every = range(ROWS)
    some = [i for i in every if i % 3 == 1]
    assert rows("SELECT [a, b] FROM t", data) == [[a[i], b[i]] for i in every]
    assert rows("SELECT [a, b, NULL, a] FROM t WHERE id % 3 = 1", data) == [[a[i], b[i], None, a[i]] for i in some]
    assert rows("SELECT [a, b, a][2:] FROM t", data) == [[b[i], a[i]] for i in every]
    # The lists of a row have one element, two or none, or are NULL.
    mixed = "CASE id % 4 WHEN 0 THEN [a] WHEN 1 THEN [a, b] WHEN 2 THEN [] END"
    expected = [[[a[i]], [a[i], b[i]], [], None][i % 4] for i in every]
    assert rows(f"SELECT {mixed} FROM t", data) == expected
    assert rows("SELECT CASE WHEN id % 2 = 0 THEN [a, b] END FROM t", data) == [None if i % 2 else [a[i], b[i]] for i in every]


@pytest.mark.parametrize("target", ["TINYINT", "BIGINT", "DOUBLE", "DECIMAL(9,2)", "VARCHAR", "BOOLEAN"])
def test_lists_of_another_type(rows, target):
    lists = [None if i % 9 == 4 else [None if (i + k) % 5 == 0 else (i + k) % 100 for k in range(i % 4)] for i in range(ROWS)]
    data = pa.table({"id": range(ROWS), "l": pa.array(lists, pa.list_(pa.int32()))}).slice(3)
    convert = {"DOUBLE": float, "DECIMAL(9,2)": lambda x: Decimal(x).quantize(Decimal("0.01")), "VARCHAR": str, "BOOLEAN": bool}.get(target, int)
    expected = [None if x is None else [None if y is None else convert(y) for y in x] for x in lists]
    assert rows(f"SELECT l::{target}[] FROM t", data) == expected[3:]
    assert rows(f"SELECT l::{target}[] FROM t WHERE id % 3 = 1", data) == [expected[i] for i in range(3, ROWS) if i % 3 == 1]
    assert rows(f"SELECT (l::{target}[])[2:] FROM t", data) == [None if x is None else x[1:] for x in expected[3:]]


def test_split_texts(rows):
    texts = [None if i % 9 == 4 else ",".join(["", "ab", "a longer part"][(i + k) % 3] for k in range(i % 4)) for i in range(ROWS)]
    data = pa.table({"id": range(ROWS), "s": texts})
    expected = [None if s is None else s.split(",") for s in texts]
    assert rows("SELECT string_split(s, ',') FROM t", data) == expected
    assert rows("SELECT string_split(s, ',') FROM t WHERE id % 5 = 2", data) == [expected[i] for i in range(ROWS) if i % 5 == 2]


def test_lists_with_long_offsets_and_without_rows(rows):
    data = pa.table({"l": pa.array([[1, None], None, [], [3]], pa.large_list(pa.int32()))})
    assert rows("SELECT l::BIGINT[] FROM t", data) == [[1, None], None, [], [3]]
    assert rows("SELECT l::BIGINT[] FROM t WHERE len(l) > 5", data) == []
    assert rows("SELECT l::BIGINT[] FROM t WHERE l IS NULL", data) == [None]
    assert rows("SELECT [l] FROM t", data) == [[[1, None]], [None], [[]], [[3]]]
