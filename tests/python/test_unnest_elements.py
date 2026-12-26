# SPDX-License-Identifier: MIT
"""The elements of lists of every type, with lists of different lengths side by side."""

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 300
DAY = dt.date(2024, 1, 1)
ELEMENTS = {
    "bool": (pa.bool_(), lambda i: i % 3 == 0),
    "int8": (pa.int8(), lambda i: i % 200 - 100),
    "uint16": (pa.uint16(), lambda i: 65535 - i),
    "int32": (pa.int32(), lambda i: i * 1000003 % 2**31),
    "uint64": (pa.uint64(), lambda i: 2**64 - 1 - i),
    "double": (pa.float64(), lambda i: i / 7),
    "small_decimal": (pa.decimal128(9, 2), lambda i: Decimal(i) / 4),
    "decimal": (pa.decimal128(38, 3), lambda i: Decimal(10**30 + i)),
    "date": (pa.date32(), lambda i: DAY + dt.timedelta(days=i % 5000)),
    "text": (pa.string(), lambda i: "" if i % 5 == 0 else "text " * (i % 4) + str(i)),
    "large_text": (pa.large_string(), lambda i: "ä" * (i % 20)),
    "bytes": (pa.binary(), lambda i: bytes([i % 256, 0])),
    "list": (pa.list_(pa.int16()), lambda i: list(range(i % 4))),
    "struct": (pa.struct([("a", pa.int32()), ("b", pa.string())]), lambda i: {"a": i, "b": str(i)}),
}


def lists(name, size, nulls, hidden, large):
    """A column and its rows. NULL lists still have their elements in the column if they are `hidden`."""
    kind, value = ELEMENTS[name]
    ends, values, rows = [0], [], []
    for row in range(ROWS):
        items = [None if nulls and (row + i) % 7 == 2 else value(ends[-1] + i) for i in range(size(row))]
        null = nulls and row % 11 == 5
        rows.append(None if null else items)
        values += items if hidden or not null else []
        ends.append(len(values))
    build, offsets = (pa.LargeListArray, pa.int64()) if large else (pa.ListArray, pa.int32())
    mask = pa.array([row is None for row in rows]) if nulls else None
    return build.from_arrays(pa.array(ends, offsets), pa.array(values, kind), mask=mask), rows


@pytest.fixture(scope="module")
def runtime():
    with make_runtime(cpu_threads=2, io_threads=1) as opened:
        yield opened


@pytest.mark.parametrize("shape", ["plain", "nulls", "hidden", "large"])
@pytest.mark.parametrize("name", ELEMENTS)
def test_two_lists(runtime, name, shape):
    nulls, hidden = shape != "plain", shape in ("hidden", "large")
    a, some = lists(name, lambda row: row * 5 % 8, nulls, hidden, shape == "large")
    b, other = lists(name, lambda row: 90 if row == 100 else row * 3 % 5, nulls, hidden, False)
    data = pa.table({"id": range(ROWS), "a": a, "b": b})
    # Batches whose columns do not begin at a full byte of a bitmap.
    data = pa.concat_tables([data.slice(3, 74), data.slice(77, 1), data.slice(78)])
    pairs = []
    for row in range(3, ROWS):
        one, two = some[row] or [], other[row] or []
        pairs += [(row, one[i] if i < len(one) else None, two[i] if i < len(two) else None) for i in range(max(len(one), len(two)))]

    with qe.Session(runtime) as session:
        session.register("t", data)

        def rows(query):
            result = pa.table(session.sql(query).collect())
            result.validate(full=True)
            return list(zip(*(column.to_pylist() for column in result.columns)))

        assert rows("SELECT id, unnest(a) AS x, unnest(b) AS y FROM t") == pairs
        assert rows("SELECT unnest(b) AS y, id FROM t WHERE id % 3 = 1") == [(y, row) for row in range(3, ROWS) if row % 3 == 1 for y in other[row] or []]
        alone = [(x,) for row in some[3:] for x in row or []]
        assert rows("SELECT x FROM t, unnest(a) AS u(x)") == alone
        # An empty or NULL list keeps its row in a LEFT JOIN.
        kept = [(row, x) for row in range(3, ROWS) for x in some[row] or [None]]
        assert rows("SELECT id, x FROM t LEFT JOIN unnest(a) AS u(x) ON true") == kept
