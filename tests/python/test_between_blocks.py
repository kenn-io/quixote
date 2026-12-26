"""BETWEEN with bounds from columns, against Python's own comparisons."""
import datetime
import decimal
import itertools
import math

import pyarrow as pa
import pytest

import quixote as qe

NAN = math.nan
DAY = datetime.date(1999, 12, 31)
NOON = datetime.datetime(2000, 1, 1, 12)
# Five values of each type in ascending order. NaN is greater than every other number.
VALUES = {
    "tinyint": (pa.int8(), [-128, -1, 0, 5, 127]),
    "integer": (pa.int32(), [-(2**31), -1, 0, 5, 2**31 - 1]),
    "bigint": (pa.int64(), [-(2**63), -1, 0, 5, 2**63 - 1]),
    "uinteger": (pa.uint32(), [0, 1, 5, 2**31, 2**32 - 1]),
    "ubigint": (pa.uint64(), [0, 1, 5, 2**63, 2**64 - 1]),
    "float": (pa.float32(), [-math.inf, -0.5, 0.0, math.inf, NAN]),
    "double": (pa.float64(), [-math.inf, -0.5, 0.0, math.inf, NAN]),
    "decimal": (pa.decimal128(12, 2), [decimal.Decimal(x) for x in ("-9999999999.99", "-0.01", "0.00", "0.01", "5.00")]),
    "wide decimal": (pa.decimal128(38, 2), [decimal.Decimal(x) for x in (-(10**35), -1, 0, 1, 10**35)]),
    "date": (pa.date32(), [DAY + datetime.timedelta(days=d) for d in (-400, 0, 1, 2, 400)]),
    "timestamp": (pa.timestamp("us"), [NOON + datetime.timedelta(microseconds=d) for d in (-(10**13), -1, 0, 1, 10**13)]),
    "time": (pa.time64("us"), [datetime.time(0), datetime.time(0, 0, 0, 1), datetime.time(5), datetime.time(12), datetime.time(23, 59)]),
    "text": (pa.string(), ["", "a", "ab", "b", "é"]),
}


def between(x, low, high):
    """For places in the list of values, or None. A comparison that is false decides, whatever the other one is."""
    sides = [None if None in (x, low) else x >= low, None if None in (x, high) else x <= high]
    return False if False in sides else None if None in sides else True


@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("name", VALUES)
def test_bounds_from_columns(name, nulls):
    kind, values = VALUES[name]
    places = [*range(5), None] if nulls else range(5)
    # More than one block of rows, whose last one is not full, and no first row.
    rows = (list(itertools.product(places, repeat=3)) * 3)[:-7]
    columns = [pa.array([None if p is None else values[p] for p in side], kind) for side in zip(*rows, strict=True)]
    table = pa.table([pa.array(range(len(rows))), *columns], ["i", "x", "low", "high"]).slice(1)
    expected = {i: between(*row) for i, row in enumerate(rows) if i}
    with qe.Session() as session:
        session.register("t", table)

        def pairs(sql):
            return dict(zip(*pa.table(session.sql(sql).collect()).to_pydict().values(), strict=True))

        assert pairs("SELECT i, x BETWEEN low AND high FROM t") == expected
        # Only some of the rows of a block.
        some = {i: truth for i, truth in expected.items() if i % 3}
        assert pairs("SELECT i, x BETWEEN low AND high FROM t WHERE i % 3 <> 0") == some
        assert pairs("SELECT i, true FROM t WHERE i % 3 <> 0 AND x BETWEEN low AND high") == {i: True for i in some if some[i]}
        assert pairs("SELECT i, false FROM t WHERE x NOT BETWEEN low AND high") == {i: False for i in expected if expected[i] is False}


def test_numbers_of_several_types():
    """The operands of one BETWEEN need not have the same width or scale."""
    rows = list(itertools.product([-3, 0, 100], repeat=3))
    kinds = [pa.int8(), pa.int64(), pa.int32(), pa.decimal128(9, 2), pa.decimal128(12, 4), pa.float64()]
    with qe.Session() as session:
        for x, low, high in itertools.permutations(kinds, 3):
            columns = [pa.array([decimal.Decimal(v) if pa.types.is_decimal(kind) else v for v in side], kind)
                       for side, kind in zip(zip(*rows, strict=True), (x, low, high), strict=True)]
            session.register("t", pa.table(columns, ["x", "low", "high"]))
            result = pa.table(session.sql("SELECT x BETWEEN low AND high AS r FROM t").collect())
            assert result["r"].to_pylist() == [a <= v <= b for v, a, b in rows], (x, low, high)
