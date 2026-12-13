"""Narrow filters, clock fields and mixed-scale arithmetic on sliced Arrow inputs."""
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        yield session


@pytest.mark.parametrize("dtype,needle", [
    (pa.int8(), -128), (pa.uint8(), 255),
    (pa.int16(), -32768), (pa.uint16(), 65535),
    (pa.int32(), -(2**31)), (pa.uint32(), 2**32 - 1),
])
def test_integer_filter_preserves_positions(session, dtype, needle):
    values = [needle, 1, None, needle, 0, 1, needle, None, 0]
    session.register("t", pa.table({
        "id": range(len(values)),
        "x": pa.array([0, None, 1, *values], dtype).slice(3),
    }))

    def ids(predicate):
        return pa.table(session.sql(f"SELECT id FROM t WHERE {predicate}").collect())[0].to_pylist()

    assert ids(f"x = {needle}") == [0, 3, 6]
    assert ids(f"{needle} <> x") == [1, 4, 5, 8]
    assert ids(f"id > 1 AND x = {needle}") == [3, 6]
    assert ids(f"x = {needle} OR x = 0") == [0, 3, 4, 6, 8]


@pytest.mark.parametrize("unit,ticks", [("s", 1), ("ms", 1000), ("us", 10**6), ("ns", 10**9)])
@pytest.mark.parametrize("nullable", [False, True])
def test_clock_fields_across_epoch(session, unit, ticks, nullable):
    values = [-(2**63), -86400 * ticks - 1, -3600 * ticks, -60 * ticks - 1, -1, 0,
              60 * ticks - 1, 3661 * ticks, 2**63 - 1]
    if nullable:
        values[5] = None
    ts = pa.array([42, *values], pa.timestamp(unit)).slice(1)
    session.register("t", pa.table({"ts": ts, "id": range(len(values))}))
    sql = "SELECT hour(ts), extract(minute FROM ts), second(ts) FROM t"

    # Python floor division and divmod also cover timestamps outside datetime's range.
    def clock(value):
        if value is None:
            return (None, None, None)
        hour, rest = divmod(value // ticks % 86400, 3600)
        return (hour, *divmod(rest, 60))

    expected = [clock(v) for v in values]
    for clause, rows in [("", expected), (" WHERE id % 2 = 1", expected[1::2])]:
        out = pa.table(session.sql(sql + clause).collect())
        assert list(zip(*(c.to_pylist() for c in out.columns))) == rows


def test_mixed_scale_subtraction_with_cancellation(session):
    # The coarse value scaled by ten exceeds signed int128 before cancellation.
    coarse = Decimal("1.8e37")
    fine = Decimal("9e36")
    session.register("t", pa.table({
        "a": pa.array([0, coarse, -coarse, -2, None, coarse], pa.decimal128(38, 0)).slice(1),
        "b": pa.array([fine, -fine, Decimal("-3.7"), -fine, 0], pa.decimal128(38, 1)),
    }))
    out = pa.table(session.sql("SELECT a - b, b - a FROM t WHERE b <> 0").collect())
    assert out[0].to_pylist() == [fine, -fine, Decimal("1.7"), None]
    assert out[1].to_pylist() == [-fine, fine, Decimal("-1.7"), None]
    with pytest.raises(ValueError, match="decimal arithmetic overflow"):
        session.sql("SELECT a - b FROM t").collect()


@pytest.mark.parametrize("increment", ["1e36", "9e36"])
def test_mixed_scale_addition_overflow(session, increment):
    # Scaling fits int128 in both cases. The sum exceeds decimal precision
    # in the first case and also overflows the signed coefficient in the second.
    session.register("t", pa.table({
        "a": pa.array([Decimal(increment)], pa.decimal128(38, 0)),
        "b": pa.array([Decimal("9e36")], pa.decimal128(38, 1)),
    }))
    with pytest.raises(ValueError, match="decimal arithmetic overflow"):
        session.sql("SELECT a + b FROM t").collect()


@pytest.mark.parametrize("nullable", [False, True])
def test_grouped_decimal_product_matches_scalar_projection(session, nullable):
    # Two four-lane blocks and a tail. A null sends the group through the
    # full-width evaluator even when all the coefficients fit narrow lanes.
    amounts = [Decimal(x) for x in ("-2.50", "0", "7", "1", "-8", "0.01", "40000000", "3", "-5")]
    rates = [Decimal(x) for x in ("-0.3", "1", "0.25", "0.6", "-1", "0.04", "0.7", "2", "1.2")]
    if nullable:
        rates[2] = None
    keys = [0, 1, 1, 0, 1, 0, 0, 1, 0]
    session.register("t", pa.table({
        "k": keys,
        "a": pa.array([0, *amounts], pa.decimal128(15, 2)).slice(1),
        "r": pa.array([0, *rates], pa.decimal128(6, 2)).slice(1),
    }))
    expected = [a * (1 - r) if r is not None else None for a, r in zip(amounts, rates)]
    projected = pa.table(session.sql("SELECT a * (1 - r) FROM t").collect())
    assert projected[0].to_pylist() == expected
    grouped = pa.table(session.sql("SELECT k, sum(a * (1 - r)) FROM t GROUP BY k ORDER BY k").collect())
    assert grouped[1].to_pylist() == [
        sum(v for k, v in zip(keys, expected) if k == group and v is not None) for group in (0, 1)
    ]
