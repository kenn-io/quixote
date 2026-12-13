"""Filtered row positions, including slices with unaligned validity bits."""
from decimal import Decimal
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        yield session


@pytest.mark.parametrize("dtype", [
    pa.int8(), pa.uint8(), pa.int16(), pa.uint16(),
    pa.int32(), pa.uint32(), pa.int64(), pa.uint64(),
])
def test_integer_range_positions(session, dtype):
    unsigned = pa.types.is_unsigned_integer(dtype)
    lo = 0 if unsigned else -(1 << (dtype.bit_width - 1))
    hi = lo + (1 << dtype.bit_width) - 1
    # Include a whole mask word, a tail, and nulls straddling the word boundary.
    values = [lo, hi, 2, 1, None, hi - 1, lo + 1, 3] * 8 + [None, hi, lo, 1, 2]
    values[10], values[19], values[63] = lo, None, None
    table = pa.table({
        "pos": range(len(values)),
        "x": pa.array([hi, None, lo, *values, hi], dtype).slice(3, len(values)),
    })
    session.register("t", table)
    if dtype == pa.uint64():
        # SQL integer literals end at INT64_MAX.
        q = session.from_arrow(table).filter(qe.col("x") >= qe.lit_uint64(hi))
        assert pa.table(q.select("pos").collect())[0].to_pylist() == [1, 9, 17, 25, 33, 41, 49, 57, 65]
        hi = 2**63 - 1
    predicates = [
        (f"x < {lo}", lambda x: False),
        (f"{hi} < x", lambda x: hi < x),
        (f"x <= {hi}", lambda x: x <= hi),
        (f"{lo} >= x", lambda x: x == lo),
        (f"x <> {hi}", lambda x: x != hi),
        (f"{hi} = x", lambda x: x == hi),
        ("x > 1", lambda x: x > 1),
        ("x BETWEEN 1 AND 2", lambda x: x in (1, 2)),
        ("x BETWEEN SYMMETRIC 2 AND 1", lambda x: x in (1, 2)),
        ("x BETWEEN 2 AND 1", lambda x: False),
        (f"x < 1 OR (x > 2 AND x < {hi})", lambda x: x < 1 or 2 < x < hi),
    ]
    for predicate, matches in predicates:
        expected = [i for i, x in enumerate(values) if x is not None and matches(x)]
        actual = pa.table(session.sql(f"SELECT pos FROM t WHERE {predicate}").collect())
        assert actual[0].to_pylist() == expected, predicate


@pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_PARQUET"),
    reason="requires the optional Parquet component",
)
def test_decimal_ranges_match_full_width_arrow(session, tmp_path):
    import pyarrow.parquet as pq

    # Private scan columns use 32 and 64 bits. Arrow supplies the same
    # coefficients in 128 bits and takes the general comparison path.
    x = [None, -2, 0, 1, 2, 3, Decimal("1.01"), None] * 9
    y = [3, None, 0, 1, 2, None, 0, -1] * 9
    table = pa.table({
        "pos": range(len(x)),
        "x": pa.array(x, pa.decimal128(9, 2)),
        "y": pa.array(y, pa.decimal128(18, 2)),
    })
    path = tmp_path / "ranges.parquet"
    pq.write_table(table, path, store_decimal_as_integer=True)
    session.register("wide", table)
    session.register("narrow", path)
    for predicate, offsets in [
        ("x BETWEEN 1.00 AND 2.00 OR y > 2.00", [0, 3, 4, 6]),
        ("x < -99999999.00 OR y >= 0.00", [0, 2, 3, 4, 6]),
        ("x > 1.005 OR y < 0.00", [4, 5, 6, 7]),
    ]:
        expected = [base + i for base in range(0, len(x), 8) for i in offsets]
        for source in ("narrow", "wide"):
            actual = pa.table(session.sql(f"SELECT pos FROM {source} WHERE {predicate}").collect())
            assert actual[0].to_pylist() == expected, (predicate, source)


def test_timestamp_filter_and_null_tail(session):
    ticks = [None, -1, 0, 1, None, 2, -2] * 10
    ts = pa.array([9, 8, 7, *ticks, 42], pa.timestamp("us")).slice(3, len(ticks))
    session.register("t", pa.table({"ts": ts, "pos": range(len(ticks))}))
    for predicate, offsets in [
        ("ts >= TIMESTAMP '1970-01-01 00:00:00'", [2, 3, 5]),
        ("ts IS NULL", [0, 4]),
        ("ts IS NOT NULL", [1, 2, 3, 5, 6]),
    ]:
        actual = pa.table(session.sql(f"SELECT pos FROM t WHERE {predicate}").collect())
        assert actual[0].to_pylist() == [base + i for base in range(0, len(ticks), 7) for i in offsets]


def test_sparse_nulls_and_widening(session):
    session.register("t", pa.table({
        "pos": range(8),
        "x": pa.array([0, 0, None, 255, 2, 0, None, 4, 3, 1], pa.uint8()).slice(2),
    }))

    def positions(predicate):
        return pa.table(session.sql(f"SELECT pos FROM t WHERE {predicate}").collect())[0].to_pylist()

    assert positions("x IS NULL OR x >= 255") == [0, 1, 4]
    assert positions("pos > 1 AND x IS NOT NULL AND x < 3") == [2, 3, 7]
    assert positions("x BETWEEN -1 AND 256") == [1, 2, 3, 5, 6, 7]
    assert positions("x > 256") == []
    assert positions("pos IS NULL") == []
    assert positions("pos IS NOT NULL") == list(range(8))


def test_combined_ranges_use_independent_offsets(session):
    x = [None, -1, 3, 5, 2, 4, 0, None, 1] * 8
    y = [1, 1, 1, None, 3, 2, 3, None, 0] * 8
    session.register("t", pa.table({
        "pos": range(len(x)),
        "x": pa.array([5, *x], pa.int16()).slice(1),
        "y": pa.array([0] * 7 + y, pa.uint32()).slice(7),
    }))
    sql = """
        SELECT pos FROM t
        WHERE (x BETWEEN 0 AND 3 AND y <> 0) OR (y = 1 OR x >= 4)
    """
    expected = [base + i for base in range(0, len(x), 9) for i in (0, 1, 2, 3, 4, 5, 6)]
    assert pa.table(session.sql(sql).collect())[0].to_pylist() == expected

    # A true left arm does not mask an error in an eager OR.
    with pytest.raises(ValueError, match="invalid modulo"):
        session.sql("SELECT pos FROM t WHERE pos >= 0 OR y % 0 = 0").collect()
