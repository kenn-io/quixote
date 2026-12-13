# SPDX-License-Identifier: MIT
"""Filter, scalar reduction and collection contracts across mask boundaries."""
from decimal import Decimal
import math
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as s:
        yield s


@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64()])
@pytest.mark.parametrize("refine", [False, True])
def test_boolean_masks_keep_only_true_rows(session, dtype, refine):
    # Independently sliced validity bitmaps, one full word and a short tail.
    x = [None, 2, 3, 1, None, 7, -2, 4] * 9
    y = [1, None, 1, 1, None, 8, 0, 4] * 9
    source = session.from_arrow(pa.record_batch({
        "pos": range(72),
        "x": pa.array([1] * 3 + x + [1], dtype).slice(3, 72),
        "y": pa.array([2] * 7 + y + [2], dtype).slice(7, 72),
    }))
    if refine:
        source = source.filter(qe.col("pos") >= 23)
    a, b = qe.col("x"), qe.col("y")
    for predicate, offsets in [
        ((a < b) | a.is_null() | a.is_in([1, 3, 3]), [0, 2, 3, 4, 5, 6]),
        (~((a <= b) | a.is_in([2, 7])), [2]),
        (~((a != b) & b.is_not_null()), [1, 3, 4, 7]),
        (~((a == b) | (a > 4)), [2, 6]),
        (~(a.is_in([1, None]) & (a < b)), [2, 3, 7]),
        (~a.is_in([3, None]), []),
        (~a.is_in([]), [1, 2, 3, 5, 6, 7]),
        (~(a < 0) & (b.is_null() | (a == b)), [1, 3, 7]),
    ]:
        result = pa.table(source.filter(predicate).select("pos").collect())
        expected = [base + i for base in range(0, 72, 8) for i in offsets
                    if not refine or base + i >= 23]
        assert result[0].to_pylist() == expected


@pytest.mark.parametrize("dtype", [pa.int8(), pa.uint8(), pa.int16(), pa.uint16(),
                                   pa.int32(), pa.uint32(), pa.int64(), pa.uint64()])
def test_membership_never_wraps_out_of_range_literals(session, dtype):
    low = 0 if pa.types.is_unsigned_integer(dtype) else -(1 << (dtype.bit_width - 1))
    high = low + (1 << dtype.bit_width) - 1
    values = [low, high, None, 1, 7, 0] * 11
    q = session.from_arrow(pa.record_batch({"v": pa.array([0] + values, dtype).slice(1)}))
    x = qe.col("v")
    members = [high, 7, high, None]
    if dtype.bit_width < 64:
        members += [high + 1, low - 1]
    assert pa.table(q.filter(x.is_in(members)).collect())[0].to_pylist() == [high, 7] * 11
    bound = qe.lit_uint64(high) if dtype == pa.uint64() else high
    assert pa.table(q.filter(~(x > bound)).collect())[0].to_pylist() == [low, high, 1, 7, 0] * 11


def test_checked_boolean_arms_remain_eager(session):
    session.register("t", pa.table({"x": [1, None, 3], "y": [0, 2, 4]}))
    for where in ["x IN (1,3) OR y % 0 = 1", "NOT (x IS NULL AND y % 0 = 1)",
                  "y IS NOT NULL OR CAST(y + 300 AS TINYINT) = 1"]:
        with pytest.raises(ValueError, match="invalid modulo|overflow|out of range"):
            session.sql(f"SELECT x FROM t WHERE {where}").collect()


@pytest.mark.parametrize("values,expected", [
    ([], None), ([None], None), ([None, 7], 0), ([2**63 - 1, 7, 2], -2**63 + 1),
])
def test_conditional_sum_counts_else_zero(session, values, expected):
    session.register("t", pa.table({
        "k": pa.array([None, 1, None, 2], pa.int32()).slice(1, len(values)),
        "v": pa.array([0] * 5 + values, pa.int64()).slice(5),
    }))
    result = pa.table(session.sql("SELECT SUM(CASE WHEN k < 3 THEN v ELSE 0 END) FROM t").collect())
    assert result[0].to_pylist() == [expected]


def test_conditional_sum_nullable_word_and_tail(session):
    source = session.from_arrow(pa.record_batch({
        "x": pa.array([5] + [None, 1, 2, 3, 4] * 13, pa.int32()).slice(1),
        "v": pa.array([0] * 3 + [100, None, -3, 7, 10] * 13, pa.int64()).slice(3),
    }))
    x = qe.col("x")
    amount = qe.if_else((x < 3) | x.is_in([4]), qe.col("v"), 0)
    assert pa.table(source.select(amount.sum()).collect())[0].to_pylist() == [91]


@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()])
def test_float_reductions_preserve_order_and_ties(session, dtype):
    values = [None, -0., 0., 2.0**60, 1., -(2.0**60), 3., math.nan]
    session.register("t", pa.table({"i": range(8), "v": pa.array([9.] + values, dtype).slice(1)}))
    sql = "SELECT SUM(v), AVG(v), MIN(v), MAX(v), COUNT(v) FROM t"
    out = pa.table(session.sql(sql + " WHERE i < 7").collect())
    assert [c[0].as_py() for c in out.columns] == [3., 0.5, -(2.0**60), 2.0**60, 6]
    out = pa.table(session.sql(sql + " WHERE i < 3 OR i = 7").collect())
    assert all(math.isnan(out[i][0].as_py()) for i in (0, 1, 3))
    assert math.copysign(1., out[2][0].as_py()) == -1.
    out = pa.table(session.sql(sql + " WHERE i = 0").collect())
    assert [c[0].as_py() for c in out.columns] == [None, None, None, None, 0]


@pytest.mark.parametrize("dtype", [pa.int64(), pa.uint64()])
def test_masked_average_keeps_high_bits(session, dtype):
    high = (1 << (63 if dtype == pa.int64() else 64)) - 1
    values = [high, None, high, 0, 0]
    session.register("t", pa.table({
        "v": pa.array([0] * 3 + values, dtype).slice(3),
        "k": [1, 1, 1, 0, 1],
    }))
    result = pa.table(session.sql("SELECT MAX(v), MIN(v), AVG(v), COUNT(v) FROM t WHERE k > 0").collect())
    assert [c[0].as_py() for c in result.columns] == [high, 0, float(2 * high) / 3, 3]


def test_filtered_collect_fixed_width_columns_across_batches(session):
    table = pa.table({
        "b": pa.array([0, 255, None, 8, 1, 0, 2] * 10, pa.uint8()),
        "d": pa.array([0, -3, 2, None, 8, 1, 7] * 10, pa.decimal128(20, 0)),
        "f": pa.array([1., -2., 3., 4., 5., 6., 7.] * 10, pa.float64()),
        "x": pa.array([1, None, 3, 4, 5, 6, 7] * 10, pa.int16()),
        "y": pa.array([11, 12, 13, 14, 15, 16, 17] * 10, pa.uint32()),
        "z": pa.array([True, False, None, True, False, True, None] * 10),
    })
    session.register("t", pa.concat_tables([table.slice(1, 3), table.slice(3, 66)]))
    rows = pa.table(session.sql("SELECT * FROM t WHERE y > 11").collect())
    assert rows.schema == table.schema
    assert rows.equals(table.take([i for i in [1, 2, 3, *range(3, 69)] if i % 7]))


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                    reason="requires the optional Parquet component")
def test_checked_triple_product_sum(session, tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "products.parquet"
    big = 10**17
    pq.write_table(pa.table({
        "a": pa.array([2, -3, big, big, -big, big, None], pa.decimal128(18, 0)),
        "b": pa.array([1, 2, 1, 0, 0, big, big], pa.decimal128(18, 0)),
        "c": pa.array([3, -2, big, big, big, big, big], pa.decimal128(18, 0)),
        "k": pa.array(range(7), pa.int32()),
    }), path, store_decimal_as_integer=True)
    session.register("t", path)
    sql = "SELECT SUM(a * (1 - b) * (1 + c)) FROM t"
    for where, expected in [("k <> 5", -3), ("k < 4", big * (big + 1) - 3),
                            ("k > 5", None), ("k < 0", None)]:
        got = pa.table(session.sql(f"{sql} WHERE {where}").collect())
        assert got[0][0].as_py() == (None if expected is None else Decimal(expected))
    reverse = "SELECT SUM((c + 1) * ((b - 1) * a)) FROM t WHERE k <> 5"
    assert pa.table(session.sql(reverse).collect())[0][0].as_py() == Decimal(3)
    for where in ["", " WHERE k = 5"]:
        with pytest.raises(ValueError, match="decimal arithmetic overflow"):
            session.sql(sql + where).collect()
