# SPDX-License-Identifier: MIT
"""Scalar reductions on sliced Arrow columns and filtered batches."""
import math

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as s:
        yield s


@pytest.mark.parametrize("dtype", [
    pa.int8(), pa.int16(), pa.int32(), pa.int64(),
    pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64(),
], ids=str)
@pytest.mark.parametrize("filtered", [False, True])
def test_sliced_integer_reductions(session, dtype, filtered):
    unsigned = pa.types.is_unsigned_integer(dtype)
    high = (1 << (dtype.bit_width if unsigned else dtype.bit_width - 1)) - 1
    low = 0 if unsigned else -high - 1
    # The positive partial can overflow before the negative values cancel it.
    values = [high] * 17 + [low] * 17 + [7]
    if filtered:
        values[6] = None
    batch = pa.record_batch({
        "x": pa.array([0] * 3 + values + [0], dtype),
        "keep": [True] * 3 + [False] + [True] * 34 + [False],
    }).slice(3, len(values))
    query = session.from_arrow(batch)
    if filtered:
        query = query.filter(qe.col("keep"))
        values = values[1:]
    x = qe.col("x")
    present = [v for v in values if v is not None]
    total = sum(present)
    if (0 if unsigned else -(1 << 63)) <= total < 1 << (64 if unsigned else 63):
        assert pa.table(query.select(x.sum()).collect())[0][0].as_py() == total
    else:
        with pytest.raises(ValueError, match="does not fit into 64 bits"):
            query.select(x.sum()).collect()
    result = pa.table(query.select(x.avg(), x.max(), x.min(), x.count(), qe.count_rows()).collect())
    assert [col[0].as_py() for col in result.columns] == [
        float(total) / len(present), high, low, len(present), len(values)
    ]


@pytest.mark.parametrize("value", [-(1 << 63), (1 << 63) - 1, -1, 1 << 32])
def test_average_of_a_total_beyond_64_bits(session, value):
    session.register("t", pa.table({"x": pa.array([value] * 19, pa.int64())}))
    assert pa.table(session.sql("SELECT AVG(x) AS a FROM t").collect())["a"][0].as_py() == float(value)


def test_shifted_sum_does_not_change_average_or_mix_extrema(session):
    session.register("t", pa.table({
        "x": pa.array([-7] * 16 + [3], pa.int16()),
        "y": pa.array([9] * 16 + [-42], pa.int16()),
    }))
    result = pa.table(session.sql("SELECT SUM(x + 1), AVG(x), MIN(x), MAX(y) FROM t").collect())
    assert [c[0].as_py() for c in result.columns] == [-92, -109 / 17, -7, 9]


@pytest.mark.parametrize("dtype", [pa.int16(), pa.int32(), pa.int64(), pa.uint64()], ids=str)
@pytest.mark.parametrize("length", [1, 7, 8, 15, 16, 17, 31, 32, 33])
def test_unaligned_values_and_vector_tails(session, dtype, length):
    # The last value is the only maximum. The first byte of storage is padding.
    values = pa.array([3] * (length - 1) + [20], dtype)
    data = pa.py_buffer(b"\xff" + values.buffers()[1].to_pybytes()).slice(1)
    x = pa.Array.from_buffers(dtype, length, [None, data])
    q = session.from_arrow(pa.record_batch({"x": x}))
    col = qe.col("x")
    result = pa.table(q.select(col.max(), col.sum(), col.avg()).collect())
    assert [c[0].as_py() for c in result.columns] == [20, 3 * length + 17, (3 * length + 17) / length]


def test_count_excludes_valid_bits_past_slice(session):
    values = pa.array([1] * 3 + [None] + [1] * 63 + [None, 1] + [1] * 3, pa.int64())
    q = session.from_arrow(pa.record_batch({"x": values.slice(3, 66)}))
    result = pa.table(q.select(qe.col("x").count(), qe.count_rows()).collect())
    assert [c[0].as_py() for c in result.columns] == [64, 66]


@pytest.mark.parametrize("dtype", [pa.date32(), pa.timestamp("us", tz="UTC")], ids=str)
def test_temporal_extrema_across_batches(session, dtype):
    batches = [
        pa.record_batch({"v": pa.array([501] + [4] * 8 + [-17] + [1] * 8 + [-502], dtype).slice(1, 17)}),
        pa.record_batch({"v": pa.array([None, 83, 2, None], dtype)}),
    ]
    x = qe.col("v")
    query = session.from_arrow(pa.Table.from_batches(batches))
    result = pa.table(query.select(x.min(), x.max()).collect())
    assert result[0].combine_chunks().equals(pa.array([-17], dtype))
    assert result[1].combine_chunks().equals(pa.array([83], dtype))


@pytest.mark.parametrize("values", [[], [None] * 9])
def test_empty_and_null_reductions(session, values):
    x = qe.col("v")
    q = session.from_arrow(pa.record_batch({"v": pa.array(values, pa.int16())}))
    result = pa.table(q.select(x.min(), x.max(), x.sum(), x.avg(), x.count(), qe.count_rows()).collect())
    assert [c.to_pylist() for c in result.columns] == [[None]] * 4 + [[0], [len(values)]]


@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()], ids=str)
def test_floating_extrema_keep_first_zero_and_order_nan_last(session, dtype):
    x = qe.col("v")
    q = session.from_arrow(pa.record_batch({"v": pa.array([-0.0, 0.0, math.nan], dtype)}))
    result = pa.table(q.select(x.min(), x.max(), x.avg(), x.sum()).collect())
    minimum = result[0][0].as_py()
    assert minimum == 0 and math.copysign(1, minimum) == -1
    assert all(math.isnan(c[0].as_py()) for c in result.columns[1:])


def test_sparse_equality_and_dense_range_preserve_positions(session):
    values = [0] * 69
    values[33], values[65], values[68] = 7, None, 7
    batch = pa.record_batch({
        "id": pa.array([7] * 3 + values, pa.int64()),
        "i": pa.array([-1] * 3 + list(range(69)), pa.int32()),
    }).slice(3)
    q = session.from_arrow(batch)
    assert pa.table(q.filter(qe.col("id") == 7).collect())["i"].to_pylist() == [33, 68]
    dense = q.filter(qe.col("i") < 67)
    assert pa.table(dense.collect())["i"].to_pylist() == list(range(67))
    assert pa.table(dense.select(qe.col("id").count()).collect())[0].to_pylist() == [66]
