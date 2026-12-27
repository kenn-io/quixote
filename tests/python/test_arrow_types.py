"""Each Arrow type on its way into the engine and out again, and constants of Python that take the type of a column."""
import datetime as dt
from decimal import Decimal as D
import math

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

DAY = 86_400_000
TEXTS, BYTES = ["skip", None, "", "ä€😀", "a text of more than twelve bytes"], [b"skip", None, b"", b"\xff\x00", b"more than twelve bytes"]


def ticks(kind, *values):
    """Dates and times from their numbers: PyArrow does not make objects of Python from each of them."""
    return pa.array(values, pa.int32() if kind.bit_width == 32 else pa.int64()).cast(kind)


def columns():
    """The name of the engine's type, and a column with a NULL whose first value is cut off."""
    for bits in (8, 16, 32, 64):
        yield f"int{bits}", pa.array([0, 2 ** (bits - 1) - 1, None, -(2 ** (bits - 1)), 7], f"int{bits}")
        yield f"uint{bits}", pa.array([0, 2**bits - 1, None, 0, 7], f"uint{bits}")
    yield "boolean", pa.array([True, None, False, True, False])
    yield "float32", pa.array([0, None, -0.0, math.nan, 2**-149], pa.float32())
    yield "float64", pa.array([0, None, -0.0, math.inf, 5e-324])
    yield "decimal128(9, 2)", pa.array([D(0), None, D("-3.10"), D("9999999.99")], pa.decimal128(9, 2))
    yield "decimal128(38, 0)", pa.array([D(0), None, D(10**38 - 1), D(-1)], pa.decimal128(38, 0))
    for name, kind, values in (("utf8", pa.string(), TEXTS), ("large_utf8", pa.large_string(), TEXTS), ("binary", pa.binary(), BYTES), ("large_binary", pa.large_binary(), BYTES)):
        yield name, pa.array(values, kind)
    for name, kind in (("date32", pa.date32()), ("date64", pa.date64()), ("time32(s)", pa.time32("s")), ("time32(ms)", pa.time32("ms")), ("time64(us)", pa.time64("us")), ("time64(ns)", pa.time64("ns"))):
        yield name, ticks(kind, 30, None, 0, 86399)
    for unit in ("s", "ms", "us", "ns"):
        for zone in (None, "UTC", "Asia/Tokyo"):
            yield f"timestamp({unit}{', ' + zone if zone else ''})", ticks(pa.timestamp(unit, zone), 30, None, -1, 2**33)


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session
    assert runtime.stats()["working_live_bytes"] == 0


def test_each_type_comes_back_in_the_same_buffers(session, subtests):
    for name, column in columns():
        with subtests.test(name=name):
            batch = pa.record_batch({"v": column.slice(1)})
            query = session.from_arrow(batch)
            assert repr(query.schema.fields[0].type) == name
            for table in (pa.table(query.collect()), pa.table(query.stream())):
                assert table.schema == batch.schema and repr(table["v"].to_pylist()) == repr(batch["v"].to_pylist())
                assert [b.address for b in table["v"].chunk(0).buffers()[1:]] == [b.address for b in column.buffers()[1:]]
            none = pa.table(session.from_arrow(batch.slice(2, 0)).collect())
            assert none.schema == batch.schema and none.num_rows == 0


def test_other_layouts_become_types_of_the_engine(session, subtests):
    index = pa.array([1, None, 0], pa.int8())
    layouts = [
        (pa.array(TEXTS, pa.string_view()), pa.string()), (pa.array(BYTES, pa.binary_view()), pa.binary()), (pa.array([b"abc", None, b"xyz"], pa.binary(3)), pa.binary()),
        # The smallest numbers of 16 bits are below the first with all digits.
        (pa.array([1.5, None, -2.0, 2**-24, -(2**-24), 2**-14, 65504.0], pa.float16()), pa.float32()),
        (pa.array(TEXTS).dictionary_encode(), pa.string()), (pa.DictionaryArray.from_arrays(index, pa.array([7, None], pa.int64())), pa.int64()),
        (pa.DictionaryArray.from_arrays(index, pa.array([D("1.25"), D("-3.50")], pa.decimal128(5, 2))), pa.decimal128(5, 2)),
        (pa.DictionaryArray.from_arrays(index, pa.array([b"", b"\xff"], pa.large_binary())), pa.large_binary())]
    for column, kind in layouts:
        with subtests.test(kind=str(column.type)):
            for part in (column, column.slice(1)):
                assert pa.table(session.from_arrow(pa.record_batch({"v": part})).collect())["v"].combine_chunks().equals(part.cast(kind))
    # A field without NULLs, whose dictionary has one.
    column = pa.DictionaryArray.from_arrays(pa.array([0, 1]), pa.array(["a", None]))
    batch = pa.RecordBatch.from_arrays([column], schema=pa.schema([pa.field("v", column.type, nullable=False)]))
    assert pa.table(session.from_arrow(batch).collect())["v"].to_pylist() == ["a", None]


def test_types_that_the_engine_does_not_have(session):
    index = pa.array([0, 0])
    for column, message in [
        (pa.array([None], pa.decimal128(2, -2)), "decimal scale"),
        *((pa.DictionaryArray.from_arrays(index, values), "nested, null or dictionary-encoded dictionary values") for values in (
            pa.array([[1]]), pa.array([{"a": 1}]), pa.array([None], pa.null()), pa.DictionaryArray.from_arrays(index, pa.array(["a"]))))]:
        with pytest.raises(NotImplementedError, match=message):
            session.from_arrow(pa.record_batch({"v": column}))


def test_a_default_takes_the_type_of_the_column(session, subtests):
    for kind, values, default, stored in [
        (pa.string(), ["é", None, "x"], "none", "none"), (pa.large_string(), ["é", None, "x"], "none", "none"), (pa.large_binary(), [b"\xff", None, b"x"], b"\x00none", b"\x00none"),
        (pa.date64(), [-1, None, DAY + 123], dt.date(1969, 12, 31), -DAY), (pa.float32(), [1.5, None, 2.5], -1, -1.0), (pa.decimal128(9, 2), [D("1.50"), None, D("2.50")], D("0.5"), D("0.50"))]:
        with subtests.test(kind=str(kind)):
            column = ticks(kind, *values) if kind == pa.date64() else pa.array(values, kind)
            v = qe.col("v")
            window = session.from_arrow(pa.table({"k": range(3), "v": column})).window(v.lag(default=default).alias("before"), v.lead(default=default).alias("after"), order_by="k").sort("k")
            before, after = pa.table(window.select("before", "after").collect()).columns
            assert before.type == after.type == kind
            if kind == pa.date64():
                before, after = before.cast(pa.int64()), after.cast(pa.int64())
            assert before.to_pylist() == [stored, *values[:2]] and after.to_pylist() == [*values[1:], stored]
