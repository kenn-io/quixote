"""Result.rows() and Stream.rows(): tuples of Python values without PyArrow, which here says what the values should be."""
import _thread
import datetime as dt
from decimal import Decimal as D
import math
import signal
import subprocess
import sys
import threading

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TEXTS, BYTES = ["skip", None, "", "ä€😀", "a text of more than twelve bytes"], [b"skip", None, b"", b"\xff\x00", b"more than twelve bytes"]
# Around the hour that Berlin has twice, and in New York's summer.
INSTANTS = [0, None, -1, 1698537600, 1698541199, 1698541200, 1720000000]


def ticks(kind, values):
    return pa.array(values, pa.int32() if kind.bit_width == 32 else pa.int64()).cast(kind)


def columns():
    """Columns with a NULL. The test cuts off the first value of each, so that none begins at the start of its buffers."""
    for bits in (8, 16, 32, 64):
        yield pa.array([0, 2 ** (bits - 1) - 1, None, -(2 ** (bits - 1)), 7], f"int{bits}")
        yield pa.array([0, 2**bits - 1, None, 0, 7], f"uint{bits}")
    yield pa.array([True, None, False, True, False, True, True, False, None, True])
    yield pa.array([0, None, -0.0, math.nan, 2**-149, 0.1], pa.float32())
    yield pa.array([0, None, -0.0, math.inf, 5e-324, 0.1])
    yield pa.array([D(0), None, D("-3.10"), D("0.00"), D("9999999.99")], pa.decimal128(9, 2))
    yield pa.array([D(0), None, D(10**38 - 1), D(-(10**38) + 1)], pa.decimal128(38, 0))
    yield pa.array([D(0), None, D("1e-20"), D("0"), D("-0.5")], pa.decimal128(38, 20))
    for kind, values in ((pa.string(), TEXTS), (pa.large_string(), TEXTS), (pa.string_view(), TEXTS), (pa.binary(), BYTES), (pa.large_binary(), BYTES)):
        yield pa.array(values, kind)
    yield pa.array(["b", "b", None, "a", "b"]).dictionary_encode()
    yield ticks(pa.date32(), [0, -719162, None, 2932896, -1, 11016])
    yield ticks(pa.date64(), [0, -719162 * 86_400_000, None, 2932896 * 86_400_000, -86_400_000])
    for unit, second in (("s", 1), ("ms", 10**3), ("us", 10**6), ("ns", 10**9)):
        time = pa.time32(unit) if second < 10**6 else pa.time64(unit)
        yield ticks(time, [0, 86399 * second, None, 0, 3723 * second + second // 1000])
        yield ticks(pa.duration(unit), [0, 86400 * second, None, -1000, 90061 * second + second // 1000, -second])
        for zone in (None, "UTC", "+05:30", "-08:00", "+00:00", "Europe/Berlin", "America/New_York"):
            yield ticks(pa.timestamp(unit, zone), [None if at is None else at * second for at in INSTANTS])
    yield ticks(pa.timestamp("s"), [0, -62135596800, 253402300799])  # The first and the last second that Python has.
    yield ticks(pa.timestamp("ns"), [0, -(2**63) + 808, 2**63 - 808])  # And of 64 bits, in whole microseconds.
    yield ticks(pa.duration("us"), [0, -(2**63), 2**63 - 1])
    yield pa.array([[0], [1, None, 3], None, [], [4]], pa.list_(pa.int64()))
    yield pa.array([["a"], ["b", None], None, []], pa.large_list(pa.string()))
    yield pa.array([[1, 2], [3, None], None], pa.list_(pa.int16(), 2))
    yield pa.array([{"a": 0, "b": "x"}, {"a": 1, "b": None}, None, {"a": None, "b": "y"}], pa.struct([("a", pa.int8()), ("b", pa.string())]))
    yield pa.array([[("a", 1)], [("b", 2), ("b", None)], None, []], pa.map_(pa.string(), pa.int32()))
    inner = pa.struct([("when", pa.timestamp("us", "UTC")), ("sums", pa.list_(pa.decimal128(5, 2))), ("more", pa.map_(pa.int8(), pa.list_(pa.bool_())))])
    row = {"when": dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc), "sums": [D("1.50"), None], "more": [(1, [True, None]), (2, None)]}
    yield pa.array([[row], [None, row, {"when": None, "sums": [], "more": []}], None, [row, row]], pa.list_(inner))


def plain(value):
    """A value with its type and all that `==` leaves out: -0.0, NaN, the digits of a Decimal, the local time in a zone."""
    # Where pandas is there, PyArrow gives its objects for nanoseconds.
    for name in ("to_pydatetime", "to_pytimedelta"):
        value = getattr(value, name, lambda: value)()
    if isinstance(value, dt.datetime) and value.tzinfo:
        return dt.datetime, value.replace(tzinfo=None), value.fold, value.utcoffset(), value.tzname()
    if isinstance(value, (list, tuple)):
        return type(value), [plain(v) for v in value]
    if isinstance(value, dict):
        return dict, [(k, plain(v)) for k, v in value.items()]
    return type(value), repr(value)


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session
        assert runtime.stats()["active_reserved_bytes"] == 0
    assert runtime.stats()["working_live_bytes"] == 0


def test_the_values_of_each_type_are_those_of_pyarrow(session, subtests):
    for column in columns():
        with subtests.test(kind=str(column.type)):
            table = pa.Table.from_batches([pa.record_batch({"v": column.slice(1)}), pa.record_batch({"v": column})])
            result = session.from_arrow(table).collect()
            expected = [(plain(value),) for value in result.to_arrow()["v"].to_pylist()]
            assert len(expected) == 2 * len(column) - 1
            assert [(plain(value),) for value, in result.rows()] == expected
            with session.from_arrow(table).stream() as stream:
                assert [(plain(value),) for value, in stream.rows()] == expected


def test_rows_of_sql(session):
    result = session.sql("""SELECT * FROM (VALUES
        (1, 'a', 1.50, DATE '2026-12-30', TIMESTAMP '2026-01-02 03:04:05.000006', TIME '23:59:59', INTERVAL '36' HOUR, [1, NULL], {'x': 1, 'y': 'z'}, true),
        (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)) ORDER BY 1""").collect()
    first = (1, "a", D("1.50"), dt.date(2026, 12, 30), dt.datetime(2026, 1, 2, 3, 4, 5, 6), dt.time(23, 59, 59), dt.timedelta(hours=36), [1, None], {"x": 1, "y": "z"}, True)
    assert result.rows() == result.rows() == [first, (None,) * 10]
    assert str(result.rows()[0][2]) == "1.50"


def test_results_of_any_shape(session):
    assert session.sql("SELECT 1 AS x, 2 AS x").collect().rows() == [(1, 2)]
    empty = session.sql("SELECT DATE '2026-01-01' AS d WHERE false")
    assert empty.collect().rows() == [] and list(empty.stream().rows()) == []
    table = pa.table({"v": list(range(10))})
    with pytest.raises(StopIteration):
        next(session.from_arrow(table.slice(0, 0)).stream().rows())
    # Some batches have no row, also the first one.
    batches = [pa.record_batch({"v": part}) for part in (pa.array([], pa.int64()), [1, 2], pa.array([], pa.int64()), [3])]
    assert list(session.from_arrow(pa.Table.from_batches(batches)).stream().rows()) == [(1,), (2,), (3,)]
    none = pa.Table.from_batches([pa.RecordBatch.from_struct_array(pa.array([{}, {}, {}], pa.struct([])))])
    assert none.num_rows == 3 and session.from_arrow(none).collect().rows() == [(), (), ()]


@pytest.mark.parametrize("kind, value, shown", [
    (pa.timestamp("ns"), 1_500, "1970-01-01 00:00:00.0000015"), (pa.timestamp("ns", "UTC"), -1, "1969-12-31 23:59:59.999999999"),
    (pa.time64("ns"), 1, "00:00:00.000000001"), (pa.duration("ns"), 1_001, "00:00:00.000001001")])
def test_nanoseconds_are_an_error(session, kind, value, shown):
    for column in (ticks(kind, [1000, value]), pa.array([[1000], [value]], pa.list_(pa.int64())).cast(pa.list_(kind))):
        result = session.from_arrow(pa.table({"at": column})).collect()
        with pytest.raises(ValueError, match="nanoseconds: cast the column to microseconds, or use to_arrow") as error:
            result.rows()
        assert "'at'" in str(error.value) and (shown in str(error.value))
    micros = session.from_arrow(pa.table({"at": ticks(kind, [1000, value])})).select(qe.col("at").cast(getattr(qe.Type, {"Time64": "time", "Timest": "timestamp", "Durati": "duration"}[type(kind).__name__[:6]])("us")))
    assert len(micros.collect().rows()) == 2


@pytest.mark.parametrize("kind, value, why", [
    (pa.date32(), 2932897, "has the value 10000-01-01, but Python's datetime has only the years 1 to 9999"),
    (pa.date32(), -719163, "years 1 to 9999"), (pa.date64(), 2**62, "years 1 to 9999"), (pa.timestamp("s"), 253402300800, "years 1 to 9999"),
    (pa.timestamp("s"), -(2**63), "years 1 to 9999"), (pa.timestamp("us", "+05:30"), 253402300799 * 10**6, "years 1 to 9999"),
    (pa.duration("s"), 2**62, "timedelta has at most 999,999,999 days"), (pa.time32("s"), 86400, "the time of a day"), (pa.time64("us"), -1, "the time of a day"),
    (pa.timestamp("us", "Nowhere/Land"), 0, "'Nowhere/Land', which Python does not know")])
def test_values_that_python_does_not_have(session, kind, value, why):
    result = session.from_arrow(pa.table({"at": ticks(kind, [value])})).collect()
    with pytest.raises(ValueError, match="column 'at' has") as error:
        result.rows()
    assert why in str(error.value)


def test_a_zone_that_python_does_not_know_matters_only_for_a_time(session):
    kind = pa.timestamp("us", "Nowhere/Land")
    table = pa.table({"at": ticks(kind, [None, None]), "list": pa.array([[], None], pa.list_(kind)), "struct": pa.array([None, {"at": None}], pa.struct([("at", kind)]))})
    assert session.from_arrow(table).collect().rows() == [(None, [], None), (None, None, {"at": None})]


def reader(batches, kind=pa.int64()):
    return pa.RecordBatchReader.from_batches(pa.schema([("v", kind)]), batches)


def test_a_stream_keeps_only_the_batch_it_is_at():
    size = 1024
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        table = pa.Table.from_batches([pa.record_batch({"v": range(first, first + size)}) for first in range(0, 5 * size, size)])
        with session.from_arrow(table).select(qe.col("v") + 1).stream() as stream:
            held = []
            for at, (value,) in enumerate(stream.rows()):
                assert value == at + 1
                if at % size == size // 2:
                    held.append(runtime.stats()["held_bytes"])
        assert len(held) == 5 and 8 * size <= min(held) and max(held) < 2 * 8 * size, held
        assert runtime.stats()["held_bytes"] == 0


def test_a_stream_ends_at_an_error(session):
    first_read = threading.Event()  # A query that fails does not deliver what it has read before.

    def batches():
        yield pa.record_batch({"v": [1, 2]})
        assert first_read.wait(30)
        raise ValueError("no more")
    with session.from_arrow(reader(batches())).stream() as stream:
        rows = stream.rows()
        assert next(rows) == (1,) and next(rows) == (2,)
        first_read.set()
        with pytest.raises(ValueError, match="no more"):
            next(rows)
        with pytest.raises(ValueError, match="closed"):
            next(rows)
    # One in the values comes at the row that has it, and closes the stream as well.
    whole, bad = (pa.record_batch({"v": ticks(pa.timestamp("ns"), ticks_)}) for ticks_ in ([1000, 2000], [3000, 1]))
    stream = session.from_arrow(reader(iter([whole, bad, whole]), whole.schema.field("v").type)).stream()
    rows, seen = stream.rows(), []
    with pytest.raises(ValueError, match="nanoseconds"):
        for at, in rows:
            seen.append(at.microsecond)
    assert seen == [1, 2, 3]
    with pytest.raises(ValueError, match="closed"):
        stream.schema


def wait_for_a_reader(stream):
    """Returns once the main thread waits for the next batch. Until then a stream says what its schema is."""
    while True:
        try:
            stream.schema
        except ValueError as error:
            return str(error)


def test_ctrl_c_in_the_middle_of_a_stream(session):
    first_read, taken = threading.Event(), threading.Event()

    def batches():
        yield pa.record_batch({"v": [1]})
        assert first_read.wait(30)
        wait_for_a_reader(stream)
        _thread.interrupt_main()
        assert taken.wait(30)  # No row comes before. The stream waits for this batch when it closes.
        yield pa.record_batch({"v": [2]})

    def interrupt(*_):
        taken.set()
        raise KeyboardInterrupt
    stream = session.from_arrow(reader(batches())).stream()
    rows = stream.rows()
    assert next(rows) == (1,)
    # Ctrl+C does nothing in a program that a script has started in the background, unless it has a handler.
    before = signal.signal(signal.SIGINT, interrupt)
    try:
        first_read.set()
        with pytest.raises(KeyboardInterrupt):
            next(rows)
    finally:
        signal.signal(signal.SIGINT, before)
    with pytest.raises(ValueError, match="closed"):
        next(rows)


def test_a_stream_is_read_in_one_place(session):
    errors, begun = [], threading.Event()

    def batches():
        assert begun.wait(30)
        errors.append(wait_for_a_reader(stream))
        try:
            errors.append(f"a second reader got {next(rows)}")
        except ValueError as error:
            errors.append(str(error))
        yield pa.record_batch({"v": [1]})
    stream = session.from_arrow(reader(batches())).stream()
    rows = stream.rows()
    begun.set()
    assert iter(rows) is rows and list(rows) == [(1,)] and list(rows) == []
    assert errors == ["stream is already in use"] * 2
    stream.close()
    with pytest.raises(ValueError, match="closed"):
        stream.rows()


def test_only_the_modules_that_the_values_need_are_loaded():
    code = """
import sys
import quixote as qe
def loaded(sql):
    before = set(sys.modules)
    rows = qe.sql(sql).collect().rows() + list(qe.sql(sql).stream().rows())
    return set(sys.modules) - before
assert not {"datetime", "decimal", "zoneinfo", "pyarrow"} & set(sys.modules)
assert loaded("SELECT 1, 'a', 1.5::DOUBLE, true, [1], {'x': 1}, NULL, DATE '2026-01-01' IS NULL") == set()
assert loaded("SELECT DATE '2026-01-01' WHERE false") == set()
assert "datetime" in loaded("SELECT DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 00:00:00+00'")
assert not {"decimal", "zoneinfo"} & set(sys.modules)
assert "decimal" in loaded("SELECT 1.5")
assert not {"zoneinfo", "pyarrow"} & set(sys.modules)
"""
    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)
