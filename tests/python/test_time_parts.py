"""hour, minute and second of times of day, and finer parts of times and timestamps."""
import random

import pyarrow as pa
import pytest

import quixote as qx

UNITS = {"s": pa.time32("s"), "ms": pa.time32("ms"), "us": pa.time64("us"), "ns": pa.time64("ns")}
TICKS = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}
PARTS = {"hour": lambda s: s // 3600, "minute": lambda s: s // 60 % 60, "second": lambda s: s % 60}


@pytest.fixture
def session():
    return qx.Session()


def column(unit, values):
    storage = pa.int32() if unit in ("s", "ms") else pa.int64()
    return pa.array(values, storage).cast(UNITS[unit])


def ticks(unit, count, nulls):
    """The first and last ticks of a day, of an hour and of a minute, and others."""
    per, rng = TICKS[unit], random.Random(unit)
    edges = [t for s in (0, 1, 59, 60, 3599, 3600, 43200, 86399) for t in (s * per, (s + 1) * per - 1)]
    values = edges + [rng.randrange(86400 * per) for _ in range(count - len(edges))]
    return [None if nulls and rng.random() < 0.2 else v for v in values]


@pytest.mark.parametrize("nulls", [False, True], ids=["full", "nulls"])
@pytest.mark.parametrize("unit", UNITS)
def test_parts_of_a_column(session, unit, nulls):
    values = ticks(unit, 700, nulls)
    # A slice begins inside a byte of the validity bitmap.
    data = pa.table({"t": column(unit, [0, *values]).slice(1), "n": range(len(values))})
    session.register("times", data)

    def parts(rows):
        return {name: [None if v is None else of(v // TICKS[unit]) for v in rows] for name, of in PARTS.items()}

    everything = session.sql("SELECT hour(t) AS hour, minute(t) AS minute, second(t) AS second FROM times").to_arrow()
    assert everything.to_pydict() == parts(values)
    assert [f.type for f in everything.schema] == [pa.int32()] * 3
    some = session.sql(
        "SELECT extract(hour FROM t) AS hour, date_part('minutes', t) AS minute, extract(second FROM t) AS second "
        "FROM times WHERE n % 3 = 1").to_arrow()
    assert some.to_pydict() == parts(values[1::3])
    t = qx.col("t")
    parts_of_t = [t.hour().alias("hour"), t.minute().alias("minute"), t.second().alias("second")]
    built = session.from_arrow(data).select(*parts_of_t).to_arrow()
    assert built.to_pydict() == parts(values)


def test_a_part_as_a_key_and_in_a_condition(session):
    session.register("times", pa.table({"t": column("us", [h * 3_600_000_000 + 1 for h in (9, 17, 9, 23, 9)])}))
    rows = session.sql("SELECT hour(t) AS h, count(*) AS n FROM times WHERE hour(t) < 20 GROUP BY h ORDER BY h").to_arrow()
    assert rows.to_pydict() == {"h": [9, 17], "n": [3, 1]}


def test_constants(session):
    row = session.sql("SELECT hour(TIME '13:45:07.5') AS h, minute(TIME '13:45:07.5') AS m, "
                      "second(TIME '13:45:07.5') AS s, hour(NULL::TIME) AS n").to_arrow()
    assert row.to_pydict() == {"h": [13], "m": [45], "s": [7], "n": [None]}


def test_a_time_has_no_day(session):
    with pytest.raises(TypeError, match="day requires a date"):
        session.sql("SELECT extract(day FROM TIME '13:45:07')").to_arrow()


@pytest.mark.parametrize("nulls", [False, True], ids=["full", "nulls"])
@pytest.mark.parametrize("kind", [*UNITS.values(), *(pa.timestamp(unit) for unit in TICKS), pa.timestamp("us", "UTC")], ids=str)
def test_milliseconds_and_microseconds_count_the_seconds(session, kind, nulls):
    per = TICKS[kind.unit]
    values = ticks(kind.unit, 700, nulls)
    if pa.types.is_timestamp(kind):
        values += [None if v is None else -v for v in values]  # before 1970
    storage = pa.int32() if pa.types.is_time32(kind) else pa.int64()
    data = pa.table({"t": pa.array([0, *values], storage).cast(kind).slice(1), "n": range(len(values))})
    session.register("times", data)

    def parts(rows, in_a_second):
        return [None if v is None else v * in_a_second // per % (60 * in_a_second) for v in rows]

    everything = session.sql("SELECT millisecond(t) AS ms, microsecond(t) AS us FROM times").to_arrow()
    assert everything.to_pydict() == {"ms": parts(values, 1000), "us": parts(values, 1_000_000)}
    assert [f.type for f in everything.schema] == [pa.int64()] * 2
    some = session.sql("SELECT extract(milliseconds FROM t) AS ms, date_part('microseconds', t) AS us "
                       "FROM times WHERE n % 3 = 1").to_arrow()
    assert some.to_pydict() == {"ms": parts(values[1::3], 1000), "us": parts(values[1::3], 1_000_000)}


def test_finer_parts_of_constants(session):
    row = session.sql("SELECT millisecond(TIMESTAMP '1969-12-31 23:59:12.345678') AS ms, "
                      "microsecond('2024-01-10 13:45:12.345678') AS us, second(TIME '00:00:12.9') AS s, "
                      "extract(microsecond FROM NULL::TIMESTAMP) AS n").to_arrow()
    assert row.to_pydict() == {"ms": [12345], "us": [12345678], "s": [12], "n": [None]}
    with pytest.raises(TypeError, match="millisecond requires a TIMESTAMP or TIME"):
        session.sql("SELECT millisecond(DATE '2024-01-10')")
