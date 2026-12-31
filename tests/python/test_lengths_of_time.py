# SPDX-License-Identifier: MIT
"""Lengths of time in Python: as `timedelta`, in Arrow and Parquet, and in expressions. What SQL answers is in
tests/sql/expressions/lengths_of_time.test."""
from datetime import date, datetime, time, timedelta
import itertools

import pytest

import quixote as qe
from quixote import col

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

UNITS = ["s", "ms", "us", "ns"]
TRIPS = pa.table({
    "k": [1, 1, 2, 2],
    "a": [datetime(2024, 1, 1, 10), None, datetime(2024, 1, 1), datetime(1969, 12, 31, 23, 59, 59)],
    "b": [datetime(2024, 1, 1, 11, 30), datetime(2024, 1, 2), datetime(2024, 1, 3), datetime(1970, 1, 1, 0, 0, 0, 500000)],
    "d": [date(2024, 1, 1), date(2024, 1, 5), date(2023, 1, 1), None]})
LENGTH = col("b") - col("a")
LENGTHS = [timedelta(minutes=90), None, timedelta(days=2), timedelta(seconds=1.5)]


@pytest.fixture
def session():
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        session.register("trips", TRIPS)
        yield session


@pytest.fixture
def trips(session):
    return session.sql("SELECT * FROM trips")


def answer(query):
    return pa.table(query.collect())


def every_length(unit):
    ends = [1, None, -5, 2**62, -(2**63), 2**63 - 1]
    kind = pa.duration(unit)
    return pa.table({"x": pa.array(ends, kind), "parts": pa.array([[1], [], None, [2, None], [3], [-4]], pa.list_(pa.field("item", kind))),
                     "s": pa.array([{"y": v} for v in ends], pa.struct([("y", kind)]))})


@pytest.mark.parametrize("unit", UNITS)
def test_arrow_and_parquet_keep_every_value(session, tmp_path, unit):
    table = every_length(unit)
    session.register("t", table)
    session.register("later", table.slice(1))
    assert answer(session.sql("SELECT * FROM t")).equals(table)
    assert answer(session.sql("SELECT * FROM later")).equals(table.slice(1))
    ours, theirs = str(tmp_path / "ours.parquet"), str(tmp_path / "theirs.parquet")
    session.sql("SELECT * FROM t").sink_parquet(ours)
    pq.write_table(table, theirs, row_group_size=2)
    assert pq.read_table(ours).equals(table)
    for path in (ours, theirs):
        assert answer(session.sql(f"SELECT * FROM '{path}'")).equals(table)
        # A constant leaves row groups out.
        assert answer(session.sql(f"SELECT x FROM '{path}' WHERE x < INTERVAL 0 DAY")).column("x").equals(table.column("x").take([2, 4]))


@pytest.mark.parametrize("unit", UNITS)
def test_a_file_with_nothing_else_keeps_the_type(session, tmp_path, unit):
    table = pa.table({"i": [1, 2, 3], "x": pa.array([1, None, -5], pa.duration(unit))})
    session.register("flat", table)
    path = tmp_path / "copy.parquet"
    session.execute(f"COPY flat TO '{path}' (FORMAT PARQUET)")
    assert pq.read_table(path).equals(table) and answer(session.sql(f"SELECT * FROM '{path}'")).equals(table)


def test_type():
    kind = qe.Type.duration("ms")
    assert (str(kind), kind.unit, kind.id) == ("duration(ms)", "ms", qe.TypeId.DURATION)
    assert kind != qe.Type.duration("us") and kind != qe.Type.timestamp("ms")
    with pytest.raises(ValueError):
        qe.Type.duration("minutes")


def test_differences(trips):
    table = answer(trips.select(LENGTH, (col("b") - col("d")).alias("into_the_day"), (col("d") - col("d")).alias("days")))
    assert table.schema.names == ["(b - a)", "into_the_day", "days"]
    assert table.schema.types == [pa.duration("us"), pa.duration("us"), pa.int64()]
    assert table.column(0).to_pylist() == LENGTHS and table.column(1).to_pylist() == [timedelta(hours=11.5), timedelta(-3), timedelta(367), None]
    assert table.column(2).to_pylist() == [0, 0, 0, None]


def test_timedelta_as_a_value(trips):
    hour = timedelta(hours=1)
    assert answer(trips.filter(LENGTH > hour).select("b")).column(0).to_pylist() == [datetime(2024, 1, 1, 11, 30), datetime(2024, 1, 3)]
    shifted = answer(trips.select((col("a") + hour).alias("after"), (col("a") - timedelta(microseconds=1)).alias("before"), (col("d") + hour).alias("on"), qe.coalesce(LENGTH, timedelta(0)).alias("filled")))
    assert shifted.to_pylist()[0] == {"after": datetime(2024, 1, 1, 11), "before": datetime(2024, 1, 1, 9, 59, 59, 999999), "on": datetime(2024, 1, 1, 1), "filled": LENGTHS[0]}
    assert shifted.column("filled").to_pylist()[1] == timedelta(0)
    assert answer(trips.filter(LENGTH.is_not_null() & (LENGTH != timedelta(minutes=90))).select("k")).column(0).to_pylist() == [2, 2]
    with pytest.raises(ValueError, match="292,000 years"):
        qe.lit(timedelta.max)


def test_calculations(trips):
    minute = timedelta(minutes=1)
    table = answer(trips.select((LENGTH * 2).alias("twice"), (LENGTH / 4).alias("quarter"), (LENGTH / minute).alias("minutes"), LENGTH.int_divide(minute).alias("whole"), (LENGTH % minute).alias("rest"), (-LENGTH).alias("turned"),
                                (-LENGTH).abs().alias("size"), LENGTH.epoch().alias("seconds"), LENGTH.day().alias("day"), LENGTH.hour().alias("hour"), LENGTH.minute().alias("minute"), LENGTH.second().alias("second")))
    assert table.to_pylist()[0] == {"twice": timedelta(hours=3), "quarter": timedelta(minutes=22.5), "minutes": 90.0, "whole": 90, "rest": timedelta(0), "turned": timedelta(minutes=-90), "size": timedelta(minutes=90),
                                    "seconds": 5400.0, "day": 0, "hour": 1, "minute": 30, "second": 0}
    assert set(table.to_pylist()[1].values()) == {None}
    assert table.to_pylist()[3]["rest"] == timedelta(seconds=1.5) and table.to_pylist()[3]["turned"] == timedelta(seconds=-1.5)


def test_reductions(trips):
    grouped = answer(trips.group_by("k").agg(LENGTH.sum(), LENGTH.avg().alias("mean"), LENGTH.min().alias("low"), LENGTH.max().alias("high"), LENGTH.median().alias("middle"), LENGTH.count().alias("n"), (LENGTH.sum() / LENGTH.count()).alias("part")).sort("k"))
    assert grouped.schema.names[1] == "sum((b - a))" and grouped.schema.types == [pa.int64(), *[pa.duration("us")] * 5, pa.int64(), pa.duration("us")]
    both = timedelta(days=2, seconds=1.5)
    assert grouped.to_pylist() == [
        {"k": 1, "sum((b - a))": LENGTHS[0], "mean": LENGTHS[0], "low": LENGTHS[0], "high": LENGTHS[0], "middle": LENGTHS[0], "n": 1, "part": LENGTHS[0]},
        {"k": 2, "sum((b - a))": both, "mean": both / 2, "low": LENGTHS[3], "high": LENGTHS[2], "middle": both / 2, "n": 2, "part": both / 2}]
    assert answer(trips.select(LENGTH.sum().alias("all"))).to_pylist() == [{"all": both + LENGTHS[0]}]
    whole = answer(trips.window(LENGTH.sum().alias("s"), LENGTH.avg().alias("m"), partition_by=["k"]))
    assert whole.column("s").to_pylist() == [LENGTHS[0]] * 2 + [both] * 2 and whole.column("m").to_pylist() == [LENGTHS[0]] * 2 + [both / 2] * 2


def test_window_join_adds_lengths_up(session):
    at = datetime(2024, 1, 1)
    asked = session.from_arrow(pa.table({"t": [at, at + timedelta(hours=1)]}))
    stops = session.from_arrow(pa.table({"t": [at, at + timedelta(minutes=1), at + timedelta(minutes=59)], "wait": pa.array([5, 7, 11], pa.duration("s"))}))
    around = answer(asked.window_join(stops, col("wait").sum().alias("s"), col("wait").avg().alias("m"), col("wait").max().alias("most"), on="t", start=timedelta(minutes=-5), end=timedelta(minutes=5)))
    assert around.schema.types[1:] == [pa.duration("s")] * 3
    assert around.column("s").to_pylist() == [timedelta(seconds=12), timedelta(seconds=11)] and around.column("m").to_pylist() == [timedelta(seconds=6), timedelta(seconds=11)]


def test_sums_of_what_no_column_has(session):
    """Differences of constants, and lengths out of a struct, a list or a function."""
    days = qe.lit(datetime(2024, 1, 3)) - qe.lit(datetime(2024, 1, 1))
    texts = qe.col("late").strptime("%Y-%m-%d") - qe.col("early").strptime("%Y-%m-%d")
    lengths = pa.array([{"x": 5}, {"x": 7}, None], pa.struct([("x", pa.duration("s"))]))
    query = session.from_arrow(pa.table({"s": lengths, "l": pa.array([[1, 2], [3], None], pa.list_(pa.duration("s"))), "late": ["2024-01-02"] * 3, "early": ["2024-01-01"] * 3}))
    table = answer(query.select(days.sum().alias("a"), texts.sum().alias("b"), qe.col("s").struct_field("x").avg().alias("c"), qe.if_else(qe.col("s").is_null(), qe.lit_null(qe.Type.duration("us")), days).sum().alias("d")))
    assert table.to_pylist() == [{"a": timedelta(days=6), "b": timedelta(days=3), "c": timedelta(seconds=6), "d": timedelta(days=4)}]
    session.register("nested", query)
    summed = answer(session.sql("SELECT sum(s.x) AS a, avg(l[1]) AS b, sum(TIMESTAMP '2024-01-03' - TIMESTAMP '2024-01-01') AS c, sum(DISTINCT l[1]) AS d FROM nested"))
    assert summed.to_pylist() == [{"a": timedelta(seconds=12), "b": timedelta(seconds=2), "c": timedelta(days=6), "d": timedelta(seconds=4)}]


def test_casts(trips):
    table = answer(trips.select(LENGTH.cast(qe.Type.duration("s")).alias("s"), LENGTH.cast(qe.Type.int64).alias("ticks"), LENGTH.cast(qe.Type.utf8).alias("text"), qe.lit(90).cast(qe.Type.duration("s")).alias("from_ticks")))
    assert table.schema.field("s").type == pa.duration("s")
    # As for timestamps, the number is that of the ticks. What a coarser unit cannot say is cut off.
    assert table.to_pylist()[3] == {"s": timedelta(seconds=1), "ticks": 1_500_000, "text": "00:00:01.5", "from_ticks": timedelta(seconds=90)}


def test_parameters(session):
    table = answer(session.sql("SELECT a + ? AS later, b - a > ? AS longer FROM trips", params=[timedelta(hours=1), timedelta(hours=1, minutes=30)]))
    assert table.to_pylist()[:2] == [{"later": datetime(2024, 1, 1, 11), "longer": False}, {"later": None, "longer": None}]
    assert answer(session.sql("SELECT ? AS x, typeof(?) AS kind", params=[timedelta(days=-1, microseconds=1)] * 2)).to_pylist() == [{"x": timedelta(days=-1, microseconds=1), "kind": "INTERVAL"}]


@pytest.mark.parametrize("make", [lambda: LENGTH + 5, lambda: LENGTH * LENGTH, lambda: LENGTH - col("b"), lambda: LENGTH > 5, lambda: col("a") + col("b"), lambda: 1 / LENGTH, lambda: LENGTH.year(),
                                  lambda: col("d") - qe.lit(time(1)), lambda: LENGTH.stddev(), lambda: LENGTH.sqrt(), lambda: LENGTH.cast(qe.Type.float64), lambda: qe.coalesce(LENGTH, 0)])
def test_refused(trips, make):
    with pytest.raises(TypeError):
        trips.select(make().alias("v"))


def test_zones(session):
    at = [datetime(2024, 1, 1)]
    table = pa.table({"utc": pa.array(at, pa.timestamp("us", "UTC")), "paris": pa.array(at, pa.timestamp("ms", "Europe/Paris")), "plain": pa.array(at, pa.timestamp("us"))})
    query = session.from_arrow(table)
    assert answer(query.select((col("utc") - col("paris")).alias("v"))).column("v").to_pylist() == [timedelta(0)]
    with pytest.raises(TypeError, match="cast one of them"):
        query.select(col("utc") - col("plain"))


@pytest.mark.parametrize("unit", UNITS)
def test_sorted_through_disk(tmp_path, unit):
    """With so little memory that the sorted runs are merged from files. Equal lengths keep the order of their rows."""
    rows = 60_000
    ticks = [None if i % 11 == 3 else (i * 7919 % 30_011 - 15_000) * 10**12 for i in range(rows)]
    table = pa.table({"i": pa.array(range(rows), pa.int64()), "x": pa.array(ticks, pa.duration(unit)), "wide": pa.array([f"{i:0100}" for i in range(rows)])})
    with qe.Runtime(cpu_threads=2, spill_directory=tmp_path) as runtime, qe.Session(runtime, query_memory_limit=3 << 20) as session:
        session.register("t", table)
        for direction, nulls in itertools.product(("ASC", "DESC"), ("FIRST", "LAST")):
            before = runtime.stats()["total_spilled_bytes"]
            # The wide column goes through the sort and is not in the result, which has to fit into the memory.
            found = answer(session.sql(f"SELECT i, x FROM (SELECT * FROM t ORDER BY x {direction} NULLS {nulls}, i) WHERE length(wide) = 100"))
            sign = 1 if direction == "ASC" else -1
            order = sorted(range(rows), key=lambda i: ((ticks[i] is None) == (nulls == "LAST"), 0 if ticks[i] is None else sign * ticks[i], i))
            assert found["i"].to_pylist() == order and found["x"].cast(pa.int64()).to_pylist() == [ticks[i] for i in order], (direction, nulls)
            assert runtime.stats()["total_spilled_bytes"] > before


def nearest(total, count):
    """The nearest whole number to a quotient, and the even one of two that are as near."""
    whole, rest = divmod(total, count)
    return whole + (2 * rest > count or (2 * rest == count and whole % 2))


def test_the_mean_is_exact_in_every_form(session):
    """A third above the odd number: rounded to a DOUBLE first, it would be half a tick above and then go to the even number."""
    odd = 2**51 + 1
    values = [odd - 1, odd, odd + 2]
    rows = pa.table({"g": [k % 40 for k in range(120)], "n": range(120), "x": pa.array([values[k // 40] for k in range(120)], pa.duration("ns")), "one": [1] * 120})
    session.register("near", rows)
    mean = "avg(x)"
    queries = {
        "all rows": f"SELECT {mean} AS a FROM near", "a constant key": f"SELECT one, {mean} AS a FROM near GROUP BY one", "groups": f"SELECT g, {mean} AS a FROM near GROUP BY g", "text keys": f"SELECT g::VARCHAR || 'k' AS t, {mean} AS a FROM near GROUP BY 1",
        "two keys": f"SELECT g, one, {mean} AS a FROM near GROUP BY g, one", "distinct": "SELECT avg(DISTINCT x) AS a FROM near", "distinct in groups": "SELECT g, avg(DISTINCT x) AS a FROM near GROUP BY g", "distinct beside others": "SELECT g, avg(DISTINCT x) AS a, count(DISTINCT x) AS n, count(*) AS c FROM near GROUP BY g",
        "a condition": f"SELECT g, {mean} FILTER (WHERE n >= 0) AS a FROM near GROUP BY g", "with others": f"SELECT g, sum(x) - sum(x) + {mean} AS a, max(x) AS b FROM near GROUP BY g", "rollup": f"SELECT g, {mean} AS a FROM near GROUP BY ROLLUP (g)",
        "a partition": f"SELECT {mean} OVER (PARTITION BY g) AS a FROM near", "all rows as a window": f"SELECT {mean} OVER () AS a FROM near",
        "a whole frame": f"SELECT {mean} OVER (PARTITION BY g ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS a FROM near", "a wide frame": f"SELECT {mean} OVER (PARTITION BY g ORDER BY n ROWS BETWEEN 5 PRECEDING AND 5 FOLLOWING) AS a FROM near",
        "a range": f"SELECT {mean} OVER (PARTITION BY g ORDER BY n RANGE BETWEEN 200 PRECEDING AND 200 FOLLOWING) AS a FROM near", "groups of a frame": f"SELECT {mean} OVER (PARTITION BY g ORDER BY n GROUPS BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS a FROM near",
        "distinct in a window": "SELECT avg(DISTINCT x) OVER (PARTITION BY g) AS a FROM near", "a subquery": f"SELECT (SELECT {mean} FROM near AS i WHERE i.g = o.g) AS a FROM near AS o", "of a union": f"SELECT {mean} AS a FROM (SELECT x FROM near UNION ALL SELECT x FROM near) AS u",
    }
    for name, query in queries.items():
        means = answer(session.sql(query))["a"]
        assert means.type == pa.duration("ns") and set(means.cast(pa.int64()).to_pylist()) == {odd}, name
    # Frames that move, against whole numbers.
    ticks = rows["x"].cast(pa.int64()).to_pylist()
    for low, high in ((0, 0), (2, 0), (1, 1), (0, 4), (7, 3), (30, 30)):
        moving = answer(session.sql(f"SELECT avg(x) OVER (ORDER BY n * 7919 % 120 ROWS BETWEEN {low} PRECEDING AND {high} FOLLOWING) AS a, n * 7919 % 120 AS o, n FROM near ORDER BY o"))
        order = moving["n"].to_pylist()
        parts = [[ticks[k] for k in order[max(0, i - low):i + high + 1]] for i in range(120)]
        assert moving["a"].cast(pa.int64()).to_pylist() == [nearest(sum(part), len(part)) for part in parts], (low, high)
    at = datetime(2024, 1, 1)
    asked, seen = session.from_arrow(pa.table({"t": [at]})), session.from_arrow(pa.table({"t": [at] * 3, "x": pa.array(values, pa.duration("ns"))}))
    joined = answer(asked.window_join(seen, col("x").avg().alias("a"), on="t", start=timedelta(minutes=-1), end=timedelta(minutes=1)))
    assert joined["a"].cast(pa.int64()).to_pylist() == [odd]


@pytest.mark.parametrize(("ticks", "mean", "middle"), [([1, 2], 2, 1), ([2, 3], 2, 2), ([-1, -2], -2, -1), ([-2, -3], -2, -2), ([1, 1, 2], 1, 1), ([0, -1], 0, 0)])
def test_half_a_tick(session, ticks, mean, middle):
    """The mean goes to the even tick, as every cast of a number does, and the median toward zero."""
    session.register("halves", pa.table({"x": pa.array(ticks, pa.duration("s"))}))
    row = answer(session.sql("SELECT avg(x) AS a, median(x) AS m FROM halves"))
    assert row.to_pylist() == [{"a": timedelta(seconds=mean), "m": timedelta(seconds=middle)}]
    window = answer(session.sql("SELECT avg(x) OVER () AS a, median(x) OVER () AS m FROM halves"))
    assert set(window["a"].to_pylist()) == {timedelta(seconds=mean)} and set(window["m"].to_pylist()) == {timedelta(seconds=middle)}


def test_a_timedelta_with_nanoseconds_keeps_them(session):
    """A Timedelta of pandas is a `timedelta` that has nanoseconds besides, also below zero: -1 ns is a day less 1 ns before."""
    class Precise(timedelta):
        nanoseconds = 0

    one = session.from_arrow(pa.table({"i": [1]}))
    for parts, nanoseconds, unit, ticks in (({"microseconds": 1}, 500, "ns", 1500), ({"days": -1, "seconds": 86399, "microseconds": 999999}, 999, "ns", -1), ({"days": 1}, 0, "us", 86_400_000_000)):
        value = Precise(**parts)
        value.nanoseconds = nanoseconds
        found = answer(one.select(qe.lit(value).alias("x")))["x"]
        assert found.type == pa.duration(unit) and found.cast(pa.int64()).to_pylist() == [ticks]


def test_polars(session):
    pl = pytest.importorskip("polars")
    session.register("series", pl.DataFrame({"x": [timedelta(days=1), None, timedelta(minutes=-90)]}))
    assert answer(session.sql("SELECT x * 2 AS y FROM series")).column("y").to_pylist() == [timedelta(days=2), None, timedelta(hours=-3)]
    assert answer(session.sql("SELECT count(x) AS n, count(*) AS rows, sum(x) AS s FROM series")).to_pylist() == [{"n": 2, "rows": 3, "s": timedelta(hours=22.5)}]
