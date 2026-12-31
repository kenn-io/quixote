# SPDX-License-Identifier: MIT
"""Lengths of time in Python: as `timedelta`, in Arrow and Parquet, and in expressions. What SQL answers is in
tests/sql/expressions/lengths_of_time.test."""
from datetime import date, datetime, time, timedelta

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


def test_pandas_and_polars(session):
    pd, pl = pytest.importorskip("pandas"), pytest.importorskip("polars")
    frame = pd.DataFrame({"x": pd.to_timedelta(["1 day", None, "-90 min"])})
    session.register("frame", frame)
    assert pd.api.types.is_timedelta64_dtype(answer(session.sql("SELECT x * 2 AS y FROM frame")).to_pandas()["y"])
    session.register("series", pl.DataFrame({"x": [timedelta(days=1), None, timedelta(minutes=-90)]}))
    for name in ("frame", "series"):
        assert answer(session.sql(f"SELECT x * 2 AS y FROM {name}")).column("y").to_pylist() == [timedelta(days=2), None, timedelta(hours=-3)]
