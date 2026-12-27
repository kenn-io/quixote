"""Date formatting, parsing and construction through Python expressions."""
import datetime as dt

import pyarrow as pa
import pytest
import quixote as qe


@pytest.fixture
def session():
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as opened:
        yield opened


def test_strftime_formats_dates_and_timestamps_of_every_unit(session):
    stamp = dt.datetime(2024, 3, 5, 19, 8, 9, 120000)
    table = pa.table({
        "d32": pa.array([stamp.date(), None], pa.date32()), "d64": pa.array([stamp.date(), None], pa.date64()),
        **{unit: pa.array([stamp.replace(microsecond=0) if unit == "s" else stamp, None], pa.timestamp(unit))
           for unit in ("s", "ms", "us", "ns")},
    })
    got = pa.table(session.from_arrow(table).select(
        *(qe.col(name).strftime("%Y-%m-%d %I:%M:%S.%f %p").alias(name) for name in table.column_names)).collect())
    assert got.schema.types == [pa.string()] * 6
    assert [row for row in got.to_pylist()] == [
        {"d32": "2024-03-05 12:00:00.000000 AM", "d64": "2024-03-05 12:00:00.000000 AM",
         "s": "2024-03-05 07:08:09.000000 PM", "ms": "2024-03-05 07:08:09.120000 PM",
         "us": "2024-03-05 07:08:09.120000 PM", "ns": "2024-03-05 07:08:09.120000 PM"},
        dict.fromkeys(table.column_names)]


def test_strptime_reads_what_strftime_wrote(session):
    stamps = [dt.datetime(1, 1, 1), dt.datetime(1969, 12, 31, 23, 59, 59, 999999), dt.datetime(2024, 2, 29, 12), None]
    query = session.from_arrow(pa.table({"t": pa.array(stamps, pa.timestamp("us"))}))
    spec = "%d %B %Y, %I:%M:%S.%f %p"
    got = query.select(qe.col("t").strftime(spec).strptime(spec).alias("t"))
    assert pa.table(got.collect()).to_pydict() == {"t": stamps}


def test_nanoseconds_at_the_ends_of_their_range(session):
    lowest, highest = -(2**63) + 1, 2**63 - 1
    table = pa.table({"ts": pa.array([lowest, highest, -1], pa.timestamp("ns"))})
    session.register("ends", table)
    query = session.sql("SELECT ts FROM ends").select(qe.col("ts").strftime("%Y-%m-%d %H:%M:%S.%n").alias("s"))
    assert pa.table(query.collect())["s"].to_pylist() == [
        "1677-09-21 00:12:43.145224193", "2262-04-11 23:47:16.854775807", "1969-12-31 23:59:59.999999999"]
    back = query.select(qe.col("s").strptime("%Y-%m-%d %H:%M:%S.%n").alias("ts"))
    assert pa.table(back.collect())["ts"].cast(pa.int64()).to_pylist() == [lowest, highest, -1]
    outside = session.from_arrow(pa.table({"s": ["1677-09-21 00:12:43.000000000", "2262-04-11 23:47:16.900000000"]}))
    got = outside.select(qe.col("s").try_strptime("%Y-%m-%d %H:%M:%S.%n").alias("ts")).collect()
    assert pa.table(got)["ts"].to_pylist() == [None, None]


def test_strptime_space_and_offsets(session):
    table = pa.table({"s": [" 2024-02-03", "  2024-02-03 ", "2024-02-03", "\t2024-02-03"]})
    day = dt.datetime(2024, 2, 3)
    for spec, want in ((" %Y-%m-%d", [day, day, None, day]), ("%Y-%m-%d", [day] * 4), ("%Y-%m-%d ", [None, day, None, None])):
        got = session.from_arrow(table).select(qe.col("s").try_strptime(spec).alias("t")).collect()
        assert pa.table(got)["t"].to_pylist() == want, spec
    dates = pa.table({"d": [day.date()]})
    for spec in (" %Y %m %d", "  [%d] %m %Y", "\n%B %d %Y "):
        got = session.from_arrow(dates).select(qe.col("d").strftime(spec).strptime(spec).alias("t")).collect()
        assert pa.table(got)["t"].to_pylist() == [day], spec
    table = pa.table({"s": ["2024-02-03 +23:59", "2024-02-03 -2300", "2024-02-03 +24", "2024-02-03 -24:00", "2024-02-03 +99"]})
    got = pa.table(session.from_arrow(table).select(qe.col("s").try_strptime("%Y-%m-%d %z").alias("t")).collect())["t"]
    utc = day.replace(tzinfo=dt.UTC)
    assert got.to_pylist() == [utc - dt.timedelta(hours=23, minutes=59), utc + dt.timedelta(hours=23), None, None, None]


def test_strptime_error_names_the_format_and_try_strptime_returns_null(session):
    table = pa.table({"s": pa.array(["1/2/2024", "nope", None]), "keep": [True, False, True]})
    session.register("words", table)
    query = session.sql("SELECT * FROM words")
    with pytest.raises(ValueError, match="strptime: .*%d/%m/%Y"):
        query.select(qe.col("s").strptime("%d/%m/%Y")).collect()
    want = [dt.datetime(2024, 2, 1), None, None]
    assert pa.table(query.select(qe.col("s").try_strptime("%d/%m/%Y").alias("t")).collect())["t"].to_pylist() == want
    # A row that a filter removes is not parsed.
    kept = query.filter(qe.col("keep")).select(qe.col("s").strptime("%d/%m/%Y").alias("t"))
    assert pa.table(kept.collect())["t"].to_pylist() == [want[0], None]


def test_formats_are_checked_when_the_expression_is_built():
    for build in (qe.col("x").strftime, qe.col("x").strptime, qe.col("x").try_strptime):
        for bad in ("%Q", "%", ""):
            with pytest.raises(ValueError, match="format"):
                build(bad)
    with pytest.raises(NotImplementedError, match="%U"):
        qe.col("x").strptime("%Y %U")


def test_make_date_time_and_timestamp(session):
    table = pa.table({"y": pa.array([2024, 2023, None], pa.int32()), "m": pa.array([2, 12, 1], pa.int8()),
                      "d": pa.array([29, 31, 1], pa.int64()), "s": pa.array([1.5, 59.0, 0.0])})
    got = pa.table(session.from_arrow(table).select(
        qe.make_date(qe.col("y"), qe.col("m"), qe.col("d")).alias("date"),
        qe.make_time(qe.col("m"), 30, qe.col("s")).alias("time"),
        qe.make_timestamp(qe.col("y"), qe.col("m"), 1, 2, 3, qe.col("s")).alias("stamp"),
    ).collect())
    assert got.schema.types == [pa.date32(), pa.time64("us"), pa.timestamp("us")]
    assert got.to_pydict() == {
        "date": [dt.date(2024, 2, 29), dt.date(2023, 12, 31), None],
        "time": [dt.time(2, 30, 1, 500000), dt.time(12, 30, 59), dt.time(1, 30)],
        "stamp": [dt.datetime(2024, 2, 1, 2, 3, 1, 500000), dt.datetime(2023, 12, 1, 2, 3, 59), None],
    }


def test_make_date_and_time_check_their_range(session, subtests):
    for build, message in [
        (lambda: qe.make_date(2023, 2, 29), "make_date"),
        (lambda: qe.make_date(2**40, 1, 1), "make_date"),
        (lambda: qe.make_time(24, 0, 0.0), "make_time"),
        (lambda: qe.make_timestamp(2024, 1, 1, 24, 0, 1.0), "make_time"),
    ]:
        with subtests.test(build=str(build), message=str(message)):
            query = session.from_arrow(pa.table({"x": [1]})).select(build().alias("v"))
            with pytest.raises(ValueError, match=message):
                query.collect()


def test_date_functions_check_operand_types(session, subtests):
    for build in [
        lambda: qe.col("i").strftime("%Y"), lambda: qe.col("d").strptime("%Y"), lambda: qe.make_date(1.5, 1, 1),
        lambda: qe.make_time(1, "x", 1.0), lambda: qe.make_time(1, 1, "x"),
    ]:
        with subtests.test(build=str(build)):
            query = session.from_arrow(pa.table({"i": [1], "d": pa.array([dt.date(2024, 1, 1)])}))
            with pytest.raises(TypeError):
                query.select(build().alias("v")).collect()
