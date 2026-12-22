"""Window frames through SQL and the Python API, compared with DuckDB and written results."""
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import math

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

NAN, INF = float("nan"), float("inf")

# Ties, nulls, NaNs, infinities, a one-row partition and a null partition. `id` orders rows fully.
ROWS = pa.table({
    "id": pa.array(range(16), pa.int64()),
    "p": pa.array([1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 3, None, None, None, None], pa.int32()),
    "k": pa.array([10, 20, 20, 25, 40, None, None, 5, None, 5, 7, 1, 3, 3, 9, 12], pa.int32()),
    "v": pa.array([4, None, 9, 2, 7, 7, None, None, None, 3, 3, 8, 1, 6, 6, -5], pa.int64()),
    "x": pa.array([1.5, 1e300, NAN, 2.5, INF, -INF, 0.25, None, None, 1.0, -0.0, 4.0, 0.0, 2.0, NAN, 3.0]),
    "f": pa.array([1.5, 2.5, None, 0.5, 8.0, 0.25, 4.0, 1.0, 2.0, 1.0, 0.5, 4.0, 0.0, 2.0, 7.0, 3.0], pa.float32()),
    "m": pa.array([Decimal(n) / 100 if n is not None else None
                   for n in [110, 220, None, 440, 550, 660, -770, 1, 2, 3, None, 5, 6, 7, 8, 9]], pa.decimal128(12, 2)),
    "s": ["b", None, "a", "zeta", "", "a", "c", "x", "y", None, "x", "only", "q", "é", "Q", "q"],
    "b": [True, False, None, True, True, False, False, None, None, None, True, False, True, True, False, None],
    "d": pa.array([date(2024, 1, 29), date(2024, 1, 30), date(2024, 1, 31), date(2024, 2, 29), date(2024, 3, 31),
                   None, None, date(2023, 1, 1), date(2023, 1, 8), date(2023, 1, 8), date(2023, 2, 1),
                   date(2020, 2, 29), date(1969, 12, 31), date(1970, 1, 1), date(1970, 1, 31), date(1970, 2, 28)]),
})


def canonical(rows):
    def cell(value):
        if isinstance(value, float):
            return "nan" if math.isnan(value) else float(f"{value:.12g}") + 0.0
        if isinstance(value, (Decimal, int)) and not isinstance(value, bool):
            return Decimal(value)
        return value
    return [tuple(cell(v) for v in row) for row in rows]


@pytest.fixture(scope="module")
def duck():
    with duckdb.connect(config={"threads": 1}) as connection:
        connection.register("t", ROWS)
        yield connection


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param) as runtime, qe.Session(runtime) as session:
        session.register("t", ROWS)
        yield session


def check(session, duck, query):
    actual = canonical(zip(*pa.table(session.sql(query).collect()).to_pydict().values()))
    assert actual == canonical(duck.execute(query).fetchall()), query


FRAMES = [
    "ROWS 2 PRECEDING",
    "ROWS UNBOUNDED PRECEDING",
    "ROWS CURRENT ROW",
    "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
    "ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING",
    "ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
    "ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING",
    "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
    "ROWS BETWEEN 9223372036854775807 PRECEDING AND 9223372036854775807 FOLLOWING",
    "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW",
]


@pytest.mark.parametrize("frame", FRAMES)
def test_row_frames_of_every_type_match_duckdb(session, duck, frame):
    calls = [f"{fn}({c}) OVER w" for c in ("v", "x", "f", "m") for fn in ("sum", "avg", "min", "max", "count")]
    calls += [f"{fn}({c}) OVER w" for c in ("s", "d", "b") for fn in ("min", "max", "count")]
    calls += [f"{fn}(v) OVER w" for fn in ("stddev", "stddev_pop", "var_samp", "var_pop")]
    calls += ["count(*) OVER w", "bool_and(b) OVER w", "bool_or(b) OVER w", "any_value(v) OVER w"]
    calls += [f"{fn}({c}) OVER w" for c in ("v", "x", "f", "m", "s", "b", "d")
              for fn in ("first_value", "last_value", "first", "last")]
    calls += [f"nth_value({c}, 2) OVER w" for c in ("v", "s", "b", "m")]
    # A chain of a few window stages at a time keeps each statement small.
    for start in range(0, len(calls), 12):
        select = ", ".join(calls[start:start + 12])
        check(session, duck, f"SELECT id, {select} FROM t WINDOW w AS (PARTITION BY p ORDER BY id {frame}) ORDER BY id")


@pytest.mark.parametrize("order", ["k", "k DESC", "k NULLS FIRST", "k DESC NULLS FIRST"])
@pytest.mark.parametrize("frame", [
    "RANGE BETWEEN 5 PRECEDING AND CURRENT ROW",
    "RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING",
    "RANGE BETWEEN CURRENT ROW AND 15.5 FOLLOWING",
    "RANGE BETWEEN 15 PRECEDING AND 5 PRECEDING",
    "RANGE BETWEEN 4.5 FOLLOWING AND 20 FOLLOWING",
    "RANGE BETWEEN UNBOUNDED PRECEDING AND 5 PRECEDING",
    "RANGE BETWEEN 5 FOLLOWING AND UNBOUNDED FOLLOWING",
    "RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    "GROUPS 1 PRECEDING",
    "GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
    "GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
])
def test_range_and_group_frames_match_duckdb(session, duck, frame, order):
    for partition in ("PARTITION BY p", ""):
        # Peers have no order of their own, so only results that do not depend on it compare.
        check(session, duck, f"""SELECT id, sum(v) OVER w, count(*) OVER w, count(v) OVER w, min(v) OVER w,
            max(s) OVER w, avg(m) OVER w, count(DISTINCT v) OVER w
            FROM t WINDOW w AS ({partition} ORDER BY {order} {frame}) ORDER BY id""")


@pytest.mark.parametrize("exclude", ["CURRENT ROW", "GROUP", "TIES", "NO OTHERS"])
@pytest.mark.parametrize("frame", [
    "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING",
    "ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING",
    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    "RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING",
    "RANGE UNBOUNDED PRECEDING",
    "GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
])
def test_exclusions_match_duckdb(session, duck, frame, exclude):
    # The window reads rows that a subquery has put in order, so peers keep the order of `id`.
    calls = ["sum(v)", "avg(m)", "count(*)", "count(v)", "min(v)", "max(s)", "sum(f)", "var_pop(v)",
             "count(DISTINCT v)", "sum(DISTINCT v)", "first_value(id)", "last_value(id)", "nth_value(id, 3)"]
    select = ", ".join(f"{call} OVER w" for call in calls)
    check(session, duck, f"""SELECT id, {select} FROM (SELECT * FROM t ORDER BY id)
        WINDOW w AS (PARTITION BY p ORDER BY k {frame} EXCLUDE {exclude}) ORDER BY id""")


@pytest.mark.parametrize("key, frame", [
    ("d", "INTERVAL 1 DAY PRECEDING"),
    ("d", "INTERVAL '7 days' PRECEDING"),
    ("d", "BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW"),
    ("d", "BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 1 MONTH FOLLOWING"),
    ("d DESC", "BETWEEN INTERVAL 1 YEAR PRECEDING AND INTERVAL 1 QUARTER FOLLOWING"),
    ("d", "BETWEEN INTERVAL 36 HOUR FOLLOWING AND INTERVAL 40 DAY FOLLOWING"),
    ("d", "BETWEEN 7 PRECEDING AND 1 FOLLOWING"),
    ("CAST(d AS TIMESTAMP)", "BETWEEN INTERVAL 24 HOUR PRECEDING AND INTERVAL 1 WEEK FOLLOWING"),
    ("CAST(d AS TIMESTAMP) DESC", "BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW"),
    ("m", "BETWEEN 1.105 PRECEDING AND 0.01 FOLLOWING"),
    ("m DESC", "BETWEEN 2 PRECEDING AND 1 PRECEDING"),
    ("x", "BETWEEN 1 PRECEDING AND 0.5 FOLLOWING"),
    ("x DESC NULLS FIRST", "BETWEEN 1.5 PRECEDING AND CURRENT ROW"),
    ("f", "BETWEEN 0.5 PRECEDING AND 1 FOLLOWING"),
])
def test_range_distances_match_duckdb(session, duck, key, frame):
    check(session, duck, f"SELECT id, count(*) OVER (ORDER BY {key} RANGE {frame}) AS n, "
                         f"min(id) OVER (PARTITION BY p ORDER BY {key} RANGE {frame}) AS lo FROM t ORDER BY id")


def test_month_distance_steps_back_at_the_end_of_a_month():
    """Both 30 and 31 March clamp to 28 February, so the later row reaches back further."""
    moments = [datetime(2023, 2, 28, h) for h in (0, 6, 12, 18)]
    moments += [datetime(2023, 3, 30, 20), datetime(2023, 3, 31, 7)]
    t = pa.table({"at": pa.array(moments, pa.timestamp("us")), "v": [1, 2, 4, 8, 16, 32]})
    query = "SELECT sum(v) OVER (ORDER BY at RANGE INTERVAL 1 MONTH PRECEDING) AS s, " \
            "min(v) OVER (ORDER BY at RANGE INTERVAL 1 MONTH PRECEDING) AS lo FROM t ORDER BY at"
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        actual = pa.table(session.sql(query).collect())
    # From 28 February 20:00 no earlier row is in reach. From 07:00 the rows at 12:00 and 18:00 are again.
    assert actual["s"].to_pylist() == [1, 3, 7, 15, 16, 60]
    assert actual["lo"].to_pylist() == [1, 1, 1, 1, 16, 4]


@pytest.mark.parametrize("frame", ["INTERVAL 1 MONTH PRECEDING AND UNBOUNDED FOLLOWING",
                                   "UNBOUNDED PRECEDING AND INTERVAL 1 MONTH FOLLOWING",
                                   "INTERVAL 1 MONTH PRECEDING AND INTERVAL 1 MONTH FOLLOWING"])
def test_frames_that_step_back_match_duckdb(duck, frame):
    """At the end of each long month both ends of a month's reach step back, over and over."""
    moments = [datetime(2021 + m // 12, m % 12 + 1, d, h) for m in range(30) for d, h in [(1, 5), (28, 9), (30, 23), (31, 1)]
               if d <= (28, 30)[m % 12 != 1] or m % 12 in (0, 2, 4, 6, 7, 9, 11)]
    t = pa.table({"moment": pa.array(moments, pa.timestamp("us")), "v": [(i * 37) % 23 for i in range(len(moments))],
                  "x": [(i * 29) % 31 / 4 for i in range(len(moments))]})
    query = f"""SELECT moment, sum(v) OVER w AS s, count(v) OVER w AS n, sum(x) OVER w AS f, min(v) OVER w AS lo,
        max(x) OVER w AS hi, count(DISTINCT v) OVER w AS d, sum(DISTINCT x) OVER w AS u, first_value(v) OVER w AS b,
        last_value(v) OVER w AS e FROM t WINDOW w AS (ORDER BY moment RANGE BETWEEN {frame}) ORDER BY moment"""
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        actual = pa.table(session.sql(query).collect()).to_pydict()
    duck.register("months", t)
    assert actual == duck.sql(query.replace("FROM t", "FROM months")).to_arrow_table().to_pydict()


def test_range_offsets_of_any_type_and_size_match_duckdb(duck):
    t = pa.table({"id": range(4), "k": [0, 1, 2, 10], "u": pa.array([10, 12, 15, 20], pa.uint8()),
                  "x": [1.0, 2.0, 3.5, 1e20], "m": pa.array([Decimal(n) for n in (0, 1, 2, 10)], pa.decimal128(20, 2))})
    duck.register("offsets", t)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("offsets", t)
        for key, start, end in [
            ("u", "CAST(3 AS UTINYINT) PRECEDING", "CURRENT ROW"), ("k", "CAST(1 AS UBIGINT) PRECEDING", "CURRENT ROW"),
            ("x", "CURRENT ROW", "CAST('18446744073709551615' AS UBIGINT) FOLLOWING"),
            ("k", "1e-40 PRECEDING", "1e-40 FOLLOWING"), ("m", "1e-40 PRECEDING", "1e40 FOLLOWING"),
            ("k", "1e40 PRECEDING", "1e-25 FOLLOWING"), ("m", "0.5e0 PRECEDING", "1.005e0 FOLLOWING"),
        ]:
            check(session, duck, f"SELECT id, count(*) OVER (ORDER BY {key} RANGE BETWEEN {start} AND {end}) AS n "
                                 "FROM offsets ORDER BY id")
        # DuckDB adds 1e-40 in floating point, where it vanishes next to 1. No row is that close to itself here.
        after = session.sql("SELECT count(*) OVER (ORDER BY m RANGE BETWEEN 1e-40 FOLLOWING AND UNBOUNDED FOLLOWING) "
                            "AS n FROM offsets ORDER BY id")
        assert pa.table(after.collect())["n"].to_pylist() == [3, 2, 1, 0]
        # A distance above 2**63 between unsigned keys, and on a date, which DuckDB cannot add.
        session.register("wide", pa.table({"u": pa.array([0, 5, 2**64 - 1], pa.uint64()),
                                           "d": [date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 10)]}))
        actual = pa.table(session.sql(f"""SELECT count(*) OVER (ORDER BY u RANGE CAST('{2**64 - 5}' AS UBIGINT) PRECEDING) AS a,
            count(*) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND CAST('{2**64 - 1}' AS UBIGINT) FOLLOWING) AS b
            FROM wide ORDER BY wide.u""").collect())
        assert actual.to_pydict() == {"a": [1, 2, 2], "b": [3, 2, 1]}


def test_decimal_keys_further_apart_than_128_bits():
    keys = [Decimal("-0.99"), Decimal("-0.5"), Decimal("0.99")]
    t = pa.table({"m": pa.array(keys, pa.decimal128(38, 38))})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        actual = pa.table(session.sql("""SELECT count(*) OVER (ORDER BY m RANGE 2 PRECEDING) AS a,
            count(*) OVER (ORDER BY m RANGE 1.98 PRECEDING) AS b, count(*) OVER (ORDER BY m RANGE 1.97 PRECEDING) AS c,
            count(*) OVER (ORDER BY m DESC RANGE 1.98 PRECEDING) AS d,
            count(*) OVER (ORDER BY m RANGE BETWEEN 1.98 FOLLOWING AND 1e50 FOLLOWING) AS e FROM t ORDER BY t.m""").collect())
    assert actual.to_pydict() == {"a": [1, 2, 3], "b": [1, 2, 3], "c": [1, 2, 2], "d": [3, 2, 1], "e": [1, 0, 0]}


@pytest.mark.parametrize("scale, keys, frame, expected", [
    # Distances that fall between two adjacent keys, on either side of zero.
    (38, (0, 1), "9e-39 PRECEDING AND CURRENT ROW", [1, 1]),
    (38, (0, 2), "CURRENT ROW AND 1.6e-38 FOLLOWING", [1, 1]),
    (38, (0, 1, 2), "1.4e-38 FOLLOWING AND UNBOUNDED FOLLOWING", [1, 0, 0]),
    (38, (0, 1, 2), "UNBOUNDED PRECEDING AND 1.4e-38 PRECEDING", [0, 0, 1]),
    (38, (0, 1), "1e-300 FOLLOWING AND 1e300 FOLLOWING", [1, 0]),
    # Keys can be almost 2e38 apart, and a distance below that still counts.
    (0, (-9 * 10**37, 9 * 10**37), "1e38 PRECEDING AND CURRENT ROW", [1, 1]),
    (0, (-9 * 10**37, 9 * 10**37), "1.7e38 PRECEDING AND CURRENT ROW", [1, 1]),
    (0, (-9 * 10**37, 9 * 10**37), "1.8e38 PRECEDING AND CURRENT ROW", [1, 2]),
    (0, (-9 * 10**37, 9 * 10**37), "1.79e38 PRECEDING AND 1.8e38 FOLLOWING", [2, 1]),
    (0, (-9 * 10**37, 9 * 10**37), "1e39 PRECEDING AND CURRENT ROW", [1, 2]),
])
def test_floating_distances_between_wide_decimals_are_exact(scale, keys, frame, expected):
    t = pa.table({"m": pa.array([Decimal(k).scaleb(-scale) for k in keys], pa.decimal128(38, scale))})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        result = session.sql(f"SELECT count(*) OVER (ORDER BY m RANGE BETWEEN {frame}) AS n FROM t ORDER BY m").collect()
    assert pa.table(result)["n"].to_pylist() == expected


def test_month_distance_from_the_first_representable_day():
    first = pa.array([-9223329600000000000, 0], pa.int64()).cast(pa.timestamp("ns"))
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"at": first}))
        for frame in ("INTERVAL 1 MONTH PRECEDING", "BETWEEN UNBOUNDED PRECEDING AND INTERVAL 1 MONTH FOLLOWING"):
            result = session.sql(f"SELECT count(*) OVER (ORDER BY at RANGE {frame}) AS n FROM t").collect()
            assert pa.table(result)["n"].to_pylist() == ([1, 1] if "UNBOUNDED" not in frame else [1, 2])


def test_range_distance_past_the_key_type_reaches_the_partition_edge():
    """PostgreSQL's rule. DuckDB raises an overflow error instead."""
    t = pa.table({"u": pa.array([0, 2, 255], pa.uint8()), "i": pa.array([-2**63, 0, 2**63 - 1], pa.int64())})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        actual = pa.table(session.sql("""SELECT count(*) OVER (ORDER BY u RANGE 3 PRECEDING) AS u,
            count(*) OVER (ORDER BY i RANGE BETWEEN 9 PRECEDING AND 9223372036854775807 FOLLOWING) AS i
            FROM t ORDER BY t.u""").collect())
    assert actual.to_pydict() == {"u": [1, 2, 1], "i": [1, 2, 1]}


def test_time_distance_does_not_wrap_at_midnight():
    t = pa.table({"at": pa.array([time(0, 30), time(1, 0), time(23, 45)], pa.time64("us"))})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        actual = pa.table(session.sql("SELECT count(*) OVER (ORDER BY at RANGE BETWEEN INTERVAL 45 MINUTE PRECEDING "
                                      "AND INTERVAL 45 MINUTE FOLLOWING) AS n FROM t ORDER BY at").collect())
    assert actual["n"].to_pylist() == [2, 2, 1]


def test_float_frames_forget_values_that_left():
    """A running total that subtracted them would keep the NaN, lose the 1.0s and end at 0.0."""
    t = pa.table({"id": range(8), "x": [NAN, 1.0, 1e300, 1.0, INF, 1.0, 1.0, 1.0]})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        actual = pa.table(session.sql("SELECT sum(x) OVER w AS s, avg(x) OVER w AS a, var_pop(x) OVER w AS v FROM t "
                                      "WINDOW w AS (ORDER BY id ROWS 1 PRECEDING) ORDER BY id").collect())
    sums, variances = actual["s"].to_pylist(), actual["v"].to_pylist()
    assert math.isnan(sums[0]) and math.isnan(sums[1])
    assert sums[2:] == [1e300, 1e300, INF, INF, 2.0, 2.0]
    assert actual["a"].to_pylist()[6:] == [1.0, 1.0]
    assert math.isnan(variances[5]) and variances[6:] == [0.0, 0.0]


def test_filter_and_distinct_match_duckdb(session, duck):
    for spec in ("PARTITION BY p", "PARTITION BY p ORDER BY id", "ORDER BY k",
                 "PARTITION BY p ORDER BY id ROWS 2 PRECEDING", "ORDER BY id ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING"):
        check(session, duck, f"""SELECT id, sum(v) FILTER (WHERE v > 3) OVER w, count(*) FILTER (WHERE v > 3) OVER w,
            count(v) FILTER (WHERE s <> 'a') OVER w, max(s) FILTER (WHERE false) OVER w,
            bool_or(b) FILTER (WHERE id > 1) OVER w FROM t WINDOW w AS ({spec}) ORDER BY id""")
        check(session, duck, f"""SELECT id, count(DISTINCT v) OVER w, count(DISTINCT s) OVER w,
            count(DISTINCT x) OVER w, count(DISTINCT m) OVER w, count(DISTINCT b) OVER w,
            sum(DISTINCT v) OVER w, avg(DISTINCT m) OVER w, max(DISTINCT v) OVER w,
            count(DISTINCT v) FILTER (WHERE id % 2 = 0) OVER w, sum(DISTINCT f) OVER w, avg(DISTINCT f) OVER w
            FROM t WINDOW w AS ({spec}) ORDER BY id""")


def test_ignore_nulls_matches_duckdb(session, duck):
    for frame in ("", "ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING", "ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING",
                  "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW"):
        for c in ("v", "s", "b", "m"):
            check(session, duck, f"""SELECT id, first_value({c} IGNORE NULLS) OVER w, last_value({c} IGNORE NULLS) OVER w,
                nth_value({c}, 2 IGNORE NULLS) OVER w, last_value({c} RESPECT NULLS) OVER w,
                lag({c} IGNORE NULLS) OVER w, lead({c}, 2 IGNORE NULLS) OVER w, lag({c}, 0 IGNORE NULLS) OVER w
                FROM t WINDOW w AS (PARTITION BY p ORDER BY id {frame}) ORDER BY id""")
    check(session, duck, "SELECT id, lag(v, 1, -1 IGNORE NULLS) OVER w, lead(s, 1, 'none' IGNORE NULLS) OVER w, "
                         "lag(v, -1) OVER w, nth_value(v, 0) OVER w FROM t WINDOW w AS (ORDER BY id) ORDER BY id")


def test_frames_over_groups_and_named_windows_match_duckdb(session, duck):
    for query in [
        "SELECT p, sum(sum(v)) OVER (ORDER BY p ROWS 1 PRECEDING) FROM t GROUP BY p ORDER BY p",
        "SELECT p, count(*) FILTER (WHERE count(*) > 3) OVER (ORDER BY p ROWS UNBOUNDED PRECEDING) "
        "FROM t GROUP BY p ORDER BY p",
        "SELECT id, sum(v) OVER w, sum(v) OVER (w ROWS 1 PRECEDING) FROM t WINDOW w AS (ORDER BY id) ORDER BY id",
        "SELECT id, sum(v) OVER w FROM t WINDOW w AS (ORDER BY id ROWS 1 PRECEDING) ORDER BY id",
        # Equal calls that differ only in the frame stay apart.
        "SELECT id, sum(v) OVER (ORDER BY id ROWS 1 PRECEDING), sum(v) OVER (ORDER BY id ROWS 2 PRECEDING), "
        "sum(v) OVER (ORDER BY id ROWS 2 PRECEDING EXCLUDE CURRENT ROW), sum(v) OVER (ORDER BY id) FROM t ORDER BY id",
        "SELECT id FROM t QUALIFY sum(v) OVER (ORDER BY id ROWS 1 PRECEDING) > 9 ORDER BY id",
        # Functions that number rows or look sideways take no notice of the frame.
        "SELECT id, row_number() OVER w, rank() OVER w, lag(v) OVER w, ntile(3) OVER w, cume_dist() OVER w, "
        "percent_rank() OVER w FROM t WINDOW w AS (ORDER BY id ROWS 1 PRECEDING) ORDER BY id",
        "SELECT id, sum(v) OVER (ORDER BY id ROWS 1 + 1 PRECEDING), sum(v) OVER (ORDER BY id ROWS 1.5 PRECEDING) "
        "FROM t ORDER BY id",
        "SELECT id, nth_value(v, 1 + 1) OVER w, nth_value(v, NULL) OVER w, lag(v, 1 + 1) OVER w FROM t "
        "WINDOW w AS (ORDER BY id) ORDER BY id",
    ]:
        check(session, duck, query)


@pytest.mark.parametrize("over, error", [
    ("ORDER BY id ROWS UNBOUNDED FOLLOWING", ValueError),
    ("ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED PRECEDING", ValueError),
    ("ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING", ValueError),
    ("ORDER BY id ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW", ValueError),
    ("ORDER BY id ROWS 1 FOLLOWING", ValueError),
    ("ORDER BY id ROWS -1 PRECEDING", ValueError),
    ("ORDER BY id ROWS NULL PRECEDING", ValueError),
    ("ORDER BY id ROWS INTERVAL 1 DAY PRECEDING", TypeError),
    ("ORDER BY id RANGE -1 PRECEDING", ValueError),
    ("ORDER BY d RANGE INTERVAL '-1' DAY PRECEDING", ValueError),
    ("ORDER BY id, k RANGE 1 PRECEDING", ValueError),
    ("RANGE 1 PRECEDING", ValueError),
    ("ORDER BY s RANGE 1 PRECEDING", TypeError),
    ("ORDER BY v RANGE INTERVAL 1 DAY PRECEDING", TypeError),
    ("ORDER BY id ROWS k PRECEDING", NotImplementedError),
    ("ORDER BY v RANGE INTERVAL 0 DAY PRECEDING", TypeError),
    ("ORDER BY id RANGE true PRECEDING", TypeError),
    ("framed", ValueError),
    ("framed ROWS 1 PRECEDING", ValueError),
])
def test_invalid_frames_are_rejected(session, over, error):
    with pytest.raises(error):
        session.sql(f"SELECT sum(v) OVER ({over}) FROM t WINDOW framed AS (ORDER BY id ROWS 2 PRECEDING)")


def test_invalid_window_modifiers_are_rejected(session):
    for call in ("row_number() FILTER (WHERE v > 1) OVER ()", "first_value(v) FILTER (WHERE v > 1) OVER ()",
                 "last_value(DISTINCT v) OVER ()"):
        with pytest.raises(NotImplementedError):
            session.sql(f"SELECT {call} FROM t")
    for call in ("sum(v IGNORE NULLS) OVER ()", "max(v IGNORE NULLS)", "count(DISTINCT *) OVER ()", "first_value(v)",
                 "nth_value(v, id) OVER ()", "nth_value(v, 0) OVER (ORDER BY absent)", "lag(v, NULL) OVER ()"):
        with pytest.raises(ValueError):
            session.sql(f"SELECT {call} FROM t")


def test_bound_parameters_as_frame_offsets():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"id": [1, 2, 3, 9], "x": [0.5, 1.0, 1.5, 4.0]}))
        rows = "SELECT sum(id) OVER (ORDER BY id ROWS BETWEEN ? PRECEDING AND ? FOLLOWING) FROM t ORDER BY id"
        assert [field.type for field in cur.adbc_prepare(rows)] == [pa.int64(), pa.int64()]
        cur.execute(rows, parameters=(1, 1))
        assert [row[0] for row in cur.fetchall()] == [3, 6, 14, 12]
        distance = "SELECT count(*) OVER (ORDER BY x RANGE ? PRECEDING) FROM t ORDER BY id"
        assert [field.type for field in cur.adbc_prepare(distance)] == [pa.float64()]
        cur.execute(distance, parameters=(0.5,))
        assert cur.fetchall() == [(1,), (2,), (2,), (1,)]
        cur.adbc_ingest("small", pa.table({"u": pa.array([10, 12, 15, 20], pa.uint8())}))
        unsigned = "SELECT count(*) OVER (ORDER BY u RANGE ? PRECEDING), nth_value(u, ?) OVER (ORDER BY u) FROM small ORDER BY u"
        assert [field.type for field in cur.adbc_prepare(unsigned)] == [pa.uint8(), pa.int64()]
        cur.execute(unsigned, parameters=pa.record_batch({"0": pa.array([3], pa.uint8()), "1": pa.array([2], pa.int64())}))
        assert cur.fetchall() == [(1, None), (2, 12), (2, 12), (1, 12)]
        for offset in (None, -1):
            with pytest.raises(adbc_dbapi.Error, match="window frame offset must not be"):
                cur.execute(rows, parameters=(offset, 1))


def test_python_frames():
    t = pa.table({"id": [1, 2, 3, 4, 5], "k": [1, 1, 2, 4, 7], "v": [10, None, 30, 40, 50],
                  "d": [date(2024, 1, 31), date(2024, 2, 29), date(2024, 3, 1), date(2024, 3, 7), date(2024, 5, 1)],
                  "m": pa.array([Decimal("0.1"), Decimal("0.2"), Decimal("0.3"), Decimal("0.4"), Decimal("0.6")])})
    v = qe.col("v")

    def window(expression, frame, order_by="id"):
        with make_runtime() as runtime, qe.Session(runtime) as session:
            query = session.from_arrow(t).window(expression.alias("out"), order_by=order_by, frame=frame)
            return pa.table(query.sort("id").collect())["out"].to_pylist()

    assert window(v.sum(), qe.rows_between(-1, 0)) == [10, 10, 30, 70, 90]
    assert window(v.sum(), qe.rows_between(None, None)) == [130] * 5
    assert window(v.sum(), qe.rows_between(-1, 1, exclude="current_row")) == [None, 40, 40, 80, 40]
    assert window(qe.count_rows(), qe.groups_between(-1, 0), "k") == [2, 2, 3, 2, 2]
    assert window(qe.count_rows(), qe.range_between(-2, 0), "k") == [2, 2, 3, 2, 1]
    assert window(qe.count_rows(), qe.range_between(-0.1, 0), "m") == [1, 2, 2, 2, 1]
    assert window(qe.count_rows(), qe.range_between(-timedelta(days=7), 0), "d") == [1, 1, 2, 3, 1]
    assert window(qe.count_rows(), qe.range_between((-1, "month"), None), "d") == [5, 5, 4, 4, 1]
    assert window(v.first_value(), qe.rows_between(-1, None)) == [10, 10, None, 30, 40]
    assert window(v.first_value(ignore_nulls=True), qe.rows_between(-1, None)) == [10, 10, 30, 30, 40]
    assert window(v.last_value(ignore_nulls=True), None) == [10, 10, 30, 40, 50]
    assert window(v.nth_value(3), None) == [None, None, 30, 30, 30]
    assert window(v.nth_value(2, ignore_nulls=True), None) == [None, None, 30, 30, 30]
    assert window(v.lag(ignore_nulls=True), None) == [None, 10, 10, 30, 40]
    assert window(v.lead(2, default=0, ignore_nulls=True), None) == [40, 40, 50, 0, 0]
    assert window(v.count_distinct(), qe.rows_between(-2, 0)) == [1, 1, 2, 2, 3]
    assert window(v.stddev_pop(), qe.rows_between(-1, 0)) == [0.0, 0.0, 0.0, 5.0, 5.0]
    assert window(v.any_value(), qe.rows_between(0, 1)) == [10, 30, 30, 40, 50]

    for frame, order_by, error in [
        (lambda: qe.rows_between("a", 0), "id", TypeError),
        (lambda: qe.rows_between(-1.5, 0), "id", TypeError),
        (lambda: qe.rows_between(-1, 0, exclude="row"), "id", ValueError),
        (lambda: qe.range_between(-1, 0), ["id", "k"], ValueError),
        (lambda: qe.range_between((-1, "fortnight"), 0), "d", ValueError),
        (lambda: qe.range_between((0, "fortnight"), 0), "d", ValueError),
        (lambda: qe.range_between((-1, "day"), 0), "id", TypeError),
        (lambda: qe.range_between(NAN, 0), "id", ValueError),
    ]:
        with pytest.raises(error):
            window(v.sum(), frame(), order_by)
    with pytest.raises(ValueError):
        window(v.nth_value(0), None)


def test_nested_values_keep_their_rows():
    t = pa.table({"id": [1, 2, 3], "v": pa.array([[1, None], None, []], pa.list_(pa.int64()))})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", t)
        actual = pa.table(session.sql("SELECT first_value(v) OVER w AS f, last_value(v IGNORE NULLS) OVER w AS l, "
                                      "count(v) OVER w AS n FROM t WINDOW w AS (ORDER BY id ROWS 1 PRECEDING) "
                                      "ORDER BY id").collect())
    assert actual.to_pydict() == {"f": [[1, None], [1, None], None], "l": [[1, None], [1, None], []], "n": [1, 1, 1]}


@pytest.mark.parametrize("workers", [1, 8])
def test_long_frames_cross_batches_and_partial_result_blocks(workers):
    """Partitions longer than a sorted batch and frames longer than a block of 4,096 partial results."""
    size = 40000
    ids = list(range(size))
    t = pa.table({"id": ids, "p": pa.array([0] + [1] * 6000 + [2] * (size - 6001), pa.int32()),
                  "v": pa.array([None if i % 7 == 0 else (i * 7919) % 10007 for i in ids], pa.int64())})
    with duckdb.connect(config={"threads": 1}) as db, make_runtime(cpu_threads=workers) as runtime, \
            qe.Session(runtime) as session:
        db.register("t", t)
        session.register("t", t)
        for frame in ("ROWS BETWEEN 5000 PRECEDING AND 100 PRECEDING", "ROWS BETWEEN 10 PRECEDING AND UNBOUNDED FOLLOWING",
                      "RANGE BETWEEN 9000 PRECEDING AND 9000 FOLLOWING EXCLUDE CURRENT ROW"):
            # DuckDB takes minutes over a distinct count with an exclusion in frames this long.
            distinct = "" if "EXCLUDE" in frame else "count(DISTINCT v) OVER w AS d, "
            query = f"""SELECT id, sum(v) OVER w AS s, count(v) OVER w AS n, min(v) OVER w AS lo, max(v) OVER w AS hi,
                sum(CAST(v AS DOUBLE)) OVER w AS f, {distinct}first_value(v) OVER w AS b
                FROM t WINDOW w AS (PARTITION BY p ORDER BY id {frame}) ORDER BY id"""
            # Every value is a small integer, so floating-point sums are exact too.
            assert pa.table(session.sql(query).collect()).to_pydict() == db.sql(query).to_arrow_table().to_pydict()
