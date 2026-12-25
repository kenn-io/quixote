"""Timestamps compared with constants that their unit cannot hold: digits it does not have, and dates it does not reach."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe


@pytest.fixture
def ticks():
    """Five ticks around the start of 1970 and a NULL, in each unit."""
    session = qe.Session()
    for unit in ("s", "ms", "us", "ns"):
        table = pa.table({"i": [-2, -1, 0, 1, 2, None], "t": pa.array([-2, -1, 0, 1, 2, None], pa.timestamp(unit))})
        session.register(f"t_{unit}", table)
    return session


def rows(session, table, condition):
    return session.sql(f"SELECT i FROM {table} WHERE {condition} ORDER BY i").collect().to_arrow()["i"].to_pylist()


def values(session, table, condition):
    return session.sql(f"SELECT {condition} AS r FROM {table} ORDER BY i").collect().to_arrow()["r"].to_pylist()


# Half a millisecond after 1970 starts lies between the ticks 0 and 1, and half a millisecond before it between -1 and 0.
@pytest.mark.parametrize("table, after, before", [
    ("t_s", "TIMESTAMP '1970-01-01 00:00:00.5'", "TIMESTAMP '1969-12-31 23:59:59.5'"),
    ("t_ms", "TIMESTAMP '1970-01-01 00:00:00.0005'", "TIMESTAMP '1969-12-31 23:59:59.9995'"),
    ("t_us", "TIMESTAMP_NS '1970-01-01 00:00:00.0000005'", "TIMESTAMP_NS '1969-12-31 23:59:59.9999995'"),
])
def test_constant_between_two_ticks(ticks, table, after, before):
    for constant, below, above in ((after, [-2, -1, 0], [1, 2]), (before, [-2, -1], [0, 1, 2])):
        for condition in (f"t < {constant}", f"t <= {constant}", f"{constant} > t", f"{constant} >= t", f"NOT t > {constant}"):
            assert rows(ticks, table, condition) == below, condition
        for condition in (f"t > {constant}", f"t >= {constant}", f"{constant} < t", f"{constant} <= t", f"NOT t <= {constant}"):
            assert rows(ticks, table, condition) == above, condition
        for condition in (f"t = {constant}", f"NOT t <> {constant}", f"t IN ({constant})", f"t IN ({constant}, NULL)", f"t NOT IN ({constant}, NULL)"):
            assert rows(ticks, table, condition) == [], condition
        for condition in (f"t <> {constant}", f"NOT t = {constant}", f"t NOT IN ({constant})"):
            assert rows(ticks, table, condition) == [-2, -1, 0, 1, 2], condition
    zero = "TIMESTAMP '1970-01-01'"
    assert rows(ticks, table, f"t BETWEEN {before} AND {after}") == [0]
    assert rows(ticks, table, f"t NOT BETWEEN {before} AND {after}") == [-2, -1, 1, 2]
    assert rows(ticks, table, f"t BETWEEN {after} AND {before}") == []
    assert rows(ticks, table, f"t BETWEEN SYMMETRIC {after} AND {before}") == [0]
    assert rows(ticks, table, f"t BETWEEN SYMMETRIC {after} AND {zero}") == [0]
    assert rows(ticks, table, f"t BETWEEN {after} AND {after}") == []
    assert rows(ticks, table, f"t IN ({after}, {zero}, {before})") == [0]
    assert rows(ticks, table, f"t BETWEEN {before} AND NULL") == []
    assert rows(ticks, table, f"t NOT BETWEEN {after} AND NULL") == [-2, -1, 0]


@pytest.mark.parametrize("late, early", [
    ("TIMESTAMP '9999-12-31'", "TIMESTAMP '1500-01-01'"),
    ("DATE '9999-12-31'", "DATE '1500-01-01'"),
    ("CAST('9999-12-31' AS TIMESTAMP_S)", "CAST('1500-01-01' AS TIMESTAMP_S)"),
])
def test_dates_that_nanoseconds_do_not_reach(ticks, late, early):
    everything = [-2, -1, 0, 1, 2]
    for condition in (f"t < {late}", f"t <= {late}", f"t <> {late}", f"{late} > t", f"t > {early}", f"t >= {early}", f"t <> {early}",
                      f"t BETWEEN {early} AND {late}", f"t BETWEEN SYMMETRIC {late} AND {early}", f"t NOT IN ({early}, {late})",
                      f"t NOT BETWEEN {late} AND {early}"):
        assert rows(ticks, "t_ns", condition) == everything, condition
    for condition in (f"t > {late}", f"t >= {late}", f"t = {late}", f"{late} < t", f"t < {early}", f"t <= {early}", f"t = {early}",
                      f"t BETWEEN {late} AND {late}", f"t BETWEEN {early} AND {early}", f"t IN ({early}, {late})",
                      f"t NOT BETWEEN {early} AND {late}"):
        assert rows(ticks, "t_ns", condition) == [], condition
    assert rows(ticks, "t_ns", f"t BETWEEN TIMESTAMP '1970-01-01' AND {late}") == [0, 1, 2]
    assert rows(ticks, "t_ns", f"t IN ({late}, TIMESTAMP '1970-01-01')") == [0]
    assert rows(ticks, "t_ns", f"t IN ({late}, TIMESTAMP '1970-01-01', NULL)") == [0]
    assert rows(ticks, "t_ns", f"t NOT IN ({late}, NULL)") == []
    unknown = ticks.sql(f"SELECT count(*) AS n FROM t_ns WHERE (t < {late}) IS NULL AND (t = {late}) IS NULL AND (t BETWEEN {early} AND {late}) IS NULL")
    assert unknown.collect().to_arrow()["n"].to_pylist() == [1]


def test_ranges_with_one_unknown_end(ticks):
    late, early = "DATE '9999-12-31'", "DATE '1500-01-01'"
    never, unknown = [False] * 5 + [None], [None] * 6
    assert values(ticks, "t_ns", f"t BETWEEN {late} AND NULL") == never
    assert values(ticks, "t_ns", f"t BETWEEN NULL AND {early}") == never
    assert values(ticks, "t_ns", f"t NOT BETWEEN {late} AND NULL") == [True] * 5 + [None]
    assert values(ticks, "t_ns", f"t BETWEEN {early} AND NULL") == unknown
    assert values(ticks, "t_ns", f"t BETWEEN NULL AND {late}") == unknown
    # Either order of the ends can hold, so every value could be in the range.
    assert values(ticks, "t_ns", f"t BETWEEN SYMMETRIC {late} AND NULL") == unknown
    assert values(ticks, "t_ns", f"t BETWEEN SYMMETRIC NULL AND {early}") == unknown
    half = "TIMESTAMP '1970-01-01 00:00:00.0005'"
    assert values(ticks, "t_ms", f"t BETWEEN {half} AND NULL") == [False, False, False, None, None, None]
    assert values(ticks, "t_ms", f"t BETWEEN NULL AND {half}") == [None, None, None, False, False, None]


def test_a_value_that_fails_is_not_hidden(ticks):
    ticks.register("texts", pa.table({"i": [0], "s": ["bad"]}))
    late = "DATE '9999-12-31'"
    for unit in ("TIMESTAMP_MS", "TIMESTAMP_NS"):
        for condition in (f"BETWEEN SYMMETRIC {late} AND NULL", f"NOT BETWEEN SYMMETRIC NULL AND {late}", f"BETWEEN {late} AND NULL", f"< {late}", f"IN ({late}, NULL)"):
            with pytest.raises(ValueError, match="a string cannot be converted"):
                values(ticks, "texts", f"CAST(s AS {unit}) {condition}")


@pytest.mark.parametrize("unit", ["TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP", "TIMESTAMP_NS"])
def test_a_comparison_with_only_nulls_computes_nothing(ticks, unit):
    ticks.register("texts", pa.table({"i": [0], "s": ["bad"]}))
    for condition in (f"IN (CAST(NULL AS {unit}))", f"NOT IN (CAST(NULL AS {unit}), NULL)", "IN (CAST(NULL AS DATE))", "= CAST(NULL AS DATE)"):
        assert values(ticks, "texts", f"CAST(s AS {unit}) {condition}") == [None], condition


def test_quoted_dates_beside_typed_ones(ticks):
    late = "DATE '9999-12-31'"
    assert rows(ticks, "t_ns", f"t IN ({late}, '1970-01-01')") == [0]
    assert rows(ticks, "t_ns", f"t NOT IN ('1970-01-01', {late})") == [-2, -1, 1, 2]
    assert rows(ticks, "t_ns", f"t BETWEEN '1970-01-01' AND {late}") == [0, 1, 2]
    # The text has the finest unit of the others, here microseconds.
    assert rows(ticks, "t_ms", "t BETWEEN '1970-01-01 00:00:00.0005' AND TIMESTAMP '1970-01-01 00:00:00.0015'") == [1]
    assert rows(ticks, "t_ms", "t IN ('1970-01-01 00:00:00.0005', TIMESTAMP '1970-01-01 00:00:00.001')") == [1]
    for condition in ("t < '9999-12-31'", f"t IN ({late}, '9999-12-31')", f"t BETWEEN '1500-01-01' AND {late}"):
        with pytest.raises(ValueError, match=r"timestamp is out of range for timestamp\(ns\)"):
            ticks.sql(f"SELECT i FROM t_ns WHERE {condition}")
    with pytest.raises(ValueError, match="not a date"):
        ticks.sql(f"SELECT i FROM t_ns WHERE t IN ({late}, 'not a date')")


def test_zones(ticks):
    ticks.register("z", pa.table({"i": [0, 1], "t": pa.array([0, 1], pa.timestamp("ns", "UTC"))}))
    assert rows(ticks, "z", "t < TIMESTAMPTZ '9999-12-31 00:00:00+00'") == [0, 1]
    assert rows(ticks, "z", "t >= TIMESTAMPTZ '1970-01-01 02:00:00+02'") == [0, 1]
    assert rows(ticks, "z", "t > TIMESTAMP '1970-01-01'") == [1]
    assert rows(ticks, "t_ms", "t > TIMESTAMPTZ '1970-01-01 00:00:00.0005+00'") == [1, 2]


@pytest.mark.parametrize("unit, per_second", [("ms", 10**3), ("us", 10**6), ("ns", 10**9)])
def test_row_groups_that_cannot_match_are_not_read(tmp_path, unit, per_second):
    start = 1_700_000_000  # 2023-11-14 22:13:20
    path = tmp_path / "t.parquet"
    times = pa.array([(start + i) * per_second for i in range(40)], pa.timestamp(unit))
    pq.write_table(pa.table({"i": list(range(40)), "t": times}), path, row_group_size=10)
    session = qe.Session()
    session.register("t", path)
    for condition, expected, skipped in (
        ("t < TIMESTAMP '2023-11-14 22:13:25'", 5, 3),
        ("t >= TIMESTAMP '2023-11-14 22:13:54.5'", 5, 3),
        ("t = TIMESTAMP '2023-11-14 22:13:45'", 1, 3),
        ("t BETWEEN TIMESTAMP '2023-11-14 22:13:31' AND TIMESTAMP '2023-11-14 22:13:33.5'", 3, 3),
        ("t IN (TIMESTAMP '2023-11-14 22:13:21', TIMESTAMP '2023-11-14 22:13:59')", 2, 2),
        ("t IN ('2023-11-14 22:13:21', '2023-11-14 22:13:59')", 2, 2),
        ("t < DATE '2023-11-14'", 0, 4),
        ("t < TIMESTAMP '9999-12-31'", 40, 0),
        ("t > TIMESTAMP '9999-12-31'", 0, 4),
    ):
        result = session.sql(f"SELECT i FROM t WHERE {condition}").collect(profile=True)
        scan = next(o for o in result.profile.operators if o["name"] == "ParquetScan")
        assert (result.to_arrow().num_rows, scan["row_groups_pruned"]) == (expected, skipped), condition
