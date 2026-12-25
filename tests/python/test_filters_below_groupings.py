"""A condition on the keys of a grouping also runs below it, where that gives the same rows and the same errors."""
import decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 200


@pytest.fixture(scope="module")
def sales():
    return pa.table({
        "day": pa.array([None if i % 25 == 24 else i % 25 for i in range(ROWS)], pa.int64()),
        "shop": pa.array([i % 4 for i in range(ROWS)], pa.int64()),
        "price": pa.array(range(ROWS), pa.int64()),
        "zero": pa.array([-0.0 if i % 3 else 0.0 for i in range(ROWS)]),
        "text": pa.array(["x" if i % 25 == 7 else "5" for i in range(ROWS)]),
        "tenant": pa.array(["only one"] * ROWS),
    })


@pytest.fixture(scope="module")
def session(sales):
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        s.register("sales", s.from_arrow(sales).collect())
        s.register("days", s.from_arrow(pa.table({"day": range(25), "week": [d // 7 for d in range(25)]})).collect())
        yield s


def run(query):
    """The rows in order, and how many rows each grouping has read."""
    result = query.collect(profile=True)
    rows = [tuple(row.values()) for row in pa.table(result).to_pylist()]
    grouped = [op["rows_in"] for op in result.profile.operators if op["name"] in ("GroupBy", "Distinct")]
    return sorted(rows, key=repr), sorted(grouped)


DAILY = "SELECT day, sum(price) AS total, count(*) AS n FROM sales GROUP BY day"
DAY_5 = (5, sum(range(5, ROWS, 25)), 8)

BELOW = {
    "a_subquery": (f"SELECT * FROM ({DAILY}) WHERE day = 5", [DAY_5], [8]),
    "a_common_table": (f"WITH daily AS ({DAILY}) SELECT * FROM daily WHERE day = 5 AND total > 0", [DAY_5], [8]),
    "having": (f"{DAILY} HAVING day = 5", [DAY_5], [8]),
    "null_keys": (f"SELECT n FROM ({DAILY}) WHERE day IS NULL", [(8,)], [8]),
    "distinct": ("SELECT * FROM (SELECT DISTINCT day, shop FROM sales) WHERE day = 5 AND shop = 1", [(5, 1)], [2]),
    "a_grouping_of_a_grouping": (
        f"SELECT * FROM (SELECT day, max(n) FROM (SELECT day, shop, count(*) AS n FROM sales GROUP BY day, shop) GROUP BY day) WHERE day = 5",
        [(5, 2)], [4, 8]),
    "count_distinct": ("SELECT * FROM (SELECT day, count(DISTINCT shop) AS n FROM sales GROUP BY day) WHERE day = 5", [(5, 4)], [8]),
    "below_a_join": (
        "SELECT week, n FROM (SELECT week, count(*) AS n FROM sales JOIN days USING (day) GROUP BY week) WHERE week = 0", [(0, 56)], [56]),
    "both_arms_of_a_union": (
        f"SELECT day, n FROM (SELECT day, count(*) AS n FROM (SELECT day FROM sales UNION ALL SELECT day FROM days) GROUP BY day) WHERE day = 5",
        [(5, 9)], [9]),
    "an_arm_that_computes_its_day": (
        "SELECT day, n FROM (SELECT day, count(*) AS n FROM (SELECT day FROM sales UNION ALL SELECT day + 1 FROM days) GROUP BY day) WHERE day = 5",
        [(5, 9)], [ROWS // 25 + 25]),  # The days that are computed all stay.
    "the_other_side_of_a_join": (
        f"SELECT a.day, b.n FROM (SELECT day FROM days) a LEFT JOIN ({DAILY}) b ON a.day = b.day WHERE a.day = 5", [(5, 8)], [8]),
    "the_other_side_of_an_anti_join": (
        f"SELECT day FROM days WHERE day = 5 AND NOT EXISTS (SELECT 1 FROM ({DAILY}) d WHERE d.day = days.day)", [], [8]),
}


@pytest.mark.parametrize("name", BELOW)
def test_rows_of_other_groups_are_not_grouped(session, name):
    sql, rows, grouped = BELOW[name]
    assert run(session.sql(sql)) == (rows, grouped)


def test_a_query_built_in_python_does_the_same(session):
    daily = session.sql("SELECT * FROM sales").group_by("day").agg(qe.col("price").count().alias("n"))
    assert run(daily.filter((qe.col("day") == 5) & (qe.col("n") > 0))) == ([(5, 8)], [8])


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_the_scan_leaves_out_row_groups(session, sales, tmp_path):
    path = tmp_path / "sorted.parquet"
    pq.write_table(sales.sort_by("day"), path, row_group_size=20)
    session.register("sorted", path)
    result = session.sql("SELECT * FROM (SELECT day, count(*) AS n FROM sorted GROUP BY day) WHERE day = 5").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [8]
    scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
    assert scan["row_groups_pruned"] >= scan["row_groups_total"] - 2 > 0
    # Each row group has all shops. Nobody knows how many rows are of this one.
    assert run(session.sql("SELECT * FROM (SELECT shop, count(*) AS n FROM sorted GROUP BY shop) WHERE shop = 1")) == ([(1, 50)], [ROWS])
    # The calendar is small, and the join is what it filters.
    pq.write_table(pa.table({"day": range(25), "week": [d // 7 for d in range(25)]}), tmp_path / "days.parquet")
    session.register("calendar", tmp_path / "days.parquet")
    weekly = "SELECT * FROM (SELECT week, count(*) AS n FROM sorted JOIN calendar USING (day) GROUP BY week) WHERE week = 0"
    assert run(session.sql(weekly)) == ([(0, 56)], [56])


def test_a_condition_that_keeps_most_rows_is_not_tested_for_each_of_them(session):
    assert run(session.sql("SELECT * FROM (SELECT tenant, count(*) AS n FROM sales GROUP BY tenant) WHERE tenant = 'only one'"))[1] == [ROWS]
    assert run(session.sql(f"SELECT n FROM ({DAILY}) WHERE day >= 1"))[1] == [ROWS]
    # A search in a text can take longer than to group it, however few rows it finds.
    assert run(session.sql("SELECT * FROM (SELECT text, count(*) AS n FROM sales GROUP BY text) WHERE text LIKE '%x%'")) == ([("x", 8)], [ROWS])
    texts = "SELECT * FROM (SELECT text, count(*) AS n FROM sales GROUP BY text) WHERE text"
    assert run(session.sql(f"{texts} <> 'none'")) == ([("5", 192), ("x", 8)], [ROWS])
    assert run(session.sql(f"{texts} LIKE '%5%'")) == ([("5", 192)], [ROWS])
    assert run(session.sql(f"{texts} = 'x'")) == ([("x", 8)], [8])


ABOVE = {
    # Without the other groups, these would give other rows.
    "a_limit_between": (f"SELECT day FROM (SELECT * FROM ({DAILY}) ORDER BY day LIMIT 3) WHERE day = 5", []),
    "a_window_between": (f"SELECT place FROM (SELECT day, row_number() OVER (ORDER BY day) AS place FROM ({DAILY})) WHERE day = 5", [(6,)]),
    # A row without a partner is one because of rows that the condition drops.
    "a_full_join": (
        "SELECT a.day, b.day FROM (SELECT DISTINCT day FROM sales WHERE day < 24) a FULL JOIN (SELECT day + 23 AS day FROM days WHERE day < 3) b"
        " ON a.day = b.day WHERE a.day IS NULL OR a.day < 2", [(0, None), (1, None), (None, 24), (None, 25)]),
    "the_side_that_gets_nulls": (
        "SELECT count(*) FROM sales a LEFT JOIN (SELECT DISTINCT day FROM sales) b ON a.day = b.day WHERE b.day IS NULL OR b.day = 5", [(16,)]),
    "that_side_if_it_is_the_larger_one": (
        f"SELECT a.day, b.day FROM days a LEFT JOIN ({DAILY}) b ON a.day = b.day WHERE b.day IS NULL OR b.day = 5", [(24, None), (5, 5)]),
    # No sale has day 24, but some have no day at all, and then nobody knows.
    "not_in": (f"SELECT day FROM days WHERE day = 24 AND day NOT IN (SELECT day FROM ({DAILY}))", []),
    "not_exists": (f"SELECT day FROM days WHERE day = 24 AND NOT EXISTS (SELECT 1 FROM ({DAILY}) d WHERE d.day = days.day)", [(24,)]),
    # This count is a row without any input, so what holds for the input says nothing about it.
    "a_count_of_nothing": (
        f"SELECT c.n, d.day FROM (SELECT count(*) AS n FROM sales WHERE false) c JOIN ({DAILY}) d ON c.n = d.day", [(0, 0)]),
    # Not a key.
    "an_aggregate": (f"SELECT day FROM ({DAILY}) WHERE total = {DAY_5[1]}", [(5,)]),
}


@pytest.mark.parametrize("name", ABOVE)
def test_a_condition_stays_where_it_would_change_the_rows(session, name):
    sql, rows = ABOVE[name]
    assert run(session.sql(sql))[0] == rows


def test_one_group_of_both_zeros_stays_one(session):
    # atan2 tells 0.0 from -0.0. The group shows one of them, and either all of its rows count or none.
    rows, grouped = run(session.sql("SELECT n FROM (SELECT zero, count(*) AS n FROM sales GROUP BY zero) WHERE atan2(zero, -1.0) = atan2(0.0, -1.0)"))
    assert rows in ([], [(ROWS,)]) and grouped == [ROWS]


def test_a_sum_that_is_too_large_still_fails(session):
    most = decimal.Decimal(10**38 - 1)
    amounts = pa.table({"day": [i % 50 for i in range(ROWS)],
                        "price": pa.array([most if i % 50 == 1 else decimal.Decimal(1) for i in range(ROWS)], pa.decimal128(38, 0))})
    query = session.from_arrow(amounts).group_by("day").agg(qe.col("price").sum().alias("s"))
    with pytest.raises((ValueError, ArithmeticError), match="overflow"):
        query.filter(qe.col("day") == 2).collect()


def test_a_condition_on_an_aggregate_still_guards_one_that_can_fail(session):
    # Day 0 would fail the division, and its total keeps it out.
    rows, _ = run(session.sql(f"SELECT day FROM ({DAILY}) WHERE total <> 700 AND 100 // day = 50"))
    assert rows == [(2,)]


FAILS = {
    # Day 0 fails the division, and so it does above the grouping.
    "the_condition": (f"SELECT * FROM ({DAILY}) WHERE 100 // day > 5", "division"),
    # Day 7 has a text that is no number. The query fails for it although it wants another day.
    "what_is_grouped": ("SELECT * FROM (SELECT day, sum(CAST(text AS BIGINT)) AS s FROM sales GROUP BY day) WHERE day = 5", "invalid cast"),
    "a_condition_below": ("SELECT * FROM (SELECT day, count(*) FROM sales WHERE CAST(text AS BIGINT) > 0 GROUP BY day) WHERE day = 5", "invalid cast"),
}


@pytest.mark.parametrize("name", FAILS)
def test_an_error_still_comes(session, name):
    sql, message = FAILS[name]
    with pytest.raises((ValueError, ArithmeticError), match=message):
        session.sql(sql).collect()
