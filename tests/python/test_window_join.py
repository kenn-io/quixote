"""A window join gives each row aggregates over the rows of its series around its time."""
import os
import random
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

START = datetime(2026, 3, 2, 14, 30, tzinfo=timezone.utc)
MINUTE = timedelta(minutes=1)


def stamps(minutes):
    return pa.array([START + m * MINUTE for m in minutes], pa.timestamp("us", "UTC"))


NEWS = pa.table({"id": [1, 2, 3], "sym": ["A", "B", "C"], "ts": stamps([10, 10, 10])})
TRADES = pa.table({"sym": ["A", "B", "A", "A", "A"], "ts": stamps([5, 7, 9, 10, 15]), "size": [100, 7, 50, 1, 1000],
                   "price": [1.0, 5.0, 2.0, 3.0, 9.0], "venue": ["x", "y", "z", None, "x"]})


@pytest.fixture
def session():
    return qe.Session()


def around(session, start, end, closed="both"):
    size, price = qe.col("size"), qe.col("price")
    return session.from_arrow(NEWS).window_join(
        session.from_arrow(TRADES), size.sum().alias("volume"), qe.count_rows().alias("trades"),
        (price * size).sum().alias("notional"), price.max().alias("high"), qe.col("venue").last_value().alias("venue"),
        on="ts", by="sym", start=start, end=end, closed=closed)


def test_before_and_after_events(session):
    before = around(session, -5 * MINUTE, 0, "left").collect().to_arrow().to_pydict()
    assert before == {**NEWS.to_pydict(), "volume": [150, 7, None], "trades": [2, 1, 0], "notional": [200.0, 35.0, None],
                      "high": [2.0, 5.0, None], "venue": ["z", "y", None]}
    after = around(session, 0, 5 * MINUTE, "left").collect().to_arrow().to_pydict()
    assert (after["trades"], after["volume"], after["venue"]) == ([1, 0, 0], [1, None, None], [None, None, None])


def test_the_least_and_the_greatest_nested_value(session):
    left = pa.table({"k": ["a", "b", "c", "d"], "ts": stamps([10] * 4)})
    right = pa.table({"k": ["a", "a", "a", "a", "b"], "ts": stamps([4, 6, 9, 10, 8]), "l": [[0], [3, 1], [1, 9], None, None],
                      "s": [{"x": 9}, {"x": 2}, {"x": None}, None, {"x": 1}], "n": [1, 2, 3, 4, 5]})
    values = [qe.col("l").min().alias("low"), qe.col("n").sum().alias("n"), qe.col("l").max().alias("high"), qe.col("s").min().alias("s"), qe.col("s").max().alias("most")]
    joined = session.from_arrow(left).window_join(session.from_arrow(right), *values, on="ts", by="k", start=-5 * MINUTE, end=0)
    got = joined.collect().to_arrow()
    # A missing field is greater than any other.
    assert got.drop_columns(["ts"]).to_pydict() == {"k": ["a", "b", "c", "d"], "low": [[1, 9], None, None, None], "n": [9, 5, None, None], "high": [[3, 1], None, None, None],
                                                    "s": [{"x": 2}, {"x": 1}, None, None], "most": [{"x": None}, {"x": 1}, None, None]}
    assert got.schema.field("low").type == right.schema.field("l").type and got.schema.field("s").type == right.schema.field("s").type
    query = session.from_arrow(left).window_join(session.from_arrow(right), *values, on="ts", by="k", start=-5 * MINUTE, end=0)
    assert query.select("k", "high").collect().to_arrow()["high"].to_pylist() == [[3, 1], None, None, None]


@pytest.mark.parametrize("closed, trades, volume", [("both", 4, 1151), ("left", 3, 151), ("right", 3, 1051), ("none", 2, 51)])
def test_end_points(session, closed, trades, volume):
    first = around(session, -5 * MINUTE, 5 * MINUTE, closed).select("trades", "volume").collect().to_arrow().to_pylist()[0]
    assert first == {"trades": trades, "volume": volume}


@pytest.mark.parametrize("start, end, closed, rows", [
    # Half a second lies between two rows of a column in seconds, so it does not matter whether it counts.
    (0, (500, "millisecond"), "left", [10]), (0, (500, "millisecond"), "both", [10]), ((-1500, "millisecond"), 0, "none", [9]),
    ((-1500, "millisecond"), 0, "right", [9, 10]), ((-500, "millisecond"), (1500, "millisecond"), "none", [10, 11]),
    (0, (1, "second"), "left", [10]), ((-1, "second"), (1, "second"), "none", [10]), ((-1, "second"), (1, "second"), "both", [9, 10, 11]),
])
def test_a_limit_between_two_times(session, start, end, closed, rows):
    left = pa.table({"t": pa.array([10], pa.timestamp("s", "UTC"))})
    right = pa.table({"t": pa.array([8, 9, 10, 11, 12], pa.timestamp("s", "UTC")), "x": [8, 9, 10, 11, 12]})
    query = session.from_arrow(left).window_join(session.from_arrow(right), qe.col("x").min().alias("low"), qe.col("x").max().alias("high"),
                                                 qe.count_rows().alias("n"), on="t", start=start, end=end, closed=closed)
    assert query.select("low", "high", "n").collect().to_arrow().to_pylist() == [{"low": rows[0], "high": rows[-1], "n": len(rows)}]


@pytest.mark.parametrize("closed, n", [("both", 2), ("left", 1), ("right", 1), ("none", 0)])
def test_dates(session, closed, n):
    days = pa.table({"d": pa.array([20000, 20001, 20002], pa.date32())})
    query = session.from_arrow(days.slice(1, 1)).window_join(session.from_arrow(days), qe.count_rows().alias("n"), on="d", start=(-1, "day"), end=0, closed=closed)
    assert query.collect().to_arrow()["n"].to_pylist() == [n]


def test_no_distance_reaches_beyond_all_times(session):
    ends = pa.table({"t": pa.array([-2**63, 2**63 - 1], pa.timestamp("ns", "UTC")), "x": [1, 2]})

    def count(start, end):
        query = session.from_arrow(ends).window_join(session.from_arrow(ends), qe.count_rows().alias("n"), on="t", start=start, end=end)
        return query.collect().to_arrow()["n"].to_pylist()
    assert count((18446744074, "second"), None) == count((300000, "day"), None) == [0, 0]
    assert count(None, (-18446744074, "second")) == [0, 0]
    assert count((18446744073, "second"), None) == [1, 0]


def test_columns_may_have_any_name(session):
    left = pa.table({name: [1] for name in ("key0", "key0_right", "key1", "value0", "value0_right", "value0_right_")})
    right = pa.table({"k": [1], "t": [1], "x": [5]})
    query = session.from_arrow(left).window_join(session.from_arrow(right), qe.col("x").sum().alias("volume"), left_by="key0", right_by="k",
                                                 left_on="key1", right_on="t", start=0, end=0)
    assert query.collect().to_arrow().to_pylist() == [{**{name: 1 for name in left.column_names}, "volume": 5}]


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")
@pytest.mark.parametrize("threads", [1, 4])
def test_computed_values_of_rows_from_files(tmp_path, threads):
    """The rows come from many row groups at once, and what the functions read is computed with them. Whatever else
    happens to the rows before, the join is the same as with a table in memory."""
    rows = [{"k": n % 3, "t": n // 9, "v": n * 7 % 11, "w": float(n)} for n in range(72)]
    pq.write_table(pa.Table.from_pylist(rows), tmp_path / "r.parquet", row_group_size=4)
    session = qe.Session(qe.Runtime(cpu_threads=threads))
    session.register("left", pa.table({"k": [n % 3 for n in range(12)], "t": [n // 2 for n in range(12)]}))
    scan, v, w = session.scan_parquet(tmp_path / "r.parquet"), qe.col("v"), qe.col("w")
    rights = {"all": scan, "filtered": scan.filter(v > 4), "computed": scan.select("k", "t", (v + 1).alias("v"), "w"),
              "limited": scan.limit(50), "sorted": scan.sort("w", descending=True).limit(40),
              "grouped": scan.group_by(["k", "t"], [v.sum().alias("v"), w.max().alias("w")])}
    for name, right in rights.items():
        session.register("kept", right.sort("w").collect().to_arrow())
        results = [session.sql("SELECT * FROM left").window_join(
            source, (v * 2 - w).sum().alias("a"), (v + w).last_value().alias("b"), w.max().alias("c"), qe.count_rows().alias("n"),
            on="t", by="k", start=-2, end=1).collect().to_arrow().to_pylist() for source in (right, session.sql("SELECT * FROM kept"))]
        if name == "sorted":  # The last of several rows at one time is another one there.
            for row in (*results[0], *results[1]): del row["b"]
        assert results[0] == results[1], name
        assert any(row["n"] for row in results[0])


def test_open_sides_and_explain(session):
    assert around(session, None, 0).select("trades").collect().to_arrow().to_pydict() == {"trades": [3, 1, 0]}
    query = around(session, (1, "minute"), None).select("trades")
    assert query.explain().startswith("window join (")
    assert query.collect().to_arrow().to_pydict() == {"trades": [1, 0, 0]}


def test_errors(session):
    news, trades = session.from_arrow(NEWS), session.from_arrow(TRADES)
    volume = qe.col("size").sum().alias("volume")
    with pytest.raises(ValueError, match="closed must be"):
        news.window_join(trades, volume, on="ts", by="sym", start=0, end=0, closed="neither")
    with pytest.raises(ValueError, match="one time column on each side"):
        news.window_join(trades, volume, by="sym", start=0, end=0)
    with pytest.raises(ValueError, match="fixed length, not months"):
        news.window_join(trades, volume, on="ts", by="sym", start=(-1, "month"), end=0)
    with pytest.raises(TypeError):
        news.window_join(trades, volume, on="ts", by="sym")


@pytest.mark.parametrize("seed", range(3))
def test_floating_point_statistics_and_distinct_values(seed):
    """Long windows over data in no order, against a plain computation for each row."""
    pick = random.Random(seed)
    right = [(pick.choice("ABC"), pick.randrange(300), pick.choice([None, pick.gauss(0, 1), pick.gauss(0, 1)]), pick.choice(["x", "y", "z"]))
             for _ in range(900)]
    left = [(pick.choice("ABCD"), pick.randrange(300)) for _ in range(200)]
    session = qe.Session()
    a = session.from_arrow(pa.table({"k": [r[0] for r in left], "t": [r[1] for r in left]}))
    b = session.from_arrow(pa.table({"k": [r[0] for r in right], "t": [r[1] for r in right],
                                     "x": pa.array([r[2] for r in right], pa.float64()), "s": [r[3] for r in right]}))
    x = qe.col("x")
    result = a.window_join(b, x.avg().alias("mean"), x.stddev().alias("std"), x.min().alias("low"),
                           qe.col("s").count_distinct().alias("kinds"), on="t", by="k", start=-40, end=10).collect().to_arrow()
    for (k, t), row in zip(left, result.to_pylist()):
        rows = [r for r in right if r[0] == k and t - 40 <= r[1] <= t + 10]
        values = [r[2] for r in rows if r[2] is not None]
        mean = sum(values) / len(values) if values else None
        std = (sum((v - mean) ** 2 for v in values) / (len(values) - 1)) ** 0.5 if len(values) > 1 else None
        assert row["mean"] == pytest.approx(mean, rel=1e-9) and row["std"] == pytest.approx(std, rel=1e-9)
        assert row["low"] == min(values, default=None) and row["kinds"] == len({r[3] for r in rows})
