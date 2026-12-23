"""An as-of join gives each row the nearest earlier or later row of its series, however either table is ordered."""
import os
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

START = datetime(2026, 3, 2, 14, 30, tzinfo=timezone.utc)


def at(second):
    return START + timedelta(seconds=second)


def stamps(seconds):
    return pa.array([None if s is None else at(s) for s in seconds], pa.timestamp("us", "UTC"))


TRADES = pa.table({"sym": ["A", "A", "B", "A", "C"], "ts": stamps([1, 5, 5, 9, 9]), "price": [10.0, 11.0, 50.0, 12.0, 70.0]})
# By time with the symbols mixed, and two quotes of A at the same time.
QUOTES = pa.table({"sym": ["A", "B", "A", "A", "B"], "ts": stamps([0, 2, 5, 5, 6]), "bid": [9.5, 49.0, 10.5, 10.6, 49.5],
                   "source": ["x", None, "y", "z", "x"]})


@pytest.fixture
def session():
    return qe.Session()


def test_quotes_for_trades(session):
    trades, quotes = session.from_arrow(TRADES), session.from_arrow(QUOTES)
    joined = trades.asof_join(quotes, "ts", by="sym")
    assert joined.collect().to_arrow().to_pydict() == {
        **TRADES.to_pydict(), "sym_right": ["A", "A", "B", "A", None], "ts_right": [at(0), at(5), at(2), at(5), None],
        "bid": [9.5, 10.6, 49.0, 10.6, None], "source": ["x", "z", None, "z", None]}
    assert joined.explain().startswith("as-of join (")


@pytest.mark.parametrize("options, bids", [
    ({"strict": True}, [9.5, 9.5, 49.0, 10.6, None]),
    ({"within": timedelta(seconds=3)}, [9.5, 10.6, 49.0, None, None]),
    ({"within": timedelta(microseconds=2_999_999)}, [9.5, 10.6, None, None, None]),
    ({"within": (3, "second")}, [9.5, 10.6, 49.0, None, None]),
    ({"direction": "forward"}, [10.5, 10.5, 49.5, None, None]),
    ({"direction": "forward", "strict": True}, [10.5, None, 49.5, None, None]),
    ({"direction": "forward", "within": timedelta(seconds=1)}, [None, 10.5, 49.5, None, None]),
])
def test_options(session, options, bids):
    joined = session.from_arrow(TRADES).asof_join(session.from_arrow(QUOTES), "ts", by="sym", **options)
    assert joined.select("bid").collect().to_arrow().to_pydict() == {"bid": bids}


def test_names_differ_and_keys_can_be_absent(session):
    renamed = QUOTES.rename_columns(["ticker", "at", "bid", "source"])
    by_key = session.from_arrow(TRADES).asof_join(session.from_arrow(renamed), left_on="ts", right_on="at",
                                                  left_by="sym", right_by="ticker")
    assert by_key.collect().to_arrow().to_pydict()["bid"] == [9.5, 10.6, 49.0, 10.6, None]
    alone = session.from_arrow(TRADES).asof_join(session.from_arrow(renamed), left_on="ts", right_on="at")
    assert alone.collect().to_arrow().to_pydict()["bid"] == [9.5, 10.6, 10.6, 49.5, 49.5]


def test_payload_types(session):
    right = pa.table({"t": [1, 2, 3], "flag": [True, None, False], "small": pa.array([1, 2, None], pa.int8()),
                      "text": ["one", "", None], "list": [[1], None, [2, 3]],
                      "decimal": pa.array([1, None, 3], pa.decimal128(12, 2)), "day": pa.array([1, 2, 3], pa.date32())})
    joined = session.from_arrow(pa.table({"t": [3, 0, 2, 1]})).asof_join(session.from_arrow(right), "t").collect().to_arrow().to_pydict()
    rows = right.to_pydict()
    for name in right.column_names[1:]:
        assert joined[name] == [rows[name][2], None, rows[name][1], rows[name][0]]


def test_errors(session):
    trades, quotes = session.from_arrow(TRADES), session.from_arrow(QUOTES)
    with pytest.raises(ValueError, match="one time column on each side"):
        trades.asof_join(quotes, by="sym")
    with pytest.raises(ValueError, match="direction must be"):
        trades.asof_join(quotes, "ts", direction="nearest")
    with pytest.raises(ValueError, match="fixed length, not months"):
        trades.asof_join(quotes, "ts", within=(1, "month"))
    with pytest.raises(TypeError, match="the time of a series must be"):
        trades.asof_join(trades, "price")
    with pytest.raises(TypeError, match="a series key must be"):
        trades.asof_join(trades, "ts", by="price")


needs_parquet = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")


@pytest.fixture(scope="module")


def files(tmp_path_factory):
    """Many row groups with narrow ranges of `key` and `t`, so that a filter on either would skip some."""
    path = tmp_path_factory.mktemp("asof")
    rows = range(4000)
    left = pa.table({"key": [i // 1000 for i in rows], "t": [i % 1000 for i in rows], "n": rows})
    # Series 1 ends long before the last time on the left, and series 3 has no rows.
    right = pa.table({"key": [0, 0, 1, 1, 2], "t": [400, 600, 10, 20, 999], "v": [1, 2, 3, 4, 5]})
    pq.write_table(left, path / "left.parquet", row_group_size=100)
    pq.write_table(right, path / "right.parquet", row_group_size=2)
    return path


def expected(key, t):
    series = {0: [(400, 1), (600, 2)], 1: [(10, 3), (20, 4)], 2: [(999, 5)]}.get(key, [])
    return next((v for time, v in reversed(series) if time <= t), None)


@needs_parquet
def test_no_row_is_skipped_by_its_time(session, files):
    """A match can lie far from the row, and rows without one stay. So neither side may be cut to the
    range of the other's times, as a join does with its equality keys."""
    left, right = session.scan_parquet(files / "left.parquet"), session.scan_parquet(files / "right.parquet")
    rows = left.asof_join(right, "t", by="key").select("key", "t", "n", "v").collect().to_arrow().to_pydict()
    assert rows["n"] == list(range(4000))
    assert rows["v"] == [expected(k, t) for k, t in zip(rows["key"], rows["t"])]


@needs_parquet
def test_filters_and_other_stages_around_it(session, files):
    left, right = session.scan_parquet(files / "left.parquet"), session.scan_parquet(files / "right.parquet")
    joined = left.filter(qe.col("t") >= 500).asof_join(right.filter(qe.col("v") != 2), "t", by="key")
    counts = joined.group_by("v").agg(qe.count_rows().alias("rows")).sort("v").collect().to_arrow().to_pydict()
    assert counts == {"v": [1, 4, 5, None], "rows": [500, 500, 1, 999]}
    late = joined.filter(qe.col("v") == 5).select("n").collect().to_arrow().to_pydict()
    assert late == {"n": [2999]}


@needs_parquet
def test_below_another_join_and_a_union(session, files):
    left, right = session.scan_parquet(files / "left.parquet"), session.scan_parquet(files / "right.parquet")
    joined = left.asof_join(right, "t", by="key").select("n", "v")
    names = session.from_arrow(pa.table({"v": [1, 5], "name": ["one", "five"]}))
    both = joined.union_all(joined).join(names, on="v").group_by("name").agg(qe.count_rows().alias("rows"))
    assert both.sort("name").collect().to_arrow().to_pydict() == {"name": ["five", "one"], "rows": [2, 400]}
