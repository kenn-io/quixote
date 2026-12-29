"""An as-of join gives each row the nearest earlier or later row of its series: its arguments and errors in Python. The native tests
asof_join_test and series_types_test check the rows for every type and order."""
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pyarrow as pa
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


def test_options(session):
    for options, bids in [
            ({"strict": True}, [9.5, 9.5, 49.0, 10.6, None]), ({"within": timedelta(seconds=3)}, [9.5, 10.6, 49.0, None, None]),
            ({"within": timedelta(microseconds=2_999_999)}, [9.5, 10.6, None, None, None]), ({"within": (3, "second")}, [9.5, 10.6, 49.0, None, None]),
            ({"direction": "forward"}, [10.5, 10.5, 49.5, None, None]), ({"direction": "forward", "strict": True}, [10.5, None, 49.5, None, None]),
            ({"direction": "forward", "within": timedelta(seconds=1)}, [None, 10.5, 49.5, None, None])]:
        joined = session.from_arrow(TRADES).asof_join(session.from_arrow(QUOTES), "ts", by="sym", **options)
        assert joined.select("bid").collect().to_arrow().to_pydict() == {"bid": bids}, options


def test_names_differ_and_keys_can_be_absent(session):
    renamed = QUOTES.rename_columns(["ticker", "at", "bid", "source"])
    by_key = session.from_arrow(TRADES).asof_join(session.from_arrow(renamed), left_on="ts", right_on="at",
                                                  left_by="sym", right_by="ticker")
    assert by_key.collect().to_arrow().to_pydict()["bid"] == [9.5, 10.6, 49.0, 10.6, None]
    alone = session.from_arrow(TRADES).asof_join(session.from_arrow(renamed), left_on="ts", right_on="at")
    assert alone.collect().to_arrow().to_pydict()["bid"] == [9.5, 10.6, 10.6, 49.5, 49.5]


def test_a_right_input_larger_than_the_memory(tmp_path):
    rows = 20000
    quotes = pa.table({
        "sym": [f"S{i * 7 % 11}" for i in range(rows)], "ts": stamps(i * 7919 % rows for i in range(rows)), "bid": range(rows),
        "sizes": [None if i % 5 == 0 else [i, None, -i] for i in range(rows)], "venue": [{"id": i, "name": f"venue {i}"} for i in range(rows)],
        "fee": pa.array([None if i % 3 == 0 else Decimal(i) / 100 for i in range(rows)], pa.decimal128(12, 2)), "firm": [i % 2 == 0 for i in range(rows)]})
    trades = pa.table({"n": range(3000), "sym": [f"S{i % 13}" for i in range(3000)], "ts": stamps(i * 31 % rows for i in range(3000)),
                       "tags": [[f"tag {i}"] for i in range(3000)]})
    with qe.Runtime(cpu_threads=2, spill_directory=os.path.realpath(tmp_path)) as runtime, qe.Session(runtime) as session:
        joined = session.from_arrow(trades).asof_join(session.from_arrow(quotes), "ts", by="sym")
        expected = joined.collect().to_arrow()
        assert expected["n"].to_pylist() == list(range(3000)) and expected["bid"].null_count > 400
        batches = []
        with joined.stream(memory_limit="600 KiB") as stream:
            batches.extend(pa.record_batch(batch) for batch in stream)
        assert runtime.stats()["total_spilled_bytes"] > 0
        assert pa.Table.from_batches(batches).to_pydict() == expected.to_pydict()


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
