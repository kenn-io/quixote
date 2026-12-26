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


def latest(left, right, columns):
    """The position of the last right row with the keys of each left row and no later `t`, from a look at all pairs."""
    keys = [tuple(row[c] for c in columns) for row in right.to_pylist()]
    times = right["t"].to_pylist()
    result = []
    for row in left.to_pylist():
        key = tuple(row[c] for c in columns)
        found = [i for i, k in enumerate(keys) if k == key and None not in key and times[i] is not None and times[i] <= row["t"]]
        result.append(max(found, key=lambda i: (times[i], i), default=None))
    return result


KEYS = {
    "bool": pa.array([True, False, None, True], pa.bool_()), "int8": pa.array([-1, 1, None, 127], pa.int8()),
    "uint8": pa.array([255, 1, None, 127], pa.uint8()), "int32": pa.array([-1, 1, None, 7], pa.int32()),
    "uint64": pa.array([2**64 - 1, 1, None, 7], pa.uint64()), "date": pa.array([-1, 1, None, 7], pa.date32()),
    "time": pa.array([0, 1000, None, 7000], pa.time64("ns")), "stamp": pa.array([0, 1000, None, 7000], pa.timestamp("ns")),
    # The empty string is a key like any other, and a zero byte does not end one.
    "text": pa.array(["", "a", None, "a\0b"], pa.string()), "large_text": pa.array(["", "a", None, "ab"], pa.large_string()),
    "bytes": pa.array([b"", b"\0", None, b"\0\0"], pa.binary()),
}


@pytest.mark.parametrize("names", [[name] for name in KEYS] + [["text", "int32"], ["bool", "bytes", "date"]], ids="+".join)
@pytest.mark.parametrize("by_time", [False, True], ids=["mixed", "by_time"])
def test_key_types(session, names, by_time):
    def table(rows, step):
        positions = {name: pa.array([(i * step + n) % 4 for i in range(rows)]) for n, name in enumerate(names)}
        times = [i if by_time else i * 37 % 50 for i in range(rows)]
        return pa.table({**{name: KEYS[name].take(at) for name, at in positions.items()}, "t": times, "n": range(rows)})

    left, right = table(50, 1), table(80, 3)
    joined = session.from_arrow(left).asof_join(session.from_arrow(right), "t", by=names).select("n", "n_right")
    expected = latest(left, right, names)
    assert any(i is None for i in expected) and any(i is not None for i in expected)
    assert joined.collect().to_arrow().to_pydict() == {"n": list(range(50)), "n_right": expected}


@pytest.mark.parametrize("kind", [pa.int8(), pa.uint8(), pa.int16(), pa.uint16(), pa.int32(), pa.uint32(), pa.int64(), pa.uint64(),
                                  pa.date32(), pa.time32("s"), pa.time64("ns"), pa.timestamp("s"), pa.timestamp("ns", "Europe/Berlin")], ids=str)
def test_time_types(session, kind):
    # Numbers with the highest bit set order after the others only if they are read as unsigned.
    top = {pa.uint8(): 200, pa.uint16(): 60_000, pa.uint32(): 4_000_000_000, pa.uint64(): 2**64 - 1}.get(kind, 100)
    right = pa.table({"t": pa.array([top, 3, None, 50], kind), "v": [1, 2, 3, 4]})
    left = pa.table({"t": pa.array([2, 3, 49, 50, top, top - 1], kind)})
    joined = session.from_arrow(left).asof_join(session.from_arrow(right), "t").select("v")
    assert joined.collect().to_arrow().to_pydict() == {"v": [None, 2, 2, 4, 1, 4]}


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
@pytest.mark.parametrize("threads", [1, 4])
def test_rows_at_the_same_time_go_by_their_place_in_the_files(tmp_path, threads):
    """The rows come from many row groups at once. Among those at one time, the last one matches a later row, and
    the first one an earlier row."""
    rows = [{"k": n % 2, "t": n // 48, "n": n} for n in range(96)]
    for file in range(3):
        pq.write_table(pa.Table.from_pylist(rows[file * 32:file * 32 + 32]), tmp_path / f"{file}.parquet", row_group_size=2)
    session = qe.Session(qe.Runtime(cpu_threads=threads))
    quotes = session.scan_parquet(sorted(tmp_path.glob("*.parquet")))
    session.register("trades", pa.table({"k": [0, 1, 0, 1], "t": [0, 0, 1, 1]}))
    trades = session.sql("SELECT * FROM trades")
    inputs = {"all": (quotes, rows), "filtered": (quotes.filter(qe.col("n") % 5 < 2), [r for r in rows if r["n"] % 5 < 2]),
              "limited": (quotes.limit(70), rows[:70]), "computed": (quotes.select("k", "t", (qe.col("n") + 0).alias("n")), rows)}
    for name, (right, source) in inputs.items():
        found = {(k, t): [r["n"] for r in source if (r["k"], r["t"]) == (k, t)] for k in (0, 1) for t in (0, 1)}
        for direction, place in (("backward", -1), ("forward", 0)):
            joined = trades.asof_join(right, "t", by="k", direction=direction).select("k", "t", "n")
            for _ in range(5):
                result = joined.collect().to_arrow().to_pylist()
                assert {(r["k"], r["t"]): r["n"] for r in result} == {key: ns[place] for key, ns in found.items()}, name
    both = trades.asof_join(quotes, "t", by="k").select("n").union_all(trades.asof_join(quotes, "t", by="k", direction="forward").select("n"))
    assert both.collect().to_arrow()["n"].to_pylist() == [46, 47, 94, 95, 0, 1, 48, 49]


@needs_parquet
def test_narrow_decimals_do_not_stay_beside_the_wide_ones(tmp_path):
    """A scan hands on small decimals in four bytes, and the join keeps them in sixteen. It takes no more memory than
    with a limit, where the rows come in order and each batch goes as soon as the next one is there."""
    columns = {f"d{c}": pa.array([n * c for n in range(600)], pa.decimal128(9, 2)) for c in range(40)}
    pq.write_table(pa.table({"t": range(600), **columns}), tmp_path / "r.parquet", row_group_size=20)
    peaks = []
    for limit in (None, 10_000):
        runtime = qe.Runtime(cpu_threads=1)
        session = qe.Session(runtime)
        right = session.scan_parquet(tmp_path / "r.parquet")
        joined = session.from_arrow(pa.table({"t": [599]})).asof_join(right.limit(limit) if limit else right, "t")
        assert joined.collect().to_arrow()["d39"].to_pylist() == [599 * 39]
        peaks.append(runtime.stats()["peak_working_bytes"])
    assert peaks[0] <= peaks[1] * 1.05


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


@needs_parquet
def test_decimals_and_nested_columns_from_files(session, tmp_path):
    """A scan can hand on decimals in fewer bytes than usual, and the join keeps rows of many batches."""
    rows = range(3000)
    pq.write_table(pa.table({"k": [i % 7 for i in rows], "t": [i * 13 % 1000 for i in rows], "n": rows,
                             "price": pa.array([i if i % 5 else None for i in rows], pa.decimal128(9, 2)),
                             "tags": [[str(i), None] if i % 3 else None for i in rows],
                             "pair": [{"a": i, "b": str(i)} for i in rows]}), tmp_path / "t.parquet", row_group_size=256)
    table = pq.read_table(tmp_path / "t.parquet")
    left = table.slice(0, 400)
    joined = session.from_arrow(left).asof_join(session.scan_parquet(tmp_path / "t.parquet"), "t", by="k", strict=True)
    earlier = left.set_column(1, "t", pa.array([t - 1 for t in left["t"].to_pylist()]))
    positions = latest(earlier, table, ["k"])
    result = joined.select("price", "price_right", "tags_right", "pair_right").collect().to_arrow().to_pydict()
    assert result["price"] == left["price"].to_pylist()
    for name in ("price", "tags", "pair"):
        values = table[name].to_pylist()
        assert result[name + "_right"] == [None if i is None else values[i] for i in positions]
