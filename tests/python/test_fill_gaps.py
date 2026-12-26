"""fill_gaps adds the rows that are missing between the times of a series."""
import random
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

START = datetime(2026, 3, 2, 14, 30, tzinfo=timezone.utc)
MINUTE = timedelta(minutes=1)
SCHEMA = pa.schema([("sym", pa.string()), ("m", pa.timestamp("us", "UTC")), ("close", pa.float64()), ("volume", pa.int64()),
                    ("n", pa.int64())])


def registered(table):
    session = qe.Session()
    session.register("rows", table)
    return session.sql("SELECT * FROM rows")


def fill(rows, carry, zero, within):
    """The meaning of fill_gaps, one row after the other."""
    series, out = {}, [row for row in rows if row["m"] is None]
    for row in rows:
        if row["m"] is not None:
            series.setdefault(row["sym"], []).append(row)
    for sym, own in series.items():
        own.sort(key=lambda row: row["m"])
        last = {}
        for row, after in zip(own, own[1:] + [None]):
            out.append(row)
            last.update({name: (row[name], row["m"]) for name in carry if row[name] is not None})
            at = row["m"] + MINUTE
            while after and at < after["m"]:
                kept = {name: value for name, (value, since) in last.items() if within is None or at - since <= within}
                out.append({**dict.fromkeys(row), **dict.fromkeys(zero, 0), **kept, "sym": sym, "m": at})
                at += MINUTE
    return out


def in_order(rows):
    return sorted(rows, key=lambda row: [(value is None, value) for value in row.values()])


@pytest.mark.parametrize("seed", range(4))
def test_random_bars(tmp_path, seed):
    pick = random.Random(seed)
    for _ in range(12):
        rows = [{"sym": pick.choice(["A", "B", None]), "m": pick.choice([None] + [START + MINUTE * pick.randrange(40)] * 9),
                 "close": pick.choice([None, 1.5, 2.5, 7.0]), "volume": pick.choice([None, 3, 4]), "n": n}
                for n in range(pick.randrange(1, 40))]
        # Files with small groups of rows, as a small table is the work of one thread.
        pq.write_table(pa.Table.from_pylist(rows, SCHEMA), tmp_path / "bars.parquet", row_group_size=5)
        carry, zero = pick.choice([(["close"], ["volume"]), (["close", "volume"], []), ([], [])])
        within = pick.choice([None, 3 * MINUTE])
        session = qe.Session(qe.Runtime(cpu_threads=4))
        filled = session.scan_parquet(tmp_path / "bars.parquet").fill_gaps("m", by="sym", every=MINUTE, carry=carry, zero=zero,
                                                                           within=within)
        assert in_order(filled.to_arrow().to_pylist()) == in_order(fill(rows, carry, zero, within))


def test_series_of_two_columns_and_of_none():
    table = pa.table({"a": [1, 1, 1], "b": ["x", "y", "x"], "t": [0, 5, 2], "v": [1, 2, 3]})
    query = registered(table)
    both = query.fill_gaps("t", by=["a", "b"], every=1, carry="v").sort("b", "t").to_arrow().to_pydict()
    assert both == {"a": [1, 1, 1, 1], "b": ["x", "x", "x", "y"], "t": [0, 1, 2, 5], "v": [1, 1, 3, 2]}
    assert query.fill_gaps("t", every=1, zero="v").sort("t").to_arrow()["v"].to_pylist() == [1, 0, 3, 0, 0, 2]


def test_nested_values_and_metadata():
    schema = pa.schema([pa.field("t", pa.int32()), pa.field("tags", pa.list_(pa.string())),
                        pa.field("place", pa.struct([("x", pa.int64())]), metadata={"unit": "m"})])
    table = pa.Table.from_pylist([{"t": 0, "tags": ["a", None], "place": {"x": 1}}, {"t": 2, "tags": [], "place": None}], schema)
    filled = qe.Session().from_arrow(table).fill_gaps("t", every=1, carry=["tags"]).sort("t").to_arrow()
    assert filled.to_pydict() == {"t": [0, 1, 2], "tags": [["a", None], ["a", None], []], "place": [{"x": 1}, None, None]}
    assert filled.schema.field("t").type == pa.int32() and filled.schema.field("place").metadata == {b"unit": b"m"}


def test_only_the_columns_that_are_read():
    table = pa.table({"t": [0, 3], "next t": [7, 8], "place": [5, 6], "v": [1, 2]})
    query = registered(table).fill_gaps("t", every=1, carry="v")
    assert query.to_arrow().column_names == ["t", "next t", "place", "v"]
    assert query.select("place").to_arrow()["place"].to_pylist() == [5, None, None, 6]
    assert query.select(qe.count_rows()).to_arrow().to_pylist()[0].popitem()[1] == 4
    assert query.filter(qe.col("t") >= 2).select("v").to_arrow()["v"].to_pylist() == [1, 2]
    assert "fill gaps of t" in query.explain()


def test_errors_name_the_series_and_the_times():
    bars = pa.table({"sym": ["A", "A"], "m": pa.array([START, START + 1.5 * MINUTE], pa.timestamp("us"))})
    query = qe.Session().from_arrow(bars)
    with pytest.raises(ValueError, match="2026-03-02 14:30:00 to 2026-03-02 14:31:30 of sym = A is not a whole number of steps"):
        query.fill_gaps("m", by="sym", every=MINUTE).collect()
    with pytest.raises(TypeError):
        query.fill_gaps("m", by="sym")
