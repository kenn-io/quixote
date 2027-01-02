"""fill_gaps adds the rows that are missing between the times of a series: its arguments and errors in Python. The native test
fill_gaps_test checks the rows for every type and order."""
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pytest

import quixote as qe

START = datetime(2026, 3, 2, 14, 30, tzinfo=timezone.utc)
MINUTE = timedelta(minutes=1)


def registered(table):
    session = qe.Session()
    session.register("rows", table)
    return session.sql("SELECT * FROM rows")


def test_bars_of_a_minute():
    times = pa.array([START, START + 3 * MINUTE, START + MINUTE], pa.timestamp("us", "UTC"))
    bars = registered(pa.table({"m": times, "close": [1.5, 2.5, None], "volume": [3, 4, 5]}))
    for every, within, close in [(MINUTE, None, [1.5, None, 1.5, 2.5]), ((60, "second"), MINUTE, [1.5, None, None, 2.5])]:
        filled = bars.fill_gaps("m", every=every, carry="close", zero=["volume"], within=within).sort("m").to_arrow().to_pydict()
        assert filled == {"m": [START + m * MINUTE for m in range(4)], "close": close, "volume": [3, 5, 0, 4]}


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


def test_errors_name_the_series_and_the_times():
    bars = pa.table({"sym": ["A", "A"], "m": pa.array([START, START + 1.5 * MINUTE], pa.timestamp("us"))})
    query = qe.Session().from_arrow(bars)
    with pytest.raises(ValueError, match="2026-03-02 14:30:00 to 2026-03-02 14:31:30 of sym = A is not a whole number of steps"):
        query.fill_gaps("m", by="sym", every=MINUTE).collect()
    with pytest.raises(TypeError):
        query.fill_gaps("m", by="sym")
