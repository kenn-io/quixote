"""`first` and `last` with an order take one row among several with equal keys by its place in the source, however many threads
read it. After a join, a grouping or a union no place is promised, so nothing here tests one. More orders are in
tests/sql/groupings/first_last_ties.test."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

ROWS = pa.table({"g": [n * 7 % 5 for n in range(240)], "t": [None if n % 11 == 3 else n // 40 for n in range(240)], "v": range(240)})


@pytest.mark.parametrize("source", ["stream", pytest.param("files", marks=pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected"))])
def test_ties_take_the_place_of_the_row(tmp_path, source):
    if source == "files":
        for n in range(3):
            pq.write_table(ROWS.slice(n * 80, 80), tmp_path / f"{n}.parquet", row_group_size=6)
    v, session = qe.col("v"), qe.Session(qe.Runtime(cpu_threads=8))
    # `v` grows with the place.
    orders = {"by t": (["t"], ["t", "v"]), "null first": ([qe.SortKey("t", nulls_first=True)], [qe.SortKey("t", nulls_first=True), "v"])}
    aggregates = [getattr(v, end)(order_by=order).alias(f"{end} {name} {i}")
                  for end in ("first", "last") for name, both in orders.items() for i, order in enumerate(both)]
    for _ in range(3):
        rows = (session.scan_parquet(sorted(tmp_path.glob("*.parquet"))) if source == "files" else
                session.from_arrow(pa.RecordBatchReader.from_batches(ROWS.schema, ROWS.to_batches(max_chunksize=7))))
        result = pa.table(rows.group_by("g").agg(*aggregates).collect())
        assert result.num_rows == 5
        for column in result.column_names[1::2]:
            assert result[column].to_pylist() == result[column[:-1] + "1"].to_pylist(), column


@pytest.mark.parametrize("end", ["first", "last"])
def test_an_order_is_needed(end):
    take = getattr(qe.col("v"), end)
    for arguments in ({}, {"order_by": None}):
        with pytest.raises(TypeError, match=rf"write {end}\(order_by=.*any_value\(\)"):
            take(**arguments)
    with pytest.raises(ValueError, match=f"{end} requires an order"):
        take(order_by=[])


def test_two_groupings_that_share_a_stream():
    """The stream is read once and its rows are kept for both. A key that is a list is computed in a step of its own, where
    the last batch is done before the one with the long text."""
    rows = [{"g": n % 2, "t": n // 48, "v": n, "s": "y" * 400_000 if n == 88 else "z"} for n in range(96)]
    batches = pa.Table.from_batches(pa.Table.from_pylist(rows).to_batches(max_chunksize=4))
    key = "[g + length(replace(repeat(s, 20), 'y', 'ab')) * 0]"
    arm = f"(SELECT {key} AS k, max(g) AS g, first(v ORDER BY t) AS a, last(v ORDER BY t) AS b, max({{function}}(s)) AS m FROM c GROUP BY {key})"
    statement = f"SELECT x.g, x.a, x.b, x.m, y.a AS c, y.b AS d, y.m AS n FROM {arm.format(function='upper')} AS x JOIN {arm.format(function='lower')} AS y ON x.g = y.g ORDER BY x.g"
    session = qe.Session(qe.Runtime(cpu_threads=8))
    for _ in range(5):
        session.register("c", session.from_arrow(batches).filter(qe.col("v") > 1))
        assert session.sql(statement).collect().to_arrow().to_pylist() == [
            {"g": 0, "a": 2, "b": 94, "m": "Z", "c": 2, "d": 94, "n": "z"}, {"g": 1, "a": 3, "b": 95, "m": "Z", "c": 3, "d": 95, "n": "z"}]
