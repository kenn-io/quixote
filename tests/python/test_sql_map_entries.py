"""Arrow and Parquet can name the two parts of a map as they like. map_entries() always calls them key and value."""
import os
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe


@pytest.fixture
def maps():
    tag, rank = pa.field("tag", pa.string(), nullable=False), pa.field("rank", pa.int64())
    entries = pa.StructArray.from_arrays([pa.array(["a", "b", "c"]), pa.array([1, None, 3])], fields=[tag, rank])
    ends = pa.array([0, 2, 2, 3], pa.int32())
    return pa.table({"m": pa.Array.from_buffers(pa.map_(tag, rank), 3, [None, ends.buffers()[1]], children=[entries])})


@pytest.mark.parametrize("source", ["arrow", "parquet"])
def test_entries_have_the_same_names_from_every_source(maps, source, tmp_path):
    assert str(maps.schema.field("m").type) == "map<string ('tag'), int64 ('rank')>"
    session = qe.Session()
    table = "maps"
    if source == "arrow":
        session.register("maps", maps)
    elif not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    else:
        pq.write_table(maps, tmp_path / "maps.parquet")
        table = f"'{tmp_path / 'maps.parquet'}'"
    got = pa.table(session.sql(f"SELECT map_entries(m) AS e, [x.value FOR x IN map_entries(m)] AS v, map_entries(m)[1].key AS k, map_from_entries(map_entries(m)) AS m FROM {table}").collect())
    assert got["e"].to_pylist() == [[{"key": "a", "value": 1}, {"key": "b", "value": None}], [], [{"key": "c", "value": 3}]]
    assert got["v"].to_pylist() == [[1, None], [], [3]]
    assert got["k"].to_pylist() == ["a", None, "c"]
    assert got["m"].to_pylist() == maps["m"].to_pylist()


def test_names_that_differ_only_in_their_case_are_two_fields():
    entries = pa.StructArray.from_arrays([pa.array([1, 3]), pa.array([2, 4])], ["a", "A"])
    session = qe.Session()
    session.register("pairs", pa.table({"l": pa.ListArray.from_arrays(pa.array([0, 2], pa.int32()), entries)}))
    assert pa.table(session.sql("SELECT map_from_entries(l) AS m FROM pairs").collect())["m"].to_pylist() == [[(1, 2), (3, 4)]]
