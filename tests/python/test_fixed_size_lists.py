# SPDX-License-Identifier: MIT
"""Fixed-size lists of Arrow, such as the vectors of an embedding, come in as lists."""
import polars
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
import quixote.adbc
from runtime_factory import make_runtime

ROWS = 5000
# Every seventh row is null, and Arrow has items for it, too. Here they are no numbers that a result may have.
NUMBERS = pa.array([-1.0 if i // 3 % 7 == 0 else None if i % 11 == 0 else float(i) for i in range(3 * ROWS)], pa.float32())
NULLS = pa.array([i % 7 == 0 for i in range(ROWS)])


def vectors():
    return pa.FixedSizeListArray.from_arrays(NUMBERS, 3, mask=NULLS)


def rows(array):
    return pa.table({"id": pa.array(range(len(array)), pa.int64()), "g": pa.array([i % 50 for i in range(len(array))], pa.int64()), "v": array})


@pytest.fixture
def session():
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as s:
        yield s
    assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("query", [
    "SELECT * FROM t ORDER BY id",
    "SELECT id, len(v) AS n, v[1] AS a, v[3] AS c FROM t WHERE v[2] > 100 ORDER BY id",
    "SELECT v, count(*) AS n FROM t GROUP BY v ORDER BY v, n",
    "SELECT id, x FROM (SELECT id, unnest(v) AS x FROM t) ORDER BY id, x",
    "SELECT a.id, b.v FROM t a JOIN t b ON a.id = b.id + 7 ORDER BY a.id",
    "SELECT g, min(v) AS a, max(v) AS b, any_value(id) IS NOT NULL AS c FROM t GROUP BY g ORDER BY g",
    "SELECT id, CAST(v AS DOUBLE[]) AS v FROM t ORDER BY v DESC, id LIMIT 20",
    "SELECT v FROM t UNION ALL SELECT [1::FLOAT] ORDER BY 1",
])
def test_queries_answer_as_for_lists(session, query):
    fixed = vectors()
    lists = pa.array(fixed.to_pylist(), pa.list_(pa.float32()))
    # The second half of a table is a slice of the same buffers, and does not begin at a multiple of eight.
    halves = pa.chunked_array([fixed.slice(0, 2501), fixed.slice(2501)])
    answer = pa.table(session.sql(query, tables={"t": rows(halves)}).collect())
    answer.validate(full=True)
    assert answer.to_pylist() == pa.table(session.sql(query, tables={"t": rows(lists)}).collect()).to_pylist()


def test_the_result_is_a_list_that_arrow_can_turn_back(session):
    fixed = vectors()
    answer = pa.table(session.from_arrow(rows(fixed)).sort("id").collect())
    assert answer.schema.field("v").type == pa.list_(pa.float32())
    assert answer["v"].combine_chunks().cast(fixed.type).to_pylist() == fixed.to_pylist()


def test_polars_arrays(session):
    frame = polars.DataFrame({"v": [[1.0, 2.0], None, [3.0, None]]}, schema={"v": polars.Array(polars.Float32, 2)})
    assert pa.table(session.sql("SELECT v FROM f", tables={"f": frame}).collect())["v"].to_pylist() == [[1, 2], None, [3, None]]


def test_items_of_other_layouts_and_nested_lists(session):
    texts = pa.array(["a", None, "a text that is longer than a view", "b"], pa.string_view())
    pairs = pa.FixedSizeListArray.from_arrays(texts, 2)
    table = pa.table({
        "pairs": pairs,
        "halves": pa.FixedSizeListArray.from_arrays(pa.array([1.5, -2, 0, 4], pa.float16()), 2),
        "nested": pa.FixedSizeListArray.from_arrays(pa.FixedSizeListArray.from_arrays(pa.array(range(8), pa.int8()), 2), 2),
        "within": pa.StructArray.from_arrays([pairs], ["p"]),
        "nothing": pa.array([[], None], pa.list_(pa.int32(), 0)),
    })
    assert pa.table(session.from_arrow(table).collect()).to_pylist() == table.to_pylist()


def test_parquet_files_that_arrow_wrote(session, tmp_path):
    table = rows(vectors())
    pq.write_table(table, tmp_path / "arrow.parquet", row_group_size=999)
    read = pa.table(session.scan_parquet(tmp_path / "arrow.parquet").sort("id").collect())
    assert read.schema.field("v").type == pa.list_(pa.float32())
    assert read.to_pylist() == table.to_pylist()
    session.from_arrow(table).sink_parquet(tmp_path / "quixote.parquet")
    assert pq.read_table(tmp_path / "quixote.parquet").sort_by("id").to_pylist() == table.to_pylist()


def test_adbc_stores_them_as_lists():
    table = rows(vectors()).slice(3, 100)
    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        assert cursor.adbc_ingest("t", table.to_reader(max_chunksize=9), mode="create") == 100
        cursor.execute("SELECT * FROM t ORDER BY id")
        assert cursor.fetch_arrow_table().to_pylist() == table.to_pylist()
