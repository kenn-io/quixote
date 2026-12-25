"""The memory limit of bound streams, whose batches can share their buffers."""
import pyarrow as pa
import pytest

adbc = pytest.importorskip("adbc_driver_manager.dbapi")

N = 4000
TEXTS = [None if i % 7 == 3 else f"text number {i % 500}" for i in range(N)]
COLUMNS = {
    "integers": pa.array(range(N)), "booleans": pa.array([i % 3 == 0 for i in range(N)]), "texts": pa.array(TEXTS), "large texts": pa.array(TEXTS, pa.large_string()),
    "views": pa.array([text and text + " with more than twelve bytes" for text in TEXTS], pa.string_view()), "dictionary": pa.array(TEXTS).dictionary_encode(),
    "lists": pa.array([[i] * (i % 3) for i in range(N)]), "structs": pa.array([{"a": i, "b": str(i)} for i in range(N)]),
}


@pytest.fixture
def cursor():
    import quixote.adbc

    with quixote.adbc.connect(db_kwargs={"quixote.query_memory_limit": str(1 << 20)}) as connection, connection.cursor() as cursor:
        yield cursor


@pytest.mark.parametrize("name", COLUMNS)
def test_slices_of_one_table_count_once(cursor, name):
    """Each slice has the start of the buffer and its own end. Counted for each, 400 slices exceed the limit."""
    table = pa.table({"k": range(N), "x": COLUMNS[name]})
    cursor.adbc_ingest("t", pa.Table.from_batches(table.to_batches(max_chunksize=10)))
    cursor.execute("SELECT * FROM t")
    got = cursor.fetch_arrow_table()
    assert got["k"].to_pylist() == list(range(N)) and got["x"].to_pylist() == COLUMNS[name].to_pylist()


def test_the_same_batch_many_times(cursor):
    batch = pa.record_batch({"x": pa.array(range(1000))})
    cursor.adbc_ingest("t", pa.Table.from_batches([batch] * 300))
    cursor.execute("SELECT count(*), sum(x) FROM t")
    assert cursor.fetchone() == (300_000, 300 * 499_500)


@pytest.mark.parametrize("kind", [pa.int64(), pa.string(), pa.string_view()])
def test_batches_with_memory_of_their_own_count_each(cursor, kind):
    batches = [pa.record_batch({"x": pa.array([i] * 1000).cast(pa.string()).cast(kind) if kind != pa.int64() else pa.array([i] * 1000)}) for i in range(300)]
    with pytest.raises(adbc.Error, match="bound stream exceeds the query memory limit"):
        cursor.adbc_ingest("t", pa.Table.from_batches(batches))


def test_rows_of_parameters_from_slices(cursor):
    cursor.execute("CREATE TABLE t (k BIGINT, x VARCHAR)")
    table = pa.table({"k": range(N), "x": TEXTS}).slice(0, 1000)
    cursor.executemany("INSERT INTO t VALUES (?, ?)", pa.Table.from_batches(table.to_batches(max_chunksize=1)))
    cursor.execute("SELECT count(*), count(x) FROM t")
    assert cursor.fetchone() == (1000, 1000 - table["x"].null_count)
