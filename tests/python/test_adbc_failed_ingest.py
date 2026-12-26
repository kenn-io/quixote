"""After an adbc_ingest that failed, a cursor runs the next statement, also if its text is the same as before."""
import pyarrow as pa
import pytest

adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
import quixote.adbc as qadbc  # noqa: E402

X = pa.schema([("x", pa.int64())])
MODES = ["create", "append", "replace", "create_append"]


@pytest.fixture
def conn():
    options = {"quixote.cpu_threads": "2", "quixote.query_memory_limit": str(1 << 20)}
    with qadbc.connect(db_kwargs=options) as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"x": [1, 2, 3]}))
        cur.execute("CREATE TABLE log (n BIGINT)")
        cur.execute("INSERT INTO log VALUES (1)")
        yield conn


def breaks_midway():
    yield pa.record_batch([[1]], schema=X)
    raise RuntimeError("the source is gone")


def too_large():
    for _ in range(4):
        yield pa.record_batch([range(1 << 16)], schema=X)


def rows(conn, table):
    with conn.cursor() as cur:
        cur.execute(f"SELECT * FROM {table}")
        return [row[0] for row in cur.fetchall()]


def fail_to_ingest(cur, batches, mode):
    # In mode "create" the table is a new one, so that only the data is at fault.
    with pytest.raises(adbc_dbapi.Error, match="bound stream"):
        cur.adbc_ingest("fresh" if mode == "create" else "t", pa.RecordBatchReader.from_batches(X, batches()), mode=mode)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("batches", [breaks_midway, too_large])
@pytest.mark.parametrize("sql, parameters, want", [
    ("SELECT count(*) FROM t", None, [(3,)]),
    ("SELECT x FROM t WHERE x > ?", (2,), [(3,)]),
])
def test_the_same_query(conn, sql, parameters, want, batches, mode):
    with conn.cursor() as cur:
        for _ in range(2):
            cur.execute(sql, parameters)
            assert cur.fetchall() == want
            fail_to_ingest(cur, batches, mode)
        cur.execute(sql, parameters)
        assert cur.fetchall() == want


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("batches", [breaks_midway, too_large])
def test_the_same_insert(conn, batches, mode):
    insert = "INSERT INTO log VALUES (?)"
    with conn.cursor() as cur:
        cur.executemany(insert, [(2,), (3,)])
        fail_to_ingest(cur, batches, mode)
        cur.executemany(insert, [(4,), (5,)])
        cur.execute(insert, (6,))
    # The rows are in their own table, and not in the one that the ingest was for.
    assert rows(conn, "log") == [1, 2, 3, 4, 5, 6]
    assert rows(conn, "t") == [1, 2, 3]
    with pytest.raises(adbc_dbapi.Error, match="fresh"):
        rows(conn, "fresh")


def test_the_next_ingest(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM t")
        fail_to_ingest(cur, breaks_midway, "append")
        assert cur.adbc_ingest("t", pa.table({"x": [4]}), mode="append") == 1
        cur.execute("SELECT count(*) FROM t")
        assert cur.fetchall() == [(4,)]


def test_a_query_after_data_that_is_no_table(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM t")
        with pytest.raises(TypeError):
            cur.adbc_ingest("t", 5, mode="append")
        cur.execute("SELECT count(*) FROM t")
        assert cur.fetchall() == [(3,)]
