"""A program can keep many results open and read them in any order, also with one thread."""
import random

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 200_000


@pytest.fixture
def session():
    # Four queries reserve all of it.
    with make_runtime(cpu_threads=4, memory_limit="128 MiB") as runtime, qe.Session(runtime, query_memory_limit="32 MiB") as session:
        session.register("t", pa.table({"x": range(ROWS)}))
        yield session


def read_in_any_order(results, read):
    """Reads all results to their end, and returns how many rows each one gave."""
    order, rows, left = random.Random(1), dict.fromkeys(range(len(results)), 0), list(range(len(results)))
    while left:
        number = order.choice(left)
        if got := read(results[number]):
            rows[number] += got
        else:
            left.remove(number)
    return list(rows.values())


def test_many_streams(session):
    orders = ["ORDER BY y % 7", "", "", ""]  # A sort holds its rows until they are read.
    streams = [session.sql(f"SELECT x + {number} AS y FROM t {orders[number % 4]}").stream() for number in range(12)]
    first = [next(stream).num_rows for stream in streams]
    assert session.sql("SELECT 1 AS one").collect().num_rows == 1
    rows = read_in_any_order(streams, lambda stream: batch.num_rows if (batch := next(stream, None)) else 0)
    assert [a + b for a, b in zip(first, rows)] == [ROWS] * 12


def test_many_cursors():
    adbc = pytest.importorskip("quixote.adbc")
    pytest.importorskip("adbc_driver_manager")
    settings = {"quixote.memory_limit": str(128 << 20), "quixote.query_memory_limit": str(32 << 20)}
    with adbc.connect(db_kwargs=settings) as connection:
        cursors = []
        for number in range(12):
            cursors.append(connection.cursor())
            cursors[-1].execute(f"SELECT range + {number} AS y FROM range({ROWS})")
            assert cursors[-1].fetchone() == (number,)
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            assert cursor.fetchall() == [(1,)]
        assert read_in_any_order(cursors, lambda cursor: len(cursor.fetchmany(20_000))) == [ROWS - 1] * 12
        for cursor in cursors:
            cursor.close()
