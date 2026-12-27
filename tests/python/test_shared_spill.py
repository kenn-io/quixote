"""A part of a query that several readers share can go to disk."""
import datetime
import os
from decimal import Decimal

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 20_000


def table():
    """All kinds of columns, some values null, in batches of different sizes, one of them empty."""
    def some(values):
        return [None if i % 7 == 3 else value for i, value in enumerate(values)]
    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False), pa.field("number", pa.float64()), pa.field("text", pa.string()),
        pa.field("flag", pa.bool_()), pa.field("day", pa.date32()), pa.field("price", pa.decimal128(12, 2)),
        pa.field("list", pa.list_(pa.int64())), pa.field("pair", pa.struct([("a", pa.int64()), ("b", pa.string())])),
    ])
    rows = pa.table([
        list(range(ROWS)), some(i / 8 for i in range(ROWS)), some("ä" * (i % 5) + str(i % 100) for i in range(ROWS)),
        some(i % 3 == 0 for i in range(ROWS)), some(datetime.date(2020, 1, 1 + i % 28) for i in range(ROWS)),
        some(Decimal(i) / 100 for i in range(ROWS)), some(list(range(i % 4)) for i in range(ROWS)),
        some({"a": i, "b": "x" * (i % 6)} for i in range(ROWS)),
    ], schema=schema)
    return pa.concat_tables([rows.slice(0, 333), rows.slice(0, 0), rows.slice(333, 12_000), rows.slice(12_333)])


@pytest.fixture(scope="module")
def rows():
    return table()


def run(rows, query, tmp_path, workers, limit):
    with make_runtime(cpu_threads=workers, io_threads=2, spill_directory=os.path.realpath(tmp_path)) as runtime, \
            qe.Session(runtime, query_memory_limit=limit) as session:
        session.register("t", rows)
        result = pa.table(session.sql(query).collect())
        stats = runtime.stats()
    assert stats["spilled_bytes"] == 0
    return result, stats["total_spilled_bytes"]


# The rows of a window with tied keys, or of a LIMIT, must be the same for all readers.
PART = "WITH p AS (SELECT *, row_number() OVER (ORDER BY id) AS n FROM t)"


def test_same_rows_as_in_memory(rows, tmp_path, subtests):
    for query, limit in [
        (f"{PART} SELECT * FROM p WHERE n <= (SELECT max(n) - 5 FROM p) ORDER BY id", "3 MiB"),
        (f"{PART} SELECT a.id, b.text, b.list, b.pair FROM p a JOIN p b ON a.n = b.n + 1 WHERE a.id % 10 = 0 ORDER BY a.id", "3 MiB"),
        (f"{PART} SELECT (SELECT count(*) FROM p) AS n, (SELECT count(*) FROM p WHERE flag) AS flags, (SELECT sum(price) FROM p) AS s", "2 MiB"),
        (f"{PART} SELECT id, text FROM p WHERE n > (SELECT avg(n) FROM p) AND text IS NOT NULL ORDER BY id LIMIT 50", "2 MiB"),
    ]:
        for workers in (1, 4):
            with subtests.test(query=query, workers=workers):
                expected, _ = run(rows, query, tmp_path, workers, "256 MiB")
                actual, spilled = run(rows, query, tmp_path, workers, limit)
                assert spilled and actual.equals(expected)
                assert actual.schema.equals(expected.schema, check_metadata=True)


def test_batches_of_a_stream_count(tmp_path):
    # Nobody but the query holds a batch of a stream. So keeping it takes memory, also of columns that the query
    # does not change.
    schema = pa.schema([("id", pa.int64()), ("text", pa.string())])
    batches = (pa.record_batch([list(range(i, i + 1000)), ["x" * 300] * 1000], schema=schema)
               for i in range(0, ROWS, 1000))
    with make_runtime(cpu_threads=4, io_threads=2, spill_directory=os.path.realpath(tmp_path)) as runtime, \
            qe.Session(runtime, query_memory_limit="5 MiB") as session:
        stream = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches))
        query = "SELECT (SELECT max(id) + 1 FROM t) AS n, (SELECT sum(length(text)) FROM t) AS s"
        assert pa.table(session.sql(query, tables={"t": stream}).collect()).to_pylist() == [{"n": ROWS, "s": ROWS * 300}]
        assert runtime.stats()["total_spilled_bytes"] > ROWS * 300


def test_a_batch_larger_than_the_limit(tmp_path):
    # The table has one batch. Its rows are copied a part at a time, on their way to the disk.
    rows = pa.table({"id": pa.array(range(ROWS), pa.int64()), "text": ["x" * 300] * ROWS})
    query = "WITH p AS (SELECT * FROM t LIMIT 19000) SELECT (SELECT max(id) FROM p) AS n, (SELECT sum(length(text)) FROM p) AS s"
    result, spilled = run(rows, query, tmp_path, 4, "5 MiB")
    assert result.to_pylist() == [{"n": 18_999, "s": 19_000 * 300}] and spilled > 19_000 * 300


@pytest.mark.parametrize("mib", [11, 12, 15, 16])
def test_large_batches_are_written_before_more_come_in(tmp_path, mib):
    # A batch of 4 MiB stays in memory until the last of its 8 rows is on disk. If a new row came in with each write,
    # these would need as much again.
    batch = pa.record_batch({"text": [letter * (512 << 10) for letter in "abcdefgh"]})
    query = "WITH p AS (SELECT text FROM t LIMIT 1000) SELECT count(*) AS n FROM p WHERE text < 'c' UNION ALL SELECT sum(length(text)) FROM p"
    result, spilled = run(pa.Table.from_batches([batch] * 10), query, tmp_path, 1, f"{mib} MiB")
    assert result.to_pylist() == [{"n": 20}, {"n": 80 * (512 << 10)}] and spilled


def test_metadata_of_the_columns(rows, tmp_path):
    named = rows.replace_schema_metadata({"origin": "test"}).cast(pa.schema(
        [field.with_metadata({"unit": field.name}) for field in rows.schema], metadata={"origin": "test"}))
    query = f"{PART} SELECT id, text, pair FROM p WHERE n < (SELECT max(n) FROM p) ORDER BY id"
    expected, _ = run(named, query, tmp_path, 2, "256 MiB")
    actual, spilled = run(named, query, tmp_path, 2, "3 MiB")
    assert spilled and actual.equals(expected, check_metadata=True)
    assert actual.schema.field("text").metadata == {b"unit": b"text"}
