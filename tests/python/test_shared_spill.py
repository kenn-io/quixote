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


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("query", [
    f"{PART} SELECT * FROM p WHERE n <= (SELECT max(n) - 5 FROM p) ORDER BY id",
    f"{PART} SELECT a.id, b.text, b.list, b.pair FROM p a JOIN p b ON a.n = b.n + 1 WHERE a.id % 10 = 0 ORDER BY a.id",
    f"{PART} SELECT (SELECT count(*) FROM p) AS n, (SELECT count(*) FROM p WHERE flag) AS flags, (SELECT sum(price) FROM p) AS s",
    f"{PART} SELECT id, text FROM p WHERE n > (SELECT avg(n) FROM p) AND text IS NOT NULL ORDER BY id LIMIT 50",
], ids=["all columns", "join", "counts", "limit"])
def test_same_rows_as_in_memory(rows, query, workers, tmp_path):
    expected, _ = run(rows, query, tmp_path, workers, "256 MiB")
    actual, spilled = run(rows, query, tmp_path, workers, "2 MiB" if "avg" in query or "count" in query else "3 MiB")
    assert spilled and actual.equals(expected)
    assert actual.schema.equals(expected.schema, check_metadata=True)


def test_metadata_of_the_columns(rows, tmp_path):
    named = rows.replace_schema_metadata({"origin": "test"}).cast(pa.schema(
        [field.with_metadata({"unit": field.name}) for field in rows.schema], metadata={"origin": "test"}))
    query = f"{PART} SELECT id, text, pair FROM p WHERE n < (SELECT max(n) FROM p) ORDER BY id"
    expected, _ = run(named, query, tmp_path, 2, "256 MiB")
    actual, spilled = run(named, query, tmp_path, 2, "3 MiB")
    assert spilled and actual.equals(expected, check_metadata=True)
    assert actual.schema.field("text").metadata == {b"unit": b"text"}
