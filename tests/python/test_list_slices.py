# SPDX-License-Identifier: MIT
"""Slices of list columns whose items Quixote converts: only the items of the slice are converted."""

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")
adbc = pytest.importorskip("quixote.adbc")

VIEWS = pa.string_view()
CODES = pa.dictionary(pa.int32(), pa.string())


def rows(count):
    return [None if i % 7 == 3 else [f"item {i} {j}" for j in range(i % 4)] for i in range(count)]


COLUMNS = {
    "list": lambda n: pa.array(rows(n), pa.list_(VIEWS)),
    "large list": lambda n: pa.array(rows(n), pa.large_list(CODES)),
    "list in list": lambda n: pa.array([[row, row] for row in rows(n)], pa.list_(pa.list_(VIEWS))),
    "list in record": lambda n: pa.array([{"n": i, "v": row} for i, row in enumerate(rows(n))],
                                         pa.struct([("n", pa.int64()), ("v", pa.list_(CODES))])),
    "records in list": lambda n: pa.array([row and [{"n": len(x), "v": x} for x in row] for row in rows(n)],
                                          pa.list_(pa.struct([("n", pa.int64()), ("v", VIEWS)]))),
    "list in fixed-size list": lambda n: pa.array([[row, None] for row in rows(n)], pa.list_(pa.list_(VIEWS), 2)),
    "map": lambda n: pa.array([row and [(x, x) for x in row] for row in rows(n)], pa.map_(pa.string(), VIEWS)),
}


@pytest.mark.parametrize("name", COLUMNS)
def test_slices_keep_their_rows(name):
    column = COLUMNS[name](100)
    for offset, length in [(0, 100), (0, 5), (1, 99), (50, 9), (61, 1), (99, 1), (100, 0)]:
        part = column.slice(offset, length)
        got = pa.table(qe.from_arrow(pa.table({"v": part})).collect())["v"]
        got.validate(full=True)
        assert got.to_pylist() == part.to_pylist(), (offset, length)


def test_a_table_in_many_batches_keeps_its_rows():
    table = pa.table({name: build(100) for name, build in COLUMNS.items()})
    batches = table.to_batches(max_chunksize=9)
    assert len(batches) == 12
    got = pa.table(qe.from_arrow(pa.RecordBatchReader.from_batches(table.schema, batches)).collect())
    assert got.to_pylist() == table.to_pylist()


@pytest.mark.parametrize("name", COLUMNS)
def test_a_small_slice_needs_little_memory(name):
    # All rows need more than the limit.
    column = COLUMNS[name](20_000)
    options = {"quixote.query_memory_limit": str(400_000)}
    with adbc.connect(db_kwargs=options) as connection, connection.cursor() as cursor:
        with pytest.raises(Exception, match="memory limit"):
            cursor.adbc_ingest("everything", pa.record_batch({"v": column}))
        cursor.adbc_ingest("part", pa.record_batch({"v": column.slice(10_000, 10)}))
        cursor.execute("SELECT v FROM part")
        assert cursor.fetch_arrow_table()["v"].to_pylist() == column.slice(10_000, 10).to_pylist()
