"""ORDER BY ... LIMIT with a limit that is too large for a heap. The sort finds a bound in a sample of the rows and drops
those after it. The rows, and which of several equal ones they are, must be those of a stable sort.

The native tests sort_test and spill_test shrink the sizes and cover most cases with some dozens of rows. The tests here
use the real sizes, and files."""

import decimal
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

HEAP = 2048  # One thread keeps a heap up to this limit, and several do up to 8,192.
BATCH = 8192


def shuffled(n):
    values = list(range(n))
    random.Random(1).shuffle(values)
    return values


def falling(n):
    return list(range(n, 0, -1))


def few(n):  # Many rows are equal to any bound.
    return [i * 7 % 5 for i in range(n)]


TYPES = {
    "int64": lambda v: pa.array(v, pa.int64()),
    "double": lambda v: pa.array([None if x is None else x * 0.5 for x in v], pa.float64()),
    "decimal": lambda v: pa.array(v, pa.decimal128(30, 0)),
    "text": lambda v: pa.array([None if x is None else f"key{x:08}" for x in v]),
}


def rows_of(shape, kind, nulls, rows):
    values = shape(rows)
    if nulls:
        values = [None if i % 9 == 0 else v for i, v in enumerate(values)]
    table = pa.table({"k": TYPES[kind](values), "id": pa.array(range(rows))})
    return values, pa.Table.from_batches(table.to_batches(max_chunksize=BATCH))


def stable(values, descending, nulls_first, second=False):
    there = [i for i, v in enumerate(values) if v is not None]
    none = [i for i, v in enumerate(values) if v is None]
    if second:
        there.reverse()
        none.reverse()
    there.sort(key=lambda i: values[i], reverse=descending)
    return none + there if nulls_first else there + none


def ids(result):
    return pa.table(result).column("id").to_pylist()


@pytest.mark.parametrize("kind", TYPES)
def test_rows_are_those_of_a_stable_sort(kind):
    for shape, nulls in [(shuffled, False), (few, True)]:
        values, table = rows_of(shape, kind, nulls, 5 * BATCH)
        with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
            session.register("t", table)
            for descending, nulls_first, second in [(False, False, False), (True, True, True), (True, False, True)]:
                expected = stable(values, descending, nulls_first, second)
                order = f"k {'DESC' if descending else 'ASC'} NULLS {'FIRST' if nulls_first else 'LAST'}{', id DESC' if second else ''}"
                for limit in (HEAP + 1, 3000, 15_000):
                    query = f"SELECT id FROM t ORDER BY {order} LIMIT {limit}"
                    assert ids(session.sql(query).collect()) == expected[:limit], query


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("kind", ["int64", "text"])
def test_file_whose_scan_drops_rows_too(tmp_path, kind, workers):
    limit = HEAP + 1 if workers == 1 else 8193
    for shape in (shuffled, falling, few):
        values, table = rows_of(shape, kind, True, 7 * limit)
        pq.write_table(table, tmp_path / "t.parquet", row_group_size=limit, data_page_size=4096)
        with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
            session.register("t", session.scan_parquet(tmp_path / "t.parquet"))
            for descending in (False, True):
                query = f"SELECT id FROM t ORDER BY k {'DESC' if descending else 'ASC'} NULLS LAST LIMIT {limit}"
                assert ids(session.sql(query).collect()) == stable(values, descending, False)[:limit], (shape, query)


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("as_integer", [False, True])
@pytest.mark.parametrize("workers", [1, 4])
def test_file_whose_decimals_have_two_widths(tmp_path, workers, as_integer):
    """The reader keeps decimals in 4 bytes if a row group has only small ones, and in 8 bytes otherwise. The large ones
    here are 2^31 or more in their lowest 4 bytes, which alone would be a negative number."""
    group = 5000
    values = [2**33 + 2**31 + i % 700 for i in range(group)] + [i % 900 for i in range(group)]
    table = pa.table({"d": pa.array([decimal.Decimal(v) for v in values], pa.decimal128(18, 0)), "id": range(2 * group)})
    for part in (table, pa.concat_tables([table.slice(group), table.slice(0, group)])):
        pq.write_table(part, tmp_path / "t.parquet", row_group_size=group, store_decimal_as_integer=as_integer)
        with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
            session.register("t", session.scan_parquet(tmp_path / "t.parquet"))
            for descending in (False, True):
                order = "DESC" if descending else "ASC"
                for limit in (3, HEAP + 1, 6000):
                    # The id decides among equal values, because the two orders of the file tell them apart differently.
                    expected = sorted(range(2 * group), key=lambda i: (-values[i] if descending else values[i], i))[:limit]
                    query = f"SELECT id FROM t ORDER BY d {order}, id LIMIT {limit}"
                    assert ids(session.sql(query).collect()) == expected, query
                    query = f"SELECT d FROM t ORDER BY d {order} LIMIT {limit}"
                    got = pa.table(session.sql(query).collect()).column("d").to_pylist()
                    assert got == [values[i] for i in expected], query
