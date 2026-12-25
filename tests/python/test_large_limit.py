"""ORDER BY ... LIMIT with a limit that is too large for a heap. The sort finds a bound in a sample of the rows and drops
those after it. The rows, and which of several equal ones they are, must be those of a stable sort."""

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


def rising(n):
    return list(range(n))


def falling(n):
    return list(range(n, 0, -1))


def few(n):  # Many rows are equal to any bound.
    return [i * 7 % 5 for i in range(n)]


def misleading(n):  # The sample of two batches is every fourth row, and they are the least ones.
    return [i if i % 4 == 2 else 1_000_000 + i for i in range(n)]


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


@pytest.mark.parametrize("shape", [shuffled, rising, falling, few, misleading])
@pytest.mark.parametrize("kind", TYPES)
def test_rows_are_those_of_a_stable_sort(kind, shape):
    for nulls in (False, True):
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


@pytest.mark.parametrize("spill", [False, True])
@pytest.mark.parametrize("shape", [shuffled, falling, few])
def test_memory_depends_on_the_limit(tmp_path, shape, spill):
    """The subquery makes its own texts, 30 MB in all. The query may only take 8 MiB. The rows of falling input all win
    when they come, so the bound has to move on with them. If the first key has few values, the second one decides."""
    values, table = rows_of(shape, "int64", False, 100_000)
    expected = stable(values, False, False)[: HEAP + 1]
    query = f"SELECT id, s FROM (SELECT k, id, lpad(id::VARCHAR, 300, 'x') AS s FROM t) q ORDER BY k, id LIMIT {HEAP + 1}"
    with make_runtime(cpu_threads=1, **({"spill_directory": tmp_path} if spill else {})) as runtime:
        with qe.Session(runtime) as session:
            session.register("t", table)
            result = session.sql(query).collect(memory_limit=8 << 20)
            assert ids(result) == expected
            assert pa.table(result).column("s")[0].as_py() == f"{expected[0]:x>300}"


def test_spilling_goes_on_when_the_bound_drops_nothing(tmp_path):
    """With 4 MiB, a run takes at most 32,768 rows. The sort looks for a bound at 16,384 rows, and again when the run is
    full. More than a tenth of the rows sort before it, so none are dropped, and the run has to be written."""
    values, table = rows_of(falling, "int64", False, 100_000)
    with make_runtime(cpu_threads=1, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        for limit in (3000, 3500, 4000):
            result = session.sql(f"SELECT id FROM t ORDER BY k LIMIT {limit}").collect(memory_limit=4 << 20, profile=True)
            assert ids(result) == stable(values, False, False)[:limit]
            assert result.profile.total_spilled_bytes > 0


@pytest.mark.parametrize("values", [1, 17])
def test_memory_depends_on_the_limit_among_equal_keys(values):
    """Only their place in the input tells these rows apart. An index of all rows would take 6 MiB or more."""
    rows = 200_000
    table = pa.table({"k": [i % values for i in range(rows)], "id": range(rows)})
    expected = [i for k in range(values) for i in range(k, rows, values)][: HEAP + 1]
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=BATCH)))
        result = session.sql(f"SELECT id FROM t ORDER BY k LIMIT {HEAP + 1}").collect(memory_limit=2 << 20)
        assert ids(result) == expected


def test_a_bound_needs_no_memory_for_other_columns():
    """The first search for a bound picks row 2,306 of these, whose text is larger than the memory limit. No such row is
    in the result, and the sort only refers to the texts of a table."""
    rows = 5 * BATCH
    large = "x" * (3 << 20)
    table = pa.table({"k": range(rows), "id": range(rows), "s": [large if 2300 <= i < 2312 else "s" for i in range(rows)]})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=BATCH)))
        result = session.sql(f"SELECT id, s FROM t ORDER BY k LIMIT {HEAP + 1}").collect(memory_limit=2 << 20)
        assert ids(result) == list(range(HEAP + 1))
