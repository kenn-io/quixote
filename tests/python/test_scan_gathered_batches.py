"""Filtered scans gather the few rows they keep of each page before a join reads them."""
import datetime as dt
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="Parquet component not selected")

GROUPS = 150


def write(path, groups, **options):
    with pq.ParquetWriter(path, groups[0].schema, **options) as writer:
        for group in groups:
            writer.write_table(group)


def row(group, i):
    """Row i of a row group. `kept` holds in 0 to 4 rows of each group."""
    n = group * 10 + i
    return {
        "id": n,
        "kept": i < group % 5,
        "small": None if n % 7 == 0 else n % 100,
        "price": None if n % 11 == 0 else Decimal(n * (10**9 if group % 3 == 0 else 1)) / 100,
        "name": None if n % 13 == 0 else "" if n % 5 == 0 else f"name {n}" * (1 + n % 3),
        "day": dt.date(2020, 1, 1) + dt.timedelta(days=n),
        "flag": n % 3 == 0,
    }


SCHEMA = pa.schema({
    "id": pa.int64(), "kept": pa.bool_(), "small": pa.int16(), "price": pa.decimal128(15, 2),
    "name": pa.string(), "day": pa.date32(), "flag": pa.bool_(),
})


@pytest.fixture(scope="module")
def rows():
    return [[row(g, i) for i in range(10)] for g in range(GROUPS)]


@pytest.fixture(scope="module")
def path(tmp_path_factory, rows):
    path = tmp_path_factory.mktemp("gather") / "facts.parquet"
    write(path, [pa.Table.from_pylist(group, SCHEMA) for group in rows])
    return path


@pytest.fixture
def session(path):
    with qe.Runtime(cpu_threads=4, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="1 GiB") as s:
        s.register("ids", pa.table({"key": pa.array(range(GROUPS * 10), pa.int64())}))
        yield s


def is_idle(session):
    stats = session.runtime.stats()
    return stats["working_live_bytes"] == 0 and stats["active_reserved_bytes"] == 0


def joined(session, path):
    """The kept rows, probing a table that has every id. A join written this way probes with its left input."""
    return session.scan_parquet(path).filter(qe.col("kept")).join(
        session.sql("SELECT key FROM ids"), left_on="id", right_on="key")


def test_every_kept_row_reaches_the_join_unchanged(session, path, rows):
    # Grouping by the unique id gives each row back, whatever batch it came in.
    columns = ["small", "price", "name", "day", "flag"]
    result = joined(session, path).group_by("id").agg(
        *[qe.col(c).any_value().alias(c) for c in columns], qe.count_rows().alias("n")).sort("id").collect(profile=True)
    expected = [{"id": r["id"], **{c: r[c] for c in columns}, "n": 1} for group in rows for r in group if r["kept"]]
    assert len(expected) == 300
    assert pa.table(result).to_pylist() == expected
    # 120 of the 150 row groups keep a row. The join must not read a batch for each of them.
    join = next(op for op in result.profile.operators if op["name"] == "HashJoin")
    assert join["batches_in"] < 60


def test_large_batches_pass_between_gathered_ones(tmp_path):
    # The groups with 2,100 rows are too large to gather. They may overtake the small ones, and
    # three groups with 1,900 rows fill a gathered batch.
    sizes = [3, 2100, 1, 1900, 5, 2100, 1900, 2, 4] * 8
    groups, start = [], 0
    for size in sizes:
        groups.append(pa.table({"id": pa.array(range(start, start + size), pa.int64())}))
        start += size
    path = tmp_path / "mixed.parquet"
    write(path, groups)
    with qe.Runtime(cpu_threads=4, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="1 GiB") as s:
        ids = s.from_arrow(pa.table({"key": pa.array(range(start), pa.int64())}))
        result = s.scan_parquet(path).filter(qe.col("id") >= 2).join(ids, left_on="id", right_on="key").select(
            qe.count_rows().alias("n"), qe.col("id").sum().alias("total")).collect()
        assert pa.table(result).to_pylist() == [{"n": start - 2, "total": start * (start - 1) // 2 - 1}]


def test_a_sort_still_breaks_ties_in_file_order(session, path, rows):
    # The sort places batches by their position in the file, so its scan must not combine them.
    result = session.scan_parquet(path).filter(qe.col("kept")).select("id", "flag").sort("flag").collect()
    kept = [r for group in rows for r in group if r["kept"]]
    expected = [r["id"] for r in kept if not r["flag"]] + [r["id"] for r in kept if r["flag"]]
    assert pa.table(result)["id"].to_pylist() == expected


@pytest.mark.parametrize("limit", [1, 7, 40])
def test_the_first_rows_of_a_sort_keep_file_order_among_ties(session, path, rows, limit):
    # Only the sort key is read first. The other columns are fetched for the rows that win.
    result = session.scan_parquet(path).filter(qe.col("kept")).sort("flag").limit(limit).collect()
    kept = [r for group in rows for r in group if r["kept"]]
    expected = [r for r in kept if not r["flag"]] + [r for r in kept if r["flag"]]
    assert pa.table(result).to_pylist() == expected[:limit]


def test_a_small_batch_does_not_keep_a_large_page(tmp_path):
    # Every page ends in 100 rows that all pass the filter. Such a batch is a view of its page, so
    # gathering a few of them would keep more pages than the query's memory limit has room for.
    pages, rows, columns = 40, 8 * 32768 + 100, 6
    ones = pa.array([1] * rows, pa.int64())
    schema = pa.schema([pa.field(f"c{i}", pa.int64(), nullable=False) for i in range(columns)])
    first = pa.array([0] + [1] * (rows - 1), pa.int64())  # one row fails, so statistics cannot settle the filter
    page = pa.table([first] + [ones] * (columns - 1), schema=schema)
    path = tmp_path / "pages.parquet"
    write(path, [page] * pages, use_dictionary=False, data_page_size=4 << 20, max_rows_per_page=rows)
    with qe.Runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="128 MiB") as s:
        one = s.from_arrow(pa.table({"key": pa.array([1], pa.int64())}))
        result = s.scan_parquet(path).filter(qe.col("c0") > 0).join(one, left_on="c1", right_on="key").select(
            qe.count_rows().alias("n"), *[qe.col(f"c{i}").sum().alias(f"c{i}") for i in range(columns)]).collect()
        kept = pages * (rows - 1)
        assert pa.table(result).to_pylist() == [{"n": kept, **{f"c{i}": kept for i in range(columns)}}]


def test_a_query_that_stops_early_leaves_nothing_behind(session, path):
    query = joined(session, path).select("flag").distinct().limit(1)
    for _ in range(20):
        result = pa.table(query.collect())
        assert result.num_rows == 1
        del result
        assert is_idle(session)


def test_an_error_after_the_join_leaves_nothing_behind(session, path):
    query = joined(session, path).filter(qe.col("name") != "").group_by("flag").agg(
        qe.col("name").cast(qe.Type.int32).sum().alias("total"))
    for _ in range(20):
        with pytest.raises(ValueError, match="cannot be converted to int32"):
            query.collect()
        assert is_idle(session)
