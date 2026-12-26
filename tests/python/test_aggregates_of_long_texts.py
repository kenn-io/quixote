"""Aggregates that compute or decode long texts take fewer rows at a time, so that many threads need no more memory than
a few. The texts are only there to be counted, compared or measured: what an aggregate keeps of them is short.

All threads together have a quarter of the limit in the making over a table, and an eighth over a file. So each query
fits however the threads are scheduled. Where 16 threads each take a whole batch, the queries need more than the limit.
"""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

LETTERS, ROWS, BATCH = 4096, 5120, 256


def text(i):
    return chr(97 + i % 26) * LETTERS


@pytest.fixture(scope="module", params=[1, 3, 16])
def runtime(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as rt:
        yield rt


@pytest.fixture(scope="module")
def data():
    return pa.table({"i": pa.array(range(ROWS), pa.int64()), "s": [text(i) for i in range(ROWS)], "w": [f"w{i}" for i in range(ROWS)]})


@pytest.fixture(scope="module")
def table(data):
    """20 batches. If a text is doubled, a batch builds 2 MiB."""
    return pa.Table.from_batches(data.to_batches(max_chunksize=BATCH))


@pytest.fixture(scope="module", params=["dictionary", "plain"])
def file(request, data, tmp_path_factory):
    """A batch of a row group decodes 4 MiB."""
    path = tmp_path_factory.mktemp("texts") / f"{request.param}.parquet"
    pq.write_table(data, path, row_group_size=1024, use_dictionary=request.param == "dictionary")
    return path


def run(runtime, query, limit, table=None, file=None):
    with qe.Session(runtime) as session:
        source = table if file is None else session.scan_parquet(file)
        result = pa.table(session.sql(query, tables={"t": source}).collect(memory_limit=limit))
    return sorted(tuple(row.values()) for row in result.to_pylist())


def by_key(value):
    return sorted((k, value([i for i in range(ROWS) if i % 7 == k])) for k in range(7))


QUERIES = {
    "a filter": ("SELECT count(*) AS n FROM t WHERE length(concat(s, s)) > 5 AND i % 4 <> 1", lambda: [(ROWS * 3 // 4,)]),
    "a value": ("SELECT sum(length(concat(s, s))) AS n FROM t", lambda: [(2 * LETTERS * ROWS,)]),
    "a greatest text": ("SELECT max(upper(s)) AS x, min(i) AS i FROM t", lambda: [(text(25).upper(), 0)]),
    "a filter before groups": ("SELECT i % 7 AS k, count(*) AS n FROM t WHERE length(concat(s, s)) > 5 GROUP BY k", lambda: by_key(len)),
    "a value of groups": ("SELECT i % 7 AS k, max(length(concat(s, s)) + i) AS n FROM t GROUP BY k", lambda: by_key(lambda own: 2 * LETTERS + own[-1])),
    "a key": ("SELECT substr(upper(s), 1, 5) AS k, count(*) AS n FROM t GROUP BY k",
              lambda: [(text(c).upper()[:5], len(range(c, ROWS, 26))) for c in range(26)]),
    "distinct values": ("SELECT count(DISTINCT substr(concat(s, s), 1, 9)) AS n, count(DISTINCT i) AS m FROM t", lambda: [(26, ROWS)]),
    "much longer than the input": ("SELECT sum(length(repeat(w, 2000))) AS n FROM t", lambda: [(2000 * sum(len(f"w{i}") for i in range(ROWS)),)]),
}


@pytest.mark.parametrize("query", QUERIES)
def test_over_a_table(runtime, table, query):
    sql, expected = QUERIES[query]
    assert run(runtime, sql, "8 MiB", table) == expected()


@pytest.mark.parametrize("query", QUERIES)
def test_over_a_file(runtime, file, query):
    sql, expected = QUERIES[query]
    assert run(runtime, sql, "24 MiB", file=file) == expected()


@pytest.mark.parametrize("query,expected", [
    ("SELECT count(*) AS n FROM t WHERE s LIKE '%zz%'", lambda: [(len(range(25, ROWS, 26)),)]),
    ("SELECT s, count(*) AS n FROM t GROUP BY s", lambda: [(text(c), len(range(c, ROWS, 26))) for c in range(26)]),
], ids=["a search", "a long key"])
def test_texts_that_are_only_decoded(runtime, file, query, expected):
    assert run(runtime, query, "24 MiB", file=file) == expected()


def test_a_text_that_gets_longer_than_expected():
    """The expression has one constant of 200 bytes, and each row gets 50 of them. A small batch tells that. The next ones
    would build 20 MB."""
    t = pa.table({"s": ["a" * 50] * 2048})
    t = pa.concat_tables([t.slice(0, 8), t, t])
    query = f"SELECT sum(length(replace(s, 'a', '{'b' * 200}'))) AS n FROM t"
    with make_runtime(cpu_threads=1, io_threads=1) as rt:
        assert run(rt, query, "16 MiB", t) == [(t.num_rows * 50 * 200,)]


def rows_and_batches(threads, query, source, limit, stage, **options):
    with make_runtime(cpu_threads=threads, io_threads=1, **options) as rt, qe.Session(rt) as session:
        source = source if isinstance(source, pa.Table) else session.scan_parquet(source)
        result = session.sql(query, tables={"t": source}).collect(memory_limit=limit, profile=True)
    (op,) = [op for op in result.profile.to_dict()["operators"] if op["name"] == stage]
    return sorted(tuple(row.values()) for row in pa.table(result).to_pylist()), op["rows_in"], op["batches_in"]


@pytest.mark.parametrize("threads", [1, 8])
@pytest.mark.parametrize("query,stage,expected", [
    ("SELECT max(length(repeat(s, c))) AS n FROM t", "GroupBy", [(2_000_000,)]),
    ("SELECT count(*) AS n FROM t WHERE length(repeat(s, c)) > 5", "Filter", [(1,)]),
    ("SELECT c, max(length(repeat(s, c))) AS n FROM t GROUP BY c", "GroupBy", [(1, 2), (1_000_000, 2_000_000)]),
], ids=["value", "filter", "groups"])
@pytest.mark.parametrize("source", ["table", "file"])
def test_batches_get_their_size_back_after_a_long_text(tmp_path, threads, query, stage, expected, source):
    n = 100_000
    t = pa.table({"s": ["ab"] * n, "c": pa.array([1_000_000 if i == n // 2 else 1 for i in range(n)], pa.int64())})
    if source == "file":
        pq.write_table(t, tmp_path / "t.parquet")
        t = tmp_path / "t.parquet"
    rows, taken, batches = rows_and_batches(threads, query, t, "64 MiB", stage)
    # Each thread takes a few small ones.
    assert (rows, taken) == (expected, n) and batches < 20 + 20 * threads


@pytest.mark.parametrize("condition,rows_left", [("", 100_000), ("WHERE i % 5 = 1", 20_000), ("WHERE i % 5000 = 1", 20)])
def test_keys_that_stay_numbers_take_no_room(tmp_path, condition, rows_left):
    """A grouping gets the numbers of the entries. As texts, a batch would have 64 MB."""
    n = 100_000
    pq.write_table(pa.table({"i": pa.array(range(n), pa.int64()), "s": [f"{i // 5 % 20:04}" * 500 for i in range(n)]}), tmp_path / "t.parquet")
    query = f"SELECT substr(k, 1, 4) AS k, n FROM (SELECT s AS k, count(*) AS n FROM t {condition} GROUP BY s)"
    rows, taken, batches = rows_and_batches(8, query, tmp_path / "t.parquet", "8 MiB", "GroupBy")
    assert taken == rows_left and sum(n for _, n in rows) == rows_left
    assert batches < 20


def test_the_rest_of_a_batch_does_not_count_again(tmp_path):
    """A grouping that can go to disk takes only a part of a batch if the texts are long, and then the rest."""
    n = 40_000
    pq.write_table(pa.table({"i": pa.array(range(n), pa.int64()), "s": [f"{i % 20:04}" * 500 for i in range(n)]}), tmp_path / "t.parquet")
    query = "SELECT s, max(length(concat(s, 'x'))) AS x, count(*) AS n FROM t GROUP BY s"
    rows, taken, batches = rows_and_batches(1, query, tmp_path / "t.parquet", "16 MiB", "GroupBy", spill_directory=str(tmp_path))
    assert rows == [(f"{k:04}" * 500, 2001, n // 20) for k in range(20)] and taken == n
    assert batches < 1000
