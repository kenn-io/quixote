"""Scans of Parquet files give stages with long texts fewer rows at a time.

A dictionary page is small, but a batch of its rows is not. Each row group here needs more than the limit if all of its
rows are taken at once, which one thread alone would do. With the change, all threads together have an eighth of the
limit in the making, beside a page and a dictionary for each.
"""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

LIMIT = "12 MiB"
LETTERS, ROWS, GROUP = 4096, 16384, 4096  # 16 MiB a row group.


@pytest.fixture(scope="module", params=[1, 8])
def runtime(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as rt:
        yield rt


@pytest.fixture(scope="module")
def one_thread():
    with make_runtime(cpu_threads=1, io_threads=1) as rt:
        yield rt


def text(i):
    return chr(97 + i % 26) * LETTERS


def short(i):
    return f"w{i % 90}"


def write(path, make=text, rows=ROWS, kind=pa.string(), **options):
    data = pa.table({"i": pa.array(range(rows), pa.int64()), "s": pa.array([make(i) for i in range(rows)], kind)})
    pq.write_table(data, path, **{"row_group_size": GROUP, **options})
    return path


@pytest.fixture(scope="module")
def dictionary(tmp_path_factory):
    return write(tmp_path_factory.mktemp("texts") / "dictionary.parquet")


def run(runtime, query, path, limit=LIMIT, **tables):
    with qe.Session(runtime) as session, \
            session.sql(query, tables={"t": session.scan_parquet(path), **tables}).stream(memory_limit=limit) as stream:
        return [pa.record_batch(batch) for batch in stream]


def rows(batches):
    return [tuple(row.values()) for batch in batches for row in batch.to_pylist()]


STAGES = {
    "nothing": ("s", "", text),
    "one text": ("concat(s, s)", "", lambda i: text(i) * 2),
    "for a number": ("length(concat(s, s, s, s))", "", lambda i: 4 * LETTERS),
    "its own length": ("length(s)", "", lambda i: LETTERS),
    "after a filter": ("concat(s, 'x')", "WHERE i % 4 <> 1", lambda i: text(i) + "x" if i % 4 != 1 else None),
    "by a filter": ("s", "WHERE i % 64 <> 1", lambda i: text(i) if i % 64 != 1 else None),
    "only in a filter": ("i", "WHERE length(concat(s, s, s)) > 5", lambda i: i),
    "in a struct": ("struct_pack(a := s, b := i)", "", lambda i: {"a": text(i), "b": i}),
}


def check(runtime, path, value="s", condition="", expected=text, limit=LIMIT, n=ROWS):
    # Without an ORDER BY: the rows of a file keep their order.
    want = [(i, x) for i in range(n) if (x := expected(i)) is not None]
    assert rows(run(runtime, f"SELECT i, {value} AS x FROM t {condition}", path, limit)) == want


@pytest.mark.parametrize("stage", STAGES)
def test_dictionary_pages(runtime, dictionary, stage):
    check(runtime, dictionary, *STAGES[stage])


def test_before_other_stages(runtime, dictionary):
    few = pa.table({"i": pa.array(range(0, ROWS, 16), pa.int64())})
    got = run(runtime, "SELECT a.i, x FROM (SELECT i, concat(s, 'x') AS x FROM t) AS a JOIN few USING (i)", dictionary, "16 MiB", few=few)
    assert sorted(rows(got)) == [(i, text(i) + "x") for i in range(0, ROWS, 16)]
    got = run(runtime, "SELECT i, concat(s, 'x') AS x FROM t LIMIT 700 OFFSET 5333", dictionary)
    assert rows(got) == [(i, text(i) + "x") for i in range(5333, 6033)]


def test_a_footer_without_the_size_of_the_texts(runtime, dictionary, tmp_path):
    """As older writers leave it. Then the entries of the dictionary tell how long the texts are."""
    duckdb = pytest.importorskip("duckdb")
    path = tmp_path / "t.parquet"
    duckdb.sql(f"COPY (SELECT * FROM read_parquet('{dictionary}')) TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE {GROUP})")
    check(runtime, path)
    check(runtime, path, *STAGES["after a filter"])


def test_texts_that_get_longer(runtime, tmp_path):
    """The first batches say nothing about later row groups, and neither do other files."""
    make = lambda i: text(i) if i // GROUP in (1, 3) else short(i)
    check(runtime, write(tmp_path / "t.parquet", make), "concat(s, 'x')", "", lambda i: make(i) + "x")
    files = tmp_path / "files"
    files.mkdir()
    data = pq.read_table(tmp_path / "t.parquet")
    for f in range(4):
        pq.write_table(data.slice(f * GROUP, GROUP), files / f"{f}.parquet")
    check(runtime, str(files / "*.parquet"), "concat(s, 'x')", "", lambda i: make(i) + "x")


@pytest.mark.parametrize("encoding,limit", [("PLAIN", "28 MiB"), ("DELTA_LENGTH_BYTE_ARRAY", "28 MiB"), ("DELTA_BYTE_ARRAY", "44 MiB")])
@pytest.mark.parametrize("kind", [pa.string(), pa.large_string(), pa.binary()], ids=str)
def test_large_pages(one_thread, tmp_path, encoding, limit, kind):
    """A page has 14 MiB of texts, and the last encoding is decoded as a whole. All of its rows would take 28 MiB more."""
    make = lambda i: None if i % 7 == 3 else text(i).encode() if kind == pa.binary() else text(i)
    options = dict(use_dictionary=False, column_encoding={"s": encoding}, data_page_size=1 << 30, write_batch_size=GROUP)
    path = write(tmp_path / "t.parquet", make, 2 * GROUP, kind, **options)
    assert rows(run(one_thread, "SELECT i, s, CASE WHEN i >= 0 THEN s END AS x FROM t", path, limit)) == [
        (i, make(i), make(i)) for i in range(2 * GROUP)]


@pytest.mark.parametrize("encoding", ["PLAIN", "RLE_DICTIONARY", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"])
@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("long_first", [False, True])
def test_long_texts_at_one_end_of_a_page(runtime, tmp_path, encoding, nulls, version, long_first):
    """The page has 8 MiB of texts, all of them in 2,048 of its 32,768 rows. Nothing but the texts themselves tells where."""
    n = 32768
    at = lambda i: i if long_first else n - 1 - i
    make = lambda i: None if nulls and i % 5 == 2 else text(i) if at(i) < 2048 else short(i)
    options = dict(row_group_size=n, max_rows_per_page=n, data_page_size=1 << 30, write_batch_size=n, data_page_version=version)
    options |= dict(use_dictionary=True) if encoding == "RLE_DICTIONARY" else dict(use_dictionary=False, column_encoding={"s": encoding})
    path = write(tmp_path / "t.parquet", make, n, **options)
    got = run(runtime, "SELECT i, s || s AS x FROM t", path, "28 MiB")
    assert rows(got) == [(i, None if make(i) is None else make(i) * 2) for i in range(n)]


@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("index", [False, True])
def test_pages_without_a_needed_row(runtime, tmp_path, dictionary, index):
    """A filter leaves rows in every tenth page. The others are not loaded, so there are no texts to look at."""
    n, page = 20_000, 100
    make = lambda i: None if i % 7 == 3 else text(i)[:200 + i % 50] if i % 3 else short(i)
    path = write(tmp_path / "t.parquet", make, n, row_group_size=n // 2, max_rows_per_page=page, write_batch_size=page,
                 use_dictionary=dictionary, write_page_index=index)
    # The limit is small enough for a look at each text.
    got = run(runtime, f"SELECT i, s FROM t WHERE i // {page} % 10 = 4 AND i % 11 <> 5", path, "6 MiB")
    assert rows(got) == [(i, make(i)) for i in range(n) if i // page % 10 == 4 and i % 11 != 5]


@pytest.mark.parametrize("threads", [1, 8])
def test_a_row_that_is_too_large_for_a_share(threads, tmp_path):
    """Nobody waits for room here, so it has to be there for every thread. A share is 3 MiB, and a row makes 6 MiB."""
    make = lambda i: chr(97 + i % 26) * (3 << 19)
    path = write(tmp_path / "t.parquet", make, 24, row_group_size=3)
    with make_runtime(cpu_threads=threads, io_threads=1) as runtime:
        got = run(runtime, "SELECT i, concat(s, s) AS x FROM t", path, f"{24 * threads} MiB")
    assert [batch.num_rows for batch in got] == [1] * 24
    assert rows(got) == [(i, make(i) * 2) for i in range(24)]


@pytest.mark.parametrize("columns", ["i", "i, w", "i, s"])
@pytest.mark.parametrize("condition", ["s = 'ok'", "upper(s) = 'OK'"])
def test_a_long_entry_that_no_row_of_the_result_has(one_thread, tmp_path, columns, condition):
    """The mean of the two entries is 1 MiB, but the rows that the filter keeps are short."""
    n = 100_000
    data = pa.table({"i": pa.array(range(n), pa.int64()), "w": [short(i) for i in range(n)], "s": ["-" * (2 << 20)] + ["ok"] * (n - 1)})
    pq.write_table(data, tmp_path / "t.parquet", dictionary_pagesize_limit=1 << 30)
    got = run(one_thread, f"SELECT {columns} FROM t WHERE {condition}", tmp_path / "t.parquet", "64 MiB")
    assert pa.Table.from_batches(got).equals(data.slice(1).select(columns.split(", ")))
    assert len(got) < 300


@pytest.mark.parametrize("threads", [1, 16])
@pytest.mark.parametrize("value,condition", [
    ("repeat(s, c)", "i IN ({at}, {last})"),
    ("s", "length(repeat(s, c)) > 1000 OR i = {last}"),
    ("repeat(s, 1000000)", "i = {at} AND c > 1"),
    ("rpad(s, 500000, '-')", "i = {at} AND c > 1"),
], ids=["long result", "long text in the filter", "large constant", "large padding"])
def test_dropped_rows_are_not_taken_one_by_one(tmp_path, threads, value, condition):
    """As over tables: at most one row of 200,001 makes 1 or 2 MB. The rows before it and behind it are dropped."""
    n = 100_000
    rows_of = lambda begin, count, c: pa.table({"i": pa.array(range(begin, begin + count), pa.int64()), "s": ["ab"] * count, "c": pa.array([c] * count, pa.int64())})
    with pq.ParquetWriter(tmp_path / "t.parquet", rows_of(0, 1, 1).schema) as writer:
        for part in (rows_of(0, n, 1), rows_of(n, 1, 1_000_000), rows_of(n + 1, n, 1)):
            writer.write_table(part, row_group_size=n)
    query = f"SELECT i, length({value}) AS n FROM t WHERE {condition}".format(at=n, last=2 * n)
    with make_runtime(cpu_threads=threads, io_threads=1) as rt, qe.Session(rt) as session:
        result = session.sql(query, tables={"t": session.scan_parquet(tmp_path / "t.parquet")}).collect(
            memory_limit=f"{48 * threads} MiB", profile=True)
    length = {"repeat(s, c)": 2_000_000, "s": 2, "repeat(s, 1000000)": 2_000_000}.get(value, 500_000)
    want = {n: length, 2 * n: 2} if "last" in condition else {n: length}
    assert dict(rows(result.to_arrow().to_batches())) == want
    (filtered,) = [op for op in result.profile.to_dict()["operators"] if op["name"] == "Filter"]
    # This holds in whatever order the threads run. Batches of short rows get larger each time a thread finishes one of the
    # latest size, so each thread finishes only a few small ones.
    assert filtered["rows_in"] == 2 * n + 1 and filtered["batches_in"] < 300 + 60 * threads


def batches_filtered(runtime, path, query):
    with qe.Session(runtime) as session:
        result = session.sql(query, tables={"t": session.scan_parquet(path)}).collect(memory_limit="48 MiB", profile=True)
    (filtered,) = [op for op in result.profile.to_dict()["operators"] if op["name"] == "Filter"]
    return rows(result.to_arrow().to_batches()), filtered["rows_in"], filtered["batches_in"]


def test_rows_that_the_page_index_excludes_are_not_taken_one_by_one(one_thread, tmp_path):
    """The first row makes 2 MB, so the next batches would be small. But the filter needs only the last of 20 pages."""
    n = 20_000
    data = pa.table({"i": pa.array(range(n), pa.int64()), "s": ["ab"] * n, "c": pa.array([1_000_000] + [1] * (n - 1), pa.int64())})
    with pq.ParquetWriter(tmp_path / "t.parquet", data.schema, use_dictionary=False, write_page_index=True, data_page_size=8 << 10) as writer:
        writer.write_table(data.slice(0, 1))
        writer.write_table(data.slice(1))
    got, rows_in, batches = batches_filtered(one_thread, tmp_path / "t.parquet",
                                             f"SELECT i, length(repeat(s, c)) AS n FROM t WHERE i IN (0, {n - 1})")
    assert got == [(0, 2_000_000), (n - 1, 2)]
    assert rows_in == n and batches < 100


def test_rows_that_a_filter_has_dropped_are_not_taken_one_by_one(one_thread, tmp_path):
    """The filter has tested thousands of rows at once when one of them makes 2 MB. The pages of z end before and behind
    that row, so it is a batch of its own. None of the other tested rows is left."""
    n, at = 60_000, 41_000
    data = pa.table({"k": [i in (at, n - 1) for i in range(n)], "s": ["ab"] * n, "c": pa.array([1_000_000 if i == at else 1 for i in range(n)], pa.int64()),
                     "z": ["-" * 100_000 if i in (at - 1, at) else "z" for i in range(n)]})
    pq.write_table(data, tmp_path / "t.parquet", use_dictionary=["s", "c"], write_batch_size=1, data_page_size=64_000)
    got, rows_in, batches = batches_filtered(one_thread, tmp_path / "t.parquet",
                                             "SELECT octet_length(z) AS z, length(repeat(s, c)) AS n FROM t WHERE k")
    assert got == [(100_000, 2_000_000), (1, 2)]
    assert rows_in == n and batches < 100


def test_a_filter_on_a_second_text(runtime, tmp_path):
    """Its column is read late, only for the rows that the first condition leaves."""
    data = pa.table({"i": pa.array(range(ROWS), pa.int64()), "a": ["yes"] * ROWS, "s": [text(i) for i in range(ROWS)]})
    pq.write_table(data, tmp_path / "t.parquet", row_group_size=GROUP)
    got = run(runtime, "SELECT i, s FROM t WHERE a LIKE '%yes%' AND s NOT LIKE '%never%'", tmp_path / "t.parquet")
    assert rows(got) == [(i, text(i)) for i in range(ROWS)]


@pytest.mark.parametrize("limit", ["16 MiB", "24 MiB", "1 GiB"])
@pytest.mark.parametrize("condition", ["s LIKE '%a%'", "length(s) > 5"])
def test_pages_of_texts_that_no_key_needs(one_thread, tmp_path, limit, condition):
    """A top-k reads the keys first. Here only the first key of a row group can win, and a page of keys spans four pages of texts."""
    data = pa.schema([("k", pa.int64()), ("s", pa.string())])
    with pq.ParquetWriter(tmp_path / "t.parquet", data, compression="none", use_dictionary=False, data_page_size=32 << 10) as writer:
        for group in range(5):
            keys = [group if i == 0 and group else 100 + i for i in range(GROUP)]
            writer.write_table(pa.table({"k": keys, "s": ["ab" * (LETTERS // 2)] * GROUP}, schema=data))
    got = run(one_thread, f"SELECT k, s FROM t WHERE {condition} ORDER BY k LIMIT 5", tmp_path / "t.parquet", limit)
    assert rows(got) == [(k, "ab" * (LETTERS // 2)) for k in (1, 2, 3, 4, 100)]


def test_a_filter_needs_the_text_and_the_result_its_length(runtime, dictionary):
    check(runtime, dictionary, "octet_length(s)", "WHERE length(s) < i", lambda i: LETTERS if i > LETTERS else None)


@pytest.mark.parametrize("encoding,limit", [("DELTA_BYTE_ARRAY", "24 MiB"), ("PLAIN", "24 MiB"), ("RLE_DICTIONARY", "12 MiB")])
def test_only_the_length_of_a_text_that_is_searched(one_thread, tmp_path, encoding, limit):
    """Some encodings are searched in the page, others are decoded for it."""
    path = write(tmp_path / "t.parquet", lambda i: "a" * LETTERS, GROUP, use_dictionary=encoding == "RLE_DICTIONARY",
                 column_encoding=None if encoding == "RLE_DICTIONARY" else {"i": "PLAIN", "s": encoding}, data_page_size=64 << 20,
                 max_rows_per_page=GROUP, write_statistics=False)
    check(one_thread, path, "octet_length(s)", "WHERE s LIKE '%a%'", lambda i: LETTERS, limit, GROUP)


def test_one_long_entry_of_which_only_the_length_is_read(one_thread, tmp_path):
    n = 1024
    entry = pa.DictionaryArray.from_arrays(pa.array([0] * n, pa.int32()), ["a" * (1 << 20)])
    pq.write_table(pa.table({"s": entry}), tmp_path / "t.parquet")
    got = run(one_thread, "SELECT octet_length(s) AS x FROM t WHERE length(s) > 5", tmp_path / "t.parquet")
    assert rows(got) == [(1 << 20,)] * n and len(got) < 10


def test_long_entries_after_a_cheap_dictionary(one_thread, tmp_path):
    """The rows before took nothing, and each of these entries makes 1 MiB."""
    make = lambda i: "x" if i < 8 * GROUP else f"{i % 32:04}" * 256
    path = write(tmp_path / "t.parquet", make, 9 * GROUP)
    got = run(one_thread, "SELECT i FROM t WHERE repeat(s, 1024) LIKE '%0001%'", path)
    assert [i for i, in rows(got)] == [i for i in range(8 * GROUP, 9 * GROUP) if "0001" in make(i)]


def test_a_condition_that_makes_long_texts_of_the_entries(runtime, tmp_path):
    """Each entry of a dictionary is tested once. All 512 together would make 16 MiB."""
    path = write(tmp_path / "t.parquet", lambda i: f"{i % 512:04}" * 256)
    got = run(runtime, "SELECT i FROM t WHERE repeat(s, 32) LIKE '%0511%'", path)
    assert [i for i, in rows(got)] == list(range(511, ROWS, 512))


def test_few_long_rows_that_wait_for_their_turn(runtime, tmp_path):
    """Contexts that read ahead go by the size of the rows that are left, not of all that they read."""
    make = lambda i: "x" * 960 if i % 16 == 0 else ""
    path = write(tmp_path / "t.parquet", make, 20 * 8192, row_group_size=8192, use_dictionary=False)
    got = run(runtime, "SELECT i, s FROM t WHERE i % 16 = 0", path, "16 MiB")
    assert rows(got) == [(i, make(i)) for i in range(0, 20 * 8192, 16)]


def test_a_padding_counts_after_many_results(one_thread, tmp_path):
    """The rows of the first groups are as long as the padding, so their results do not show it."""
    first = 8 * GROUP
    make = lambda i: "z" * LETTERS if i < first else "a"
    data = pq.read_table(write(tmp_path / "all.parquet", make, first + GROUP))
    pq.write_table(data, tmp_path / "t.parquet", row_group_size=GROUP)
    check(one_thread, tmp_path / "t.parquet", f"rpad(s, {LETTERS}, 'x')", "", lambda i: make(i).ljust(LETTERS, "x"), n=first + GROUP)


def test_absurd_counts_that_cancel_out(one_thread, tmp_path):
    """The product of these counts is not a finite number."""
    value = "s"
    for _ in range(18):
        value = f"repeat({value}, 1000000000000000000)"
    check(one_thread, write(tmp_path / "t.parquet", lambda i: "", 100), f"repeat({value}, 0)", "", lambda i: "", n=100)


def test_a_filter_without_texts(one_thread, tmp_path):
    """Such a scan has no estimate. The filter drops the first rows, and all rows of a later group."""
    n = 3 * GROUP
    data = pa.table({"i": pa.array(range(n), pa.int64()), "c": pa.array([i % 1000 for i in range(n)], pa.int64())})
    pq.write_table(data, tmp_path / "t.parquet", row_group_size=GROUP)
    got = run(one_thread, f"SELECT i FROM t WHERE i % 5 = 1 AND i > 10 AND (i < {GROUP} OR i + c > {3 * GROUP})", tmp_path / "t.parquet")
    assert [i for i, in rows(got)] == [i for i in range(n) if i % 5 == 1 and i > 10 and (i < GROUP or i + i % 1000 > 3 * GROUP)]


def test_other_batches_stay_whole(one_thread, tmp_path):
    n = 4 * 32768
    whole = dict(row_group_size=n, max_rows_per_page=n)
    path = write(tmp_path / "short.parquet", short, n, **whole)
    for query in ("SELECT i, s FROM t", "SELECT i, concat(s, 'x') AS x FROM t", "SELECT i, s FROM t WHERE i >= 0"):
        assert [batch.num_rows for batch in run(one_thread, query, path, "1 GiB")] == [32768] * 4
    # After long texts, the batches of short ones get their size back. The last batch is what is left.
    make = lambda i: text(i) if i < GROUP else short(i)
    got = run(one_thread, "SELECT i, concat(s, 'x') AS x FROM t", write(tmp_path / "both.parquet", make, n, **whole), "32 MiB")
    assert [x for _, x in rows(got)] == [make(i) + "x" for i in range(n)]
    assert max(batch.num_rows for batch in got) > 10_000 and len(got) < 100
