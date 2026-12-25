"""Stages that compute or copy long texts take fewer rows at a time, so that many threads need no more memory than a few.

The limits follow from the sizes. All threads together have a quarter of the limit in the making, and the blocks that
texts are built in can take twice of what is in them. So each query fits however the threads are scheduled. Where 16
threads each make a whole batch of the input, all but the window need more than the limit.
"""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

THREADS, LIMIT = 16, "8 MiB"
LETTERS, ROWS, BATCH = 4096, 2560, 64


@pytest.fixture(scope="module")
def runtime():
    with make_runtime(cpu_threads=THREADS, io_threads=1) as rt:
        yield rt


def text(i):
    return chr(97 + i % 26) * LETTERS


def batches(rows, **columns):
    data = pa.table({"i": pa.array(range(rows), pa.int64()), **{name: [make(i) for i in range(rows)] for name, make in columns.items()}})
    return pa.Table.from_batches(data.to_batches(max_chunksize=BATCH))


@pytest.fixture(scope="module")
def table():
    """40 batches. If a text is doubled, a batch builds 512 KiB and copies them."""
    return batches(ROWS, s=text)


@pytest.fixture(scope="module")
def words():
    return batches(ROWS, w=lambda i: f"w{i}")


def run(runtime, query, limit=LIMIT, **tables):
    with qe.Session(runtime) as session, session.sql(query, tables=tables).stream(memory_limit=limit) as stream:
        return [pa.record_batch(batch) for batch in stream]


def rows(batches):
    return [tuple(row.values()) for batch in batches for row in batch.to_pylist()]


STAGES = {
    "one text": ("concat(s, s)", "", lambda i: text(i) * 2),
    "inside another": ("upper(concat(s, s))", "", lambda i: text(i).upper() * 2),
    "for a number": ("length(concat(s, s, s, s))", "", lambda i: 4 * LETTERS),
    "before a short one": ("length(concat(s, s, s, s)) + length(concat('a', 'b'))", "", lambda i: 4 * LETTERS + 2),
    "after a filter": ("concat(s, s)", "WHERE i % 4 <> 1", lambda i: text(i) * 2 if i % 4 != 1 else None),
    "only in a filter": ("i", "WHERE length(concat(s, s, s)) > 5", lambda i: i),
    "in a struct": ("struct_pack(a := concat(s, s), b := i)", "", lambda i: {"a": text(i) * 2, "b": i}),
}
FROM_WORDS = {
    "repeated": ("repeat(w, 2000)", lambda i: f"w{i}" * 2000),
    "repeated twice": ("repeat(repeat(w, 50), 40)", lambda i: f"w{i}" * 2000),
    "repeated by a column": ("repeat(w, 1 + i % 3000)", lambda i: f"w{i}" * (1 + i % 3000)),
    "with a long constant": ("concat(w, repeat('-', 8000))", lambda i: f"w{i}" + "-" * 8000),
    "padded": ("lpad(w, 8000, '-')", lambda i: f"w{i}".rjust(8000, "-")),
}
# A batch copies 256 KiB and builds nothing.
COPIES = {
    "by a filter": ("s", "WHERE i % 64 <> 1", lambda i: text(i) if i % 64 != 1 else None),
    "of a part": ("substr(s, 2)", "", lambda i: text(i)[1:]),
    "of one of two": ("coalesce(s, 'none')", "", text),
    "of a branch": ("CASE WHEN i >= 0 THEN s ELSE '' END", "", text),
}


def check(runtime, value, condition, expected, limit, data):
    # Without an ORDER BY: the rows of a table keep their order.
    want = [(i, x) for i in range(ROWS) if (x := expected(i)) is not None]
    assert rows(run(runtime, f"SELECT i, {value} AS x FROM t {condition}", limit, t=data)) == want


@pytest.mark.parametrize("stage", STAGES)
def test_many_threads_fit_where_a_few_do(runtime, table, stage):
    check(runtime, *STAGES[stage], LIMIT, table)


@pytest.mark.parametrize("stage", FROM_WORDS)
def test_texts_much_longer_than_the_input(runtime, words, stage):
    value, expected = FROM_WORDS[stage]
    check(runtime, value, "", expected, LIMIT, words)


@pytest.mark.parametrize("copy", COPIES)
def test_copies(runtime, table, copy):
    check(runtime, *COPIES[copy], "3 MiB", table)


def test_behind_and_before_other_stages(runtime, table):
    """The rows come from another stage, or go into a join, a limit or a window."""
    few = pa.table({"i": pa.array(range(0, ROWS, 2), pa.int64())})
    got = run(runtime, "SELECT a.i, x FROM (SELECT i, concat(s, s) AS x FROM t) AS a JOIN few USING (i)", "12 MiB", t=table, few=few)
    assert sorted(rows(got)) == [(i, text(i) * 2) for i in range(0, ROWS, 2)]
    got = run(runtime, "SELECT i, concat(s, s) AS x FROM t LIMIT 700 OFFSET 333", t=table)
    assert rows(got) == [(i, text(i) * 2) for i in range(333, 1033)]
    got = run(runtime, "SELECT i, row_number() OVER () AS n, length(x) AS m FROM (SELECT i, concat(s, s) AS x FROM t)", "64 MiB", t=table)
    assert sorted(rows(got)) == [(i, i + 1, 2 * LETTERS) for i in range(ROWS)]


@pytest.mark.parametrize("sizes", [[0], [0, 3, 0, 0, 2]])
def test_batches_without_rows(runtime, sizes):
    kind = pa.schema([("i", pa.int64()), ("s", pa.string()), ("b", pa.large_string()), ("l", pa.list_(pa.string()))])
    data = pa.Table.from_batches([pa.record_batch([range(n), ["ab"] * n, [None] * n, [["c"]] * n], schema=kind) for n in sizes], kind)
    got = run(runtime, "SELECT i, concat(s, s) AS x, upper(b) AS y, l FROM t WHERE i < 9 AND length(s || b) IS NULL", t=data)
    assert rows(got) == [(i, "abab", None, ["c"]) for n in sizes for i in range(n)]


def test_a_row_that_is_too_large_for_a_share_runs_alone(runtime):
    """Each row builds 3 MiB and copies them, which leaves no room for a second one."""
    letters = 3 << 19
    data = batches(24, s=lambda i: chr(97 + i) * letters)
    got = run(runtime, "SELECT i, concat(s, s) AS x FROM t", t=data)
    assert [batch.num_rows for batch in got] == [1] * 24
    assert rows(got) == [(i, chr(97 + i) * 2 * letters) for i in range(24)]
    with pytest.raises(qe.ResourceLimitError):
        run(runtime, "SELECT i, concat(s, s, s, s) AS x FROM t", t=data)


def test_no_row_starts_beside_one_that_needs_the_memory(runtime):
    """Every 100th row needs 6 of 8 MiB. The rows around it are as many as the other threads can take."""
    long = lambda i: chr(97 + i % 26) * (3 << 19 if i % 100 == 50 else LETTERS)
    got = run(runtime, "SELECT i, concat(s, s) AS x FROM t", t=batches(600, s=long))
    assert rows(got) == [(i, long(i) * 2) for i in range(600)]


def test_batches_get_their_size_back_after_long_texts(runtime):
    """1,000 long results at the start. The 200,000 short ones behind them are not taken one by one."""
    n = 201_000
    data = pa.table({"i": pa.array(range(n), pa.int64()), "w": [f"w{i}" for i in range(n)]})
    data = pa.Table.from_batches(data.to_batches(max_chunksize=8192))
    got = run(runtime, "SELECT i, repeat(w, CASE WHEN i < 1000 THEN 2000 ELSE 1 END) AS x FROM t", t=data)
    assert sum(batch.num_rows for batch in got) == n
    assert got[-1].num_rows > 100 and len(got) < 4000
    assert [(i, len(x)) for i, x in rows(got)] == [(i, len(f"w{i}") * (2000 if i < 1000 else 1)) for i in range(n)]


@pytest.mark.parametrize("query,length", [
    ("SELECT i, repeat(w, c) AS x FROM t WHERE i = 0 OR i = {last}", 2_000_000),
    ("SELECT i, w AS x FROM t WHERE length(repeat(w, c)) > 1000 OR i = {last}", 2),
], ids=["long result", "long text in the filter"])
def test_dropped_rows_are_not_taken_one_by_one_after_a_long_text(query, length):
    """The first row makes 2 MB. A filter drops the 100,000 rows behind it, so no result shows that they are short."""
    n = 100_001
    data = pa.table({"i": pa.array(range(n), pa.int64()), "w": ["ab"] * n, "c": pa.array([1_000_000] + [1] * (n - 1), pa.int64())})
    data = pa.Table.from_batches(data.slice(0, 1).to_batches() + data.slice(1).to_batches(max_chunksize=8192))
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as session:
        result = session.sql(query.format(last=n - 1), tables={"t": data}).collect(memory_limit="64 MiB", profile=True)
    assert [(i, len(x)) for i, x in rows(result.to_arrow().to_batches())] == [(0, length), (n - 1, 2)]
    (filtered,) = [op for op in result.profile.to_dict()["operators"] if op["name"] == "Filter"]
    assert filtered["rows_in"] == n and filtered["batches_in"] < 500


def test_a_padding_counts_after_the_first_results(runtime):
    """The first rows are as long as the padding, so their results do not show it. All rows behind them take 16 MiB."""
    word = lambda i: "z" * LETTERS if i < 4 else "a"
    data = pa.table({"i": pa.array(range(4100), pa.int64()), "w": [word(i) for i in range(4100)]})
    data = pa.Table.from_batches(data.slice(0, 4).to_batches(max_chunksize=1) + data.slice(4).to_batches())
    got = run(runtime, f"SELECT i, rpad(w, {LETTERS}, 'x') AS x FROM t", "12 MiB", t=data)
    assert rows(got) == [(i, word(i).ljust(LETTERS, "x")) for i in range(4100)]


def test_other_batches_stay_whole(runtime, table, words):
    """What does not take much memory is taken as before, whatever else is in the table."""
    whole = ROWS // BATCH
    for query in ("SELECT i, concat(w, 'x') AS x FROM t", "SELECT i, w FROM t WHERE i % 2 = 0"):
        assert len(run(runtime, query, "1 GiB", t=words)) == whole
    assert len(run(runtime, "SELECT i, concat(s, s) AS x FROM t", "1 GiB", t=table)) == whole
    # Nobody reads the long texts.
    both = pa.Table.from_batches([pa.record_batch([a["i"], a["s"], b["w"]], names=["i", "s", "w"])
                                  for a, b in zip(table.to_batches(), words.to_batches())])
    assert len(run(runtime, "SELECT i, concat(w, 'x') AS x FROM t", t=both)) == whole
    assert len(run(runtime, "SELECT i, s, concat(w, 'x') AS x FROM t", t=both)) == whole
    # They are read, but the results are short.
    assert len(run(runtime, "SELECT i, concat(substr(s, 1, 1), 'x') AS x FROM t", t=table)) < 4 * whole
    absurd = run(runtime, "SELECT i, CASE WHEN i < 0 THEN repeat(repeat(w, 9223372036854775807), 9223372036854775807) ELSE w END AS x FROM t",
                 "1 GiB", t=words)
    assert len(absurd) < 300 and absurd[-1].num_rows > 10
    n = 2 * 32768
    data = pa.table({"i": pa.array(range(n), pa.int64()), "w": [f"word number {i}" for i in range(n)]})
    data = pa.Table.from_batches(data.to_batches(max_chunksize=32768))
    assert [batch.num_rows for batch in run(runtime, f"SELECT i, concat(w, '{'-' * 40}') AS x FROM t", "1 GiB", t=data)] == [32768] * 2
