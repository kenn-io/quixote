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


def test_threads_do_not_keep_the_memory_of_one_large_row(runtime):
    """Each batch has one row, so it cannot be cut. 16 threads that each keep what one result needs would fill the limit."""
    long = lambda i: chr(97 + i % 26) * (1 << 18)
    data = batches(200, s=long)
    data = pa.Table.from_batches([batch.slice(i, 1) for batch in data.to_batches() for i in range(batch.num_rows)])
    got = run(runtime, "SELECT i, length(x) AS n FROM (SELECT i, concat(s, s) AS x FROM t) AS q", t=data)
    assert rows(got) == [(i, 1 << 19) for i in range(200)]


def test_no_row_starts_beside_one_that_needs_the_memory(runtime):
    """Every 100th row needs 6 of 8 MiB. The rows around it are as many as the other threads can take."""
    long = lambda i: chr(97 + i % 26) * (3 << 19 if i % 100 == 50 else LETTERS)
    got = run(runtime, "SELECT i, concat(s, s) AS x FROM t", t=batches(600, s=long))
    assert rows(got) == [(i, long(i) * 2) for i in range(600)]


def test_batches_get_their_size_back_after_long_texts(runtime):
    """1,000 long results at the start. The 100,000 short ones behind them are not taken one by one."""
    n = 101_000
    data = pa.table({"i": pa.array(range(n), pa.int64()), "w": [f"w{i}" for i in range(n)]})
    data = pa.Table.from_batches(data.to_batches(max_chunksize=8192))
    got = run(runtime, "SELECT i, repeat(w, CASE WHEN i < 1000 THEN 2000 ELSE 1 END) AS x FROM t", t=data)
    assert sum(batch.num_rows for batch in got) == n
    assert got[-1].num_rows > 100 and len(got) < 4000
    assert [(i, len(x)) for i, x in rows(got)] == [(i, len(f"w{i}") * (2000 if i < 1000 else 1)) for i in range(n)]


@pytest.mark.parametrize("threads", [1, 16])
def test_a_long_text_now_and_then_costs_few_batches(threads):
    """One result of 512 KiB, and then 32,768 empty ones, again and again. The stage learns to go back to whole batches."""
    turns, many = 60, 32_768
    long, short = (pa.record_batch({"n": pa.array([n] * rows, pa.int64())}) for n, rows in ((1 << 19, 1), (0, many)))
    with make_runtime(cpu_threads=threads, io_threads=1) as runtime:
        got = run(runtime, "SELECT repeat('a', n) AS x FROM t", "256 MiB", t=pa.Table.from_batches([long, short] * turns))
    assert sum(batch.num_rows for batch in got) == turns * (1 + many)
    # Some 3 to 7 for each turn, as the threads happen to run. Without learning, it would be 11 and more.
    assert len(got) < 10 * turns


def filtered(runtime, query, data, limit):
    """The rows of the result, and how many batches the filter got."""
    with qe.Session(runtime) as session:
        result = session.sql(query, tables={"t": data}).collect(memory_limit=limit, profile=True)
    (op,) = [op for op in result.profile.to_dict()["operators"] if op["name"] == "Filter"]
    assert op["rows_in"] == data.num_rows
    return rows(result.to_arrow().to_batches()), op["batches_in"]


@pytest.mark.parametrize("threads", [1, 16])
@pytest.mark.parametrize("value,condition,long", [
    ("repeat(w, c)", "i IN ({at}, {last})", 1_000_000),
    ("w", "length(repeat(w, c)) > 1000 OR i = {last}", 1_000_000),
    ("repeat(w, 1000000)", "i = {at} AND c > 1", 2),
    ("rpad(w, 500000, '-')", "i = {at} AND c > 1", 2),
], ids=["long result", "long text in the filter", "large constant", "large padding"])
@pytest.mark.parametrize("at", [0, 50_000, 99_999], ids=["first", "in the middle", "last"])
def test_dropped_rows_are_not_taken_one_by_one(threads, value, condition, long, at):
    """At most one row of 100,000 makes 1 or 2 MB. A filter drops the others, so no result shows that they are short."""
    n = 100_000
    data = pa.table({"i": pa.array(range(n), pa.int64()), "w": ["ab"] * n, "c": pa.array([long if i == at else 1 for i in range(n)], pa.int64())})
    # The long one is in a small batch of its own, so that nothing hides it.
    parts = [data.slice(0, at), data.slice(at, 1), data.slice(at + 1)]
    data = pa.Table.from_batches([batch for part in parts for batch in part.to_batches(max_chunksize=8192)])
    with make_runtime(cpu_threads=threads, io_threads=1) as rt:
        got, batches = filtered(rt, f"SELECT i, length({value}) AS n FROM t WHERE {condition}".format(at=at, last=n - 1), data, f"{32 * threads} MiB")
    length = {"repeat(w, c)": 2 * long, "w": 2, "repeat(w, 1000000)": 2_000_000}.get(value, 500_000)
    want = {at: length}
    if "last" in condition and at != n - 1:
        want[n - 1] = 2
    assert dict(got) == want and len(got) == len(want)
    # From one row, 15 steps lead back to whole batches. Every thread can take one in each step.
    assert batches < 200 + 40 * threads


def quiet_first(quiet, loud, rows=1024):
    """Batches that make no long text, and then some that do. `k` tells them apart, and `n` is how long a text can get."""
    parts = [(0, quiet), (1, loud)]
    n = rows * (quiet + loud)
    data = pa.table({"i": pa.array(range(n), pa.int64()), "k": pa.array([k for k, many in parts for _ in range(rows * many)], pa.int64()),
                     "n": pa.array([k * 2 * LETTERS for k, many in parts for _ in range(rows * many)], pa.int64()), "s": [text(i) for i in range(n)]})
    return pa.Table.from_batches(data.to_batches(max_chunksize=rows))


@pytest.mark.parametrize("threads", [1, 3, 16])
@pytest.mark.parametrize("value,condition,expected", [
    ("concat(s, s)", "WHERE k = 1", lambda i: text(i) * 2),
    ("length(concat(s, s, s, s))", "WHERE k = 1", lambda i: 4 * LETTERS),
    ("length(CASE WHEN k = 1 THEN concat(s, s, s, s) ELSE '' END)", "", lambda i: 4 * LETTERS * (i >= 4096)),
    ("repeat('a', n)", "", lambda i: "a" * (2 * LETTERS * (i >= 4096))),
], ids=["behind a filter", "a number behind a filter", "in a branch", "length from a column"])
def test_long_texts_after_a_quiet_stretch(threads, value, condition, expected):
    """The batches before say that the next one makes little. Taken whole, it makes 16 MiB and needs more than the limit."""
    data = quiet_first(4, 3)
    with make_runtime(cpu_threads=threads, io_threads=1) as rt:
        got = run(rt, f"SELECT i, {value} AS x FROM t {condition}", "14 MiB", t=data)
    first = 4096 if condition else 0
    assert rows(got) == [(i, expected(i)) for i in range(first, data.num_rows)]


@pytest.mark.parametrize("threads", [1, 16])
@pytest.mark.parametrize("limit,offset", [(1, 0), (700, 0), (1500, 1100), (0, 0)])
def test_a_limit_ends_within_rows_that_are_taken_again(threads, limit, offset):
    """The stage below the limit ends while its threads keep rows that they have not computed yet. The long texts are in the
    filter, because the values of a query are only computed behind its limit."""
    query = f"SELECT i, s FROM t WHERE k = 1 AND length(concat(s, s, s, s)) > 5 LIMIT {limit} OFFSET {offset}"
    with make_runtime(cpu_threads=threads, io_threads=1) as rt:
        got = run(rt, query, "14 MiB", t=quiet_first(4, 3))
    assert rows(got) == [(i, text(i)) for i in range(4096 + offset, 4096 + offset + limit)]


@pytest.mark.parametrize("threads", [1, 16])
def test_the_profile_counts_rows_once(threads):
    """Also those that the filter saw again after there was not enough memory for their texts."""
    data = quiet_first(4, 3)
    with make_runtime(cpu_threads=threads, io_threads=1) as rt, qe.Session(rt) as session:
        query = session.sql("SELECT i FROM t WHERE k = 1 AND i % 2 = 0 AND length(concat(s, s, s, s, s, s, s, s)) > 5 LIMIT 10000", tables={"t": data})
        result = query.collect(memory_limit="14 MiB", profile=True)
    assert result.to_arrow().column("i").to_pylist() == list(range(4096, data.num_rows, 2))
    (op,) = [op for op in result.profile.to_dict()["operators"] if op["name"] == "Filter"]
    assert (op["rows_in"], op["rows_out"]) == (data.num_rows, 1536)


def test_a_row_that_is_too_large_for_the_query(runtime):
    """It is an error, whatever else the threads do, and not a query that waits forever."""
    data = pa.Table.from_batches(pa.table({"n": pa.array([1] * 3000 + [20 << 20] + [1] * 3000, pa.int64())}).to_batches(max_chunksize=1000))
    with pytest.raises(qe.ResourceLimitError):
        run(runtime, "SELECT repeat('a', n) AS x FROM t", "14 MiB", t=data)


def test_a_padding_counts_after_many_results(runtime):
    """The first rows are as long as the padding, so their results do not show it. All rows behind them take 16 MiB."""
    word = lambda i: "z" * LETTERS if i < 200 else "a"
    data = pa.table({"i": pa.array(range(4296), pa.int64()), "w": [word(i) for i in range(4296)]})
    data = pa.Table.from_batches(data.slice(0, 200).to_batches(max_chunksize=1) + data.slice(200).to_batches())
    got = run(runtime, f"SELECT i, rpad(w, {LETTERS}, 'x') AS x FROM t", "12 MiB", t=data)
    assert rows(got) == [(i, word(i).ljust(LETTERS, "x")) for i in range(4296)]


@pytest.mark.parametrize("wave", [40, 700, 5000])
def test_lengths_that_rise_and_fall(runtime, wave):
    """From 1 to 4,000 letters and back. The input shows it, so no batch gets too large, whatever the last ones were."""
    letters = lambda i: 1 + abs(i % (2 * wave) - wave) * 4000 // wave
    data = pa.table({"i": pa.array(range(12_000), pa.int64()), "s": ["x" * letters(i) for i in range(12_000)]})
    data = pa.Table.from_batches(data.to_batches(max_chunksize=1000))
    got = run(runtime, "SELECT i, concat(s, s) AS x FROM t", "16 MiB", t=data)
    assert [(i, len(x)) for i, x in rows(got)] == [(i, 2 * letters(i)) for i in range(12_000)]


@pytest.mark.parametrize("value,expected", [
    ("repeat(repeat(w, 500000), 0)", ""),
    ("repeat(w, length(repeat(w, 500000)) - 999999)", "ab"),
    ("rpad(w, 5, repeat(w, 500000))", "ababa"),
    ("substr(repeat(w, 500000), 1, 3)", "aba"),
], ids=["repeated zero times", "in a count", "in a padding", "of which a part stays"])
def test_long_texts_that_the_result_does_not_show(runtime, value, expected):
    """Each row builds 1 MB on its way to a short result. All 64 are in one batch."""
    data = pa.table({"i": pa.array(range(64), pa.int64()), "w": ["ab"] * 64})
    assert rows(run(runtime, f"SELECT i, {value} AS x FROM t", "24 MiB", t=data)) == [(i, expected) for i in range(64)]


@pytest.mark.parametrize("threads", [1, 4])
def test_collected_rows_of_one_batch(threads):
    """A record batch whose filtered rows are collected has a path of its own, which takes a batch again if it is too large."""
    n = 2560
    batch = pa.record_batch([pa.array(range(n), pa.int64()), [text(i) for i in range(n)]], names=["i", "s"])
    with make_runtime(cpu_threads=threads, io_threads=1) as rt, qe.Session(rt) as session:
        def collect(query, limit, **options):
            return session.sql(query, tables={"t": batch}).collect(memory_limit=limit, **options)
        got = collect("SELECT i, length(concat(s, s)) AS x FROM t WHERE i % 2 = 0", "10 MiB")
        assert rows(got.to_arrow().to_batches()) == [(i, 2 * LETTERS) for i in range(0, n, 2)]
        got = collect("SELECT i FROM t WHERE length(concat(s, s, i::VARCHAR)) % 2 = 0", "10 MiB")
        assert rows(got.to_arrow().to_batches()) == [(i,) for i in range(n) if len(str(i)) % 2 == 0]
        with pytest.raises(qe.ResourceLimitError):
            collect("SELECT concat(s, s) AS x FROM t WHERE i >= 0", "10 MiB")
        # A few long texts do not make all batches behind them small.
        n = 100_000
        counts = pa.array([100_000 if i < 64 else 1 for i in range(n)], pa.int64())
        batch = pa.record_batch([pa.array(range(n), pa.int64()), counts], names=["i", "c"])
        got = collect("SELECT i, length(concat(repeat('ab', c), repeat('ab', c))) AS x FROM t WHERE i <> 5", "16 MiB", profile=True)
        assert rows(got.to_arrow().to_batches()) == [(i, 400_000 if i < 64 else 4) for i in range(n) if i != 5]
        (filtered,) = [op for op in got.profile.to_dict()["operators"] if op["name"] == "Filter"]
        assert filtered["rows_in"] == n and filtered["batches_in"] < 200 * threads


def test_collected_batches_leave_room_for_others():
    """A row can take most of the limit, so whatever a batch before it needed must be free again."""
    n, long = 65_536, 5 << 20
    query = "SELECT length(repeat('x', c)) AS x FROM t WHERE c > 0"
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as session:
        def collect(counts, contexts):
            batch = pa.record_batch([pa.array(counts, pa.int64())], names=["c"])
            return rows(session.sql(query, tables={"t": batch}).collect(memory_limit="8 MiB", max_contexts=contexts).to_arrow().to_batches())
        # One context is done before the other one gets to its long text.
        assert collect([long if i % 32_768 == 0 else 0 for i in range(n)], 2) == [(long,)] * 2
        # The first attempt makes room for 32,768 texts, and then the long one does not fit beside it.
        assert collect([8_000_000 if i == 0 else 0 for i in range(n // 2)], 1) == [(8_000_000,)]


def test_short_texts_after_long_ones_that_were_cut(runtime):
    """Every row makes 4 KiB. The long texts have 64 times as much, so they must not tell how much a short one makes."""
    data = pa.Table.from_batches([pa.record_batch({"w": ["a" * (256 << 10)] * 64})] * 2 + [pa.record_batch({"w": ["b"] * 8192})])
    with qe.Session(runtime) as session:
        query = session.sql("SELECT length(rpad(w, 4096, 'x')) AS x FROM t", tables={"t": data})
        with query.stream(memory_limit="8 MiB", max_contexts=1) as stream:
            assert rows(pa.record_batch(batch) for batch in stream) == [(4096,)] * (128 + 8192)


def test_a_padding_is_not_repeated(runtime):
    """The padding is not in the result of rpad. Texts of 128 letters there must not make the guess for the rest far too high."""
    data = pa.table({"p": ["-" * 128] * 4096 + ["-"] * 8192})
    with qe.Session(runtime) as session:
        query = session.sql("SELECT length(repeat(rpad('x', 2, p), 1024)) AS x FROM t", tables={"t": data})
        with query.stream(memory_limit="8 MiB", max_contexts=1) as stream:
            batches = [pa.record_batch(batch) for batch in stream]
    assert rows(batches) == [(2048,)] * 12_288
    assert len(batches) < 100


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
