"""Queries over Parquet files with little memory: with many threads they need about as much as with one."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

GROUP, GROUPS = 8_192, 16
ROWS = GROUP * GROUPS


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    directory = tmp_path_factory.mktemp("readers")
    data = pa.table({"i": pa.array(range(ROWS), pa.int64()), "k": pa.array([i * 7919 % 1000 for i in range(ROWS)], pa.int64()),
                     "s": [f"text {i * 13 % 5000}" for i in range(ROWS)], "l": [[i, i + 1] for i in range(ROWS)]})
    pq.write_table(data, directory / "t.parquet", row_group_size=GROUP)
    pq.write_table(data.select(["i", "k"]), directory / "one.parquet")  # one row group for all threads
    return directory, data


# About twice what a single thread needs. All 16 of them at once would need several times as much.
@pytest.mark.parametrize("query, limit", [
    ("SELECT i, k, s, l FROM t", 1_300), ("SELECT i, k FROM t WHERE k < 10", 600), ("SELECT i, s FROM t WHERE s LIKE '%99%'", 600),
    ("SELECT sum(i) AS a, sum(k) AS b FROM t", 600), ("SELECT k, count(*) AS n, max(i) AS m FROM t GROUP BY k ORDER BY k", 900),
    ("SELECT i, s FROM t ORDER BY k, i LIMIT 20", 1_800), ("SELECT i FROM t LIMIT 20000", 600), ("SELECT i, k FROM one", 3_500),
])
def test_threads_share_a_small_limit(files, query, limit):
    directory, data = files
    want = None
    for threads in (1, 3, 16):
        with make_runtime(cpu_threads=threads, io_threads=2) as runtime, qe.Session(runtime) as session:
            for name in ("t", "one"):
                session.register(name, session.scan_parquet(directory / f"{name}.parquet"))
            want = want or pa.table(session.sql(query).collect())
            for kib in (limit, 2 * limit, 5 * limit):
                rows = pa.table(session.sql(query).stream(memory_limit=kib << 10))
                assert rows.equals(want), (threads, kib)


@pytest.mark.parametrize("values", ["numbers", "texts"])
def test_a_larger_limit_never_makes_a_sort_fail(tmp_path, values):
    """PyArrow puts each new value into a dictionary at first. A reader keeps the buffer that this came in for the whole row group."""
    group, groups = 10_000, 16
    numbers = [i * 2_654_435_761 % (1 << 40) for i in range(group * groups)]
    data = pa.table({name: [n ^ flip if values == "numbers" else f"text {n ^ flip:x}" for n in numbers] for name, flip in (("a", 0), ("b", 12345), ("c", 67890))})
    pq.write_table(data, tmp_path / "t.parquet", row_group_size=group, data_page_size=4096)
    want = data.sort_by("a")
    with make_runtime(cpu_threads=16, io_threads=2, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        session.register("t", session.scan_parquet(tmp_path / "t.parquet"))
        for mib in (2, 3, 4, 6, 8, 12, 16):
            assert pa.table(session.sql("SELECT * FROM t ORDER BY a").stream(memory_limit=mib << 20)).equals(want), mib


@pytest.mark.parametrize("disk", [False, True], ids=["in memory", "with a directory"])
@pytest.mark.parametrize("threads", [1, 8])
def test_a_larger_limit_never_makes_a_sort_by_long_texts_fail(tmp_path, threads, disk):
    """The sort gets the numbers of dictionary entries, and these texts take a hundred times as much. If it just misses its memory, it writes some of its rows."""
    rows, words = 40_000, [f"word {i} " * 50 for i in range(300)]
    places = [i * 7919 % rows for i in range(rows)]
    pq.write_table(pa.table({"s": [words[i * 31 % 300] for i in range(rows)], "i": places}), tmp_path / "t.parquet", row_group_size=10_000, data_page_size=8192)
    with make_runtime(cpu_threads=threads, io_threads=2, **({"spill_directory": tmp_path / "disk"} if disk else {})) as runtime, qe.Session(runtime) as session:
        session.register("t", session.scan_parquet(tmp_path / "t.parquet"))
        query = session.sql("SELECT s, i FROM t ORDER BY s, i")
        want = pa.table({"s": [words[i * 31 % 300] for i in range(rows)], "i": places}).sort_by([("s", "ascending"), ("i", "ascending")])
        worked = False
        for kib in range(1_000, 24_000, 3_000):
            try:
                got = pa.table(query.stream(memory_limit=kib << 10))
            except pa.lib.ArrowMemoryError:
                assert not worked, kib
                continue
            worked = True
            assert got.equals(want), kib
        assert worked


@pytest.mark.parametrize("threads", [1, 32])
def test_a_larger_limit_never_makes_a_join_fail(files, tmp_path, threads):
    """It goes to disk at the smaller ones and stays in memory at the larger ones. Between these, the readers of the probe side need room too."""
    directory, data = files
    with make_runtime(cpu_threads=threads, io_threads=2, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        session.register("t", session.scan_parquet(directory / "t.parquet"))
        session.register("b", pa.table({"k": pa.array(range(40_000), pa.int64()), "v": pa.array(range(40_000), pa.int64())}))
        query = "SELECT count(*) AS n, sum(b.v) AS s, sum(t.k) AS k FROM t LEFT JOIN b ON t.i = b.k"
        want = pa.table(session.sql(query).collect())
        for kib in range(1_500, 9_000, 500):
            assert pa.table(session.sql(query).collect(memory_limit=kib << 10)).equals(want), kib
