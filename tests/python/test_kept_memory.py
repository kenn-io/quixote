import os
import sys
from pathlib import Path

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 60_000


def system_keeps_memory():
    # Asks the system and not the runtime, which could wrongly keep nothing.
    if sys.platform != "linux" or os.sysconf("SC_PAGESIZE") != 4096:
        return False
    import resource

    limited = resource.getrlimit(resource.RLIMIT_AS)[0] != resource.RLIM_INFINITY
    return not limited and Path("/proc/sys/vm/overcommit_memory").read_text().strip() != "2"


KEEPS = system_keeps_memory()
# Under the address sanitizer only an explicit limit keeps memory.
SANITIZED = KEEPS and "libasan" in Path("/proc/self/maps").read_text()
needs_kept_memory = pytest.mark.skipif(not KEEPS, reason="this system or process cannot keep memory")


@pytest.fixture(scope="module")
def table():
    return pa.table({"k": [i * 7919 % 60_013 for i in range(ROWS)], "v": list(range(ROWS))})


def group(session, table, **options):
    session.register("t", table)
    return pa.table(session.sql("SELECT k, SUM(v) AS total FROM t GROUP BY k").collect(**options))


@needs_kept_memory
def test_memory_stays_with_the_runtime_until_it_closes(table):
    runtime = make_runtime(memory_limit="256 MiB", kept_memory_limit="64 MiB")
    with qe.Session(runtime) as session:
        first = group(session, table)
        kept = runtime.stats()["kept_bytes"]
        assert 0 < kept <= 64 << 20
        assert group(session, table).num_rows == first.num_rows == ROWS
    runtime.close()
    assert runtime.stats()["kept_bytes"] == 0
    # The result outlives the memory that the runtime gave back.
    assert sum(first["total"].to_pylist()) == sum(range(ROWS))


@pytest.mark.parametrize("options", [{"kept_memory_limit": 0}, {"kept_memory_limit": None}, {}])
def test_small_runtimes_and_zero_keep_nothing(table, options):
    # A quarter of 256 MiB would save less than it costs, so the default is off there.
    with make_runtime(memory_limit="256 MiB", **options) as runtime, qe.Session(runtime) as session:
        group(session, table)
        assert runtime.kept_memory_limit == runtime.stats()["kept_bytes"] == 0


def test_the_default_is_a_quarter_and_at_most_8_gib():
    for memory, kept in (("16 GiB", 4 << 30), ("64 GiB", 8 << 30), ("7 GiB", 0)):
        with make_runtime(memory_limit=memory) as runtime:
            assert runtime.kept_memory_limit == (kept if KEEPS and not SANITIZED else 0)
    # More than the runtime may use at all is as much as it may use.
    with make_runtime(memory_limit="64 MiB", kept_memory_limit="1 GiB") as runtime:
        assert runtime.kept_memory_limit == (64 << 20 if KEEPS else 0)


@needs_kept_memory
def test_a_query_gets_its_whole_limit_after_a_large_one(table):
    # Both runtimes lend the query nearly all they have. What the first query left must not be in its way.
    outcomes = []
    for kept in (0, "24 MiB"):
        with make_runtime(memory_limit="24 MiB", kept_memory_limit=kept) as runtime, \
                qe.Session(runtime, query_memory_limit="23 MiB") as session:
            group(session, table)
            assert (runtime.stats()["kept_bytes"] > 0) == (kept != 0)
            result = group(session, table)
            stats = runtime.stats()
            assert stats["kept_bytes"] + stats["held_bytes"] + stats["working_live_bytes"] <= 24 << 20
            outcomes.append(sorted(result["total"].to_pylist()))
    assert outcomes[0] == outcomes[1]


@needs_kept_memory
def test_a_query_never_shows_the_bytes_of_an_earlier_one(table, tmp_path):
    # Kept blocks still hold what the last query wrote. Whatever the next one leaves unwritten,
    # such as values behind nulls and the space between columns, must not carry that out.
    marker = b"\xc3\x5a\x96\xe1\x2d\x78\xb4\x1f" * 3  # Nothing that a bitmap or a number here can be.
    old = pa.table({"k": pa.array(range(ROWS)), "b": pa.array([marker] * ROWS, pa.binary()),
                    "a": pa.array([int.from_bytes(marker[:8], "little", signed=True)] * ROWS)})

    def buffers(result):
        return [b for column in result.columns for chunk in column.chunks for b in chunk.buffers() if b]

    reused = 0
    # One thread, because each takes small blocks only from its own part of the kept memory.
    with make_runtime(cpu_threads=1, memory_limit="256 MiB", kept_memory_limit="128 MiB") as runtime, \
            qe.Session(runtime) as session:
        session.register("t", table)
        session.register("old", old)

        def leave_marker():
            result = pa.table(session.sql("SELECT a, b FROM old ORDER BY k DESC").collect())
            assert marker in buffers(result)[-1].to_pybytes()
            return [(b.address, b.address + b.size) for b in buffers(result)]

        # Results of several sizes, so that some of them get the memory of the old one.
        for part in range(2, 12):
            new = "SELECT CASE WHEN k % 3 = 0 THEN k END AS a, CASE WHEN k % 5 = 0 THEN CAST(k AS VARCHAR) END AS b, " \
                  f"CASE WHEN k % 7 = 0 THEN CAST(k AS DOUBLE) END AS c, k % 2 = 0 AS d FROM t WHERE k % 11 < {part}"
            marked = leave_marker()
            result = buffers(pa.table(session.sql(new).collect()))
            reused += any(b.address < end and begin < b.address + b.size for b in result for begin, end in marked)
            assert not any(marker[:16] in b.to_pybytes() for b in result)
            del result
            if os.environ.get("QUIXOTE_TEST_PARQUET"):
                leave_marker()
                path = tmp_path / f"{part}.parquet"
                session.execute(f"COPY ({new}) TO '{path}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)")
                assert marker[:16] not in path.read_bytes()
    assert reused  # Otherwise this test would prove nothing.


def test_kept_memory_limit_rejects_what_is_no_size():
    with pytest.raises(ValueError, match="kept_memory_limit"):
        make_runtime(kept_memory_limit="4 GB")
    with pytest.raises(TypeError, match="kept_memory_limit"):
        make_runtime(kept_memory_limit=1.5)
    with pytest.raises(OverflowError):
        make_runtime(kept_memory_limit=-1)
