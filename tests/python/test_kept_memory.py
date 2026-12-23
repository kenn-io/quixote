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


def test_kept_memory_limit_rejects_what_is_no_size():
    with pytest.raises(ValueError, match="kept_memory_limit"):
        make_runtime(kept_memory_limit="4 GB")
    with pytest.raises(TypeError, match="kept_memory_limit"):
        make_runtime(kept_memory_limit=1.5)
    with pytest.raises(OverflowError):
        make_runtime(kept_memory_limit=-1)
