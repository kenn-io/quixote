"""A query whose limit nobody has set gets more than a quarter of the runtime's memory. The native test has the other rules."""

import pytest

import quixote as qe

GROUPS = "SELECT range * 7046029 % 1000000007 AS x, count(*) AS n FROM range(1200000) GROUP BY 1"
MIB = 1 << 20


def ran(session, directory, **options):
    before = session.runtime.stats()["total_spilled_bytes"]
    result = session.sql(GROUPS).collect(profile=True, **options)
    assert result.num_rows == 1200000
    return result.profile.memory_limit, session.runtime.stats()["total_spilled_bytes"] - before


def test_the_usual_limit_can_rise_and_a_set_one_cannot(tmp_path):
    with qe.Runtime(cpu_threads=4, memory_limit=160 * MIB, spill_directory=str(tmp_path)) as runtime:
        with qe.Session(runtime) as usual, qe.Session(runtime, query_memory_limit=40 * MIB) as exact:
            assert usual.query_memory_limit == exact.query_memory_limit == 40 * MIB
            limit, written = ran(usual, tmp_path)
            assert 40 * MIB < limit <= 80 * MIB and written == 0
            for session, options in (exact, {}), (usual, {"memory_limit": 40 * MIB}):
                limit, written = ran(session, tmp_path, **options)
                assert limit == 40 * MIB and written > 0
            assert "MiB" in usual.sql("SELECT 1").collect(profile=True).profile.summary()


def test_without_a_directory_it_no_longer_fails():
    with qe.Runtime(cpu_threads=4, memory_limit=160 * MIB) as runtime:
        with qe.Session(runtime, query_memory_limit=40 * MIB) as exact, pytest.raises(qe.ResourceLimitError):
            exact.sql(GROUPS).collect()
        with qe.Session(runtime) as usual:
            assert usual.sql(GROUPS).collect().num_rows == 1200000


def test_a_query_that_writes_a_file_gets_more_too(tmp_path):
    with qe.Runtime(cpu_threads=4, memory_limit=160 * MIB, spill_directory=str(tmp_path)) as runtime, qe.Session(runtime) as session:
        assert session.sql(GROUPS).sink_parquet(str(tmp_path / "out.parquet"), profile=True).memory_limit > 40 * MIB


def test_the_limit_of_the_environment_is_exact(monkeypatch, tmp_path):
    with qe.Runtime(cpu_threads=4, memory_limit=160 * MIB, spill_directory=str(tmp_path)) as runtime:
        monkeypatch.setattr(qe, "default_runtime", lambda: runtime)
        with qe.Session() as usual:
            assert ran(usual, tmp_path)[0] > 40 * MIB
        monkeypatch.setenv("QUIXOTE_QUERY_MEMORY_LIMIT", str(40 * MIB))
        with qe.Session() as exact:
            limit, written = ran(exact, tmp_path)
            assert limit == 40 * MIB and written > 0
