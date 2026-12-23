"""Constants that SQL has to compute while it plans a statement."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({"i": [1, 2], "s": ["a", "b"]})
LAG = "SELECT length(lag(s, 1, {}) OVER (ORDER BY i)) AS n FROM t ORDER BY i"


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


def column(session, sql):
    return pa.table(session.sql(sql).collect()).column(0).to_pylist()


@pytest.mark.parametrize("sql", [
    LAG.format("repeat('x', 100000000)"), LAG.format("repeat('x', 6000000) || repeat('y', 6000000)"),
    "SELECT * FROM range(length(repeat('x', 100000000)))",
    "SELECT * FROM generate_series(DATE '2024-01-01', DATE '2024-01-02', repeat(' ', 100000000) || '1 day')",
])
def test_sql_constant_that_needs_too_much_memory(session, sql):
    with pytest.raises(qe.ResourceLimitError, match="a constant takes more than 16 MiB to compute"):
        session.sql(sql)


def test_sql_large_values_that_are_no_problem(session):
    # A few megabytes, and a text that is written out.
    assert column(session, LAG.format("repeat('x', 2000000)")) == [2_000_000, 1]
    assert column(session, LAG.format("'" + "x" * 17_000_000 + "'")) == [17_000_000, 1]
    # Where a value does not have to be a constant, the query computes it within its own limit.
    assert column(session, "SELECT length(repeat('x', 100000000))") == [100_000_000]
    assert column(session, "SELECT count(*) FROM t WHERE s < repeat('x', 20000000)") == [2]


def test_sql_constant_beyond_a_lower_limit_of_the_session():
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit=4 << 20) as small:
        small.register("t", T)
        with pytest.raises(qe.ResourceLimitError, match="limit=4194304 bytes"):
            small.sql(LAG.format("repeat('x', 5000000)"))
        assert column(small, LAG.format("repeat('x', 5000)")) == [5000, 1]
