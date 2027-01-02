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


def test_sql_text_that_is_written_out_has_no_limit(session):
    # Nothing has to be computed for it.
    assert column(session, LAG.format("'" + "x" * 17_000_000 + "'")) == [17_000_000, 1]


def test_sql_constant_beyond_a_lower_limit_of_the_session():
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit=4 << 20) as small:
        small.register("t", T)
        with pytest.raises(qe.ResourceLimitError, match="limit=4194304 bytes"):
            small.sql(LAG.format("repeat('x', 5000000)"))
        assert column(small, LAG.format("repeat('x', 5000)")) == [5000, 1]
