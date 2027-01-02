"""Chained query.filter() calls and Sancho where lines."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1, memory_limit="128 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="64 MiB") as session:
            yield session


def test_many_chained_filters(session):
    q = session.sql("SELECT id FROM range(0, 10) AS t(id)")
    kept = []
    for i in range(8000):
        if i == 250:
            q = q.filter(qe.col("id") >= 4)
        elif i == 7750:
            q = q.filter(qe.col("id") <= 4)
        else:
            q = q.filter(qe.col("id") >= 0)
        kept.append(q)
    assert pa.table(q.collect()).column("id").to_pylist() == [4]
    assert pa.table(kept[500].collect()).column("id").to_pylist() == [4, 5, 6, 7, 8, 9]


def test_invalid_filter_fails_immediately(session):
    q = session.sql("SELECT id FROM range(0, 5) AS t(id)").filter(qe.col("id") >= 0)
    with pytest.raises(Exception):
        q.filter(qe.col("missing") == 1)
    with pytest.raises(TypeError):
        q.filter(qe.col("id"))


def test_sancho_many_where_lines(session):
    session.register("src", session.sql("SELECT id FROM range(0, 10) AS t(id)"))
    lines = ["input src", "  id : int", "", "table out: each row of src"]
    lines.extend("  where id == 6" if i == 4000 else "  where id >= 0" for i in range(8000))
    lines.append("  keep id")
    out = pa.table(session.sancho("\n".join(lines)).collect())
    assert out.column("id").to_pylist() == [6]
