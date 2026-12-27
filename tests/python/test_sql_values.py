"""VALUES from Python. tests/sql_templates/values.py and tests/sql/tables/values.test have what it answers."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session:
        yield session


def rows(result):
    return [tuple(row.values()) for row in result.to_pylist()]


def collect(session, sql):
    return pa.table(session.sql(sql).collect())


def test_the_plan_does_not_grow_with_the_rows(session):
    # A branch for each row made a statement take time that grew with the square of their number.
    def plan(count):
        return session.sql("SELECT * FROM (VALUES " + ", ".join(row.replace("K", str(k)) for k in range(count)) + ") v(a, b, c)").explain()

    for row in ("(K, 'xK', -K.5)", "([K, NULL], {'a': K, 'b': ['K']}, [[K.5], []])"):
        assert plan(500) == plan(2)


def test_parameters(session):
    adbc = pytest.importorskip("adbc_driver_manager.dbapi") and pytest.importorskip("quixote.adbc")
    with adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE p (a INTEGER, b VARCHAR)")
        assert cur.adbc_prepare("INSERT INTO p VALUES (?, ?), (?, 'x')").types == [pa.int32(), pa.string(), pa.int32()]
        cur.execute("INSERT INTO p VALUES (?, ?), (?, 'x'), (3, ?)", (1, "a", 2, None))
        cur.executemany("INSERT INTO p VALUES (?, ?), (0, 'z')", [(4, "d"), (5, "e")])
        cur.execute("SELECT * FROM p")
        assert cur.fetchall() == [(1, "a"), (2, "x"), (3, None), (4, "d"), (0, "z"), (5, "e"), (0, "z")]
        assert cur.adbc_prepare("SELECT * FROM (VALUES (?, 1), (2.5, ?)) v").types == [pa.decimal128(2, 1), pa.int64()]


def test_values_over_the_memory_limit():
    values = ", ".join(f"('{k}{'x' * 1000}')" for k in range(300))
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime, query_memory_limit=100_000) as session:
        session.execute("CREATE TABLE t (a VARCHAR)")
        with pytest.raises(qe.ResourceLimitError, match="INSERT into t"):
            session.execute("INSERT INTO t VALUES " + values)
        # A query that reads the rows one after the other needs less memory than all of them take.
        assert rows(collect(session, f"SELECT count(*) AS c, max(length(a)) AS m FROM (VALUES {values}) v(a)")) == [(300, 1003)]
        lists = values.replace("('", "(['").replace("')", "'])")
        assert rows(collect(session, f"SELECT count(*) AS c, max(length(a[1])) AS m FROM (VALUES {lists}) v(a)")) == [(300, 1003)]
