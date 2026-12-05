"""Session.sql / execute / register behavior through the Python API."""
import gc
import os
import weakref

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        yield s


def rows(result):
    return pa.table(result).to_pylist()


def test_sql_returns_lazy_query_with_display_names(session):
    session.register("t", pa.table({"x": [3, 1, 2], "s": ["c", "a", "b"]}))
    query = session.sql("SELECT s, x * 2 AS doubled, sum(x) OVER () FROM t WHERE x > 1 ORDER BY x")
    assert isinstance(query, qe.Query)
    assert [f.name for f in query.schema.fields] == ["s", "doubled", "sum(x) OVER ()"]
    assert rows(query.collect()) == [
        {"s": "b", "doubled": 4, "sum(x) OVER ()": 5},
        {"s": "c", "doubled": 6, "sum(x) OVER ()": 5},
    ]


def test_registered_sources_are_reusable(session, tmp_path):
    data = pa.table({"k": [1, 2, 3]})
    path = tmp_path / "k.parquet"
    pq.write_table(data, path)
    batch = data.to_batches()[0]
    session.register("from_query", session.from_arrow(batch).filter(qe.col("k") > 1))
    session.register("from_result", session.from_arrow(batch).collect())
    session.register("from_batch", next(iter(session.from_arrow(batch).stream())))
    # A stream producer admits one read; register materializes it once.
    session.register("from_stream", pa.RecordBatchReader.from_batches(data.schema, data.to_batches()))
    if os.environ.get("QUIXOTE_TEST_PARQUET"):
        session.register("from_parquet", path)
        session.register("from_parquet_list", [path, path])
    for name in session.tables():
        for _ in range(2):
            count = rows(session.sql(f"SELECT count(*) AS n FROM {name}").collect())
            expected = {"from_query": 2, "from_parquet_list": 6}.get(name, 3)
            assert count == [{"n": expected}], name


def test_register_replaces_and_unregister_removes(session):
    session.register("t", pa.table({"x": [1]}))
    session.register("T", pa.table({"x": [1, 2]}))
    assert rows(session.sql("SELECT count(*) AS n FROM t").collect()) == [{"n": 2}]
    assert session.unregister("t") is True
    assert session.unregister("t") is False
    with pytest.raises(ValueError, match="unknown table"):
        session.sql("SELECT * FROM t")


def test_per_call_tables_do_not_persist(session):
    extra = pa.table({"x": [5, 6]})
    query = session.sql("SELECT sum(x) AS s FROM extra", tables={"extra": extra})
    assert rows(query.collect()) == [{"s": 11}]
    with pytest.raises(ValueError, match="unknown table"):
        session.sql("SELECT * FROM extra")


def test_execute_runs_scripts_and_ddl(session):
    session.register("base", pa.table({"id": [1, 2, 3], "v": [10, 20, 30]}))
    assert session.execute("CREATE VIEW big AS SELECT id FROM base WHERE v > 10") is None
    result = session.execute("CREATE TABLE copy AS SELECT * FROM big; SELECT count(*) AS n FROM copy")
    assert rows(result) == [{"n": 2}]
    assert {"base", "big", "copy"} <= set(session.tables())
    session.execute("DROP VIEW big; DROP TABLE copy")
    assert "big" not in session.tables()


def test_temp_views_can_read_registered_queries(session):
    session.register("q", session.from_arrow(pa.record_batch({"x": [1, 2]})).select(qe.col("x")))
    with pytest.raises(ValueError, match="CREATE TEMP VIEW"):
        session.execute("CREATE VIEW v AS SELECT x + 1 AS y FROM q")
    session.execute("CREATE TEMP VIEW v AS SELECT x + 1 AS y FROM q")
    assert rows(session.sql("SELECT y FROM v ORDER BY y").collect()) == [{"y": 2}, {"y": 3}]


def test_sql_rejects_ddl_and_reports_position(session):
    with pytest.raises(ValueError, match="Session::Execute"):
        session.sql("CREATE VIEW v AS SELECT 1")
    with pytest.raises(ValueError, match="line 2"):
        session.sql("SELECT 1,\n  FROM")
    with pytest.raises(NotImplementedError):
        session.sql("WITH RECURSIVE r AS (SELECT 1) SELECT * FROM r")


def test_foreign_session_query_is_rejected(session):
    with make_runtime() as runtime, qe.Session(runtime) as other:
        foreign = other.from_arrow(pa.table({"x": [1]}))
        with pytest.raises(ValueError, match="different session"):
            session.register("f", foreign)
        with pytest.raises(ValueError, match="different session"):
            session.sql("SELECT * FROM f", tables={"f": foreign})


def test_execute_options_and_profile(session):
    session.register("t", pa.table({"x": list(range(100))}))
    result = session.execute("SELECT sum(x) AS s FROM t", max_contexts=1, profile=True)
    assert rows(result) == [{"s": 4950}]
    assert result.profile is not None


def test_closed_session_releases_registered_producers():
    class Producer:
        def __init__(self, table):
            self.table = table

        def __arrow_c_stream__(self, requested_schema=None):
            return self.table.__arrow_c_stream__(requested_schema)

    producer = Producer(pa.table({"x": [1, 2]}))
    alive = weakref.ref(producer)
    with make_runtime() as runtime, qe.Session(runtime) as s:
        s.register("p", s.from_arrow(producer))
        del producer
        gc.collect()
        assert alive() is not None
        assert rows(s.sql("SELECT sum(x) AS t FROM p").collect()) == [{"t": 3}]
    gc.collect()
    assert alive() is None


def test_lit_null_is_typed():
    with make_runtime() as runtime, qe.Session(runtime) as s:
        result = s.from_arrow(pa.table({"x": [1]})).select(qe.lit_null(qe.Type.utf8).alias("n")).collect()
    assert pa.table(result).schema.field("n").type == pa.string()
    assert rows(result) == [{"n": None}]


def test_parquet_directory_non_ascii_paths(session, tmp_path):
    if not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires the optional Parquet component")
    directory = tmp_path / "café_dir"
    directory.mkdir()
    pq.write_table(pa.table({"x": [1, 2]}), directory / "données.parquet")
    pq.write_table(pa.table({"x": [3]}), directory / "résumé.parquet")
    session.register("dir_tbl", directory)
    assert rows(session.sql("SELECT x FROM dir_tbl ORDER BY x").collect()) == [{"x": 1}, {"x": 2}, {"x": 3}]
    escaped = str(directory).replace("'", "''")
    assert rows(session.sql(f"SELECT sum(x) AS total FROM read_parquet('{escaped}')").collect()) == [{"total": 6}]
