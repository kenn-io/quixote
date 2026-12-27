import os
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

requires_lance = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_LANCE"),
                                    reason="requires the optional Lance component")
TABLES = Path(__file__).parents[1] / "fixtures" / "lance"
HISTORY = TABLES / "history-2.3.lance"


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1, memory_limit="256 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="64 MiB") as session:
            yield session


@requires_lance
def test_values_arrive_in_arrow(session):
    query = session.scan_lance(HISTORY, columns=["id", "k", "name", "price", "v", "tags", "note"])
    rows = pa.table(query.filter(qe.col("id") >= 1046).collect()).to_pylist()
    assert rows == [
        {"id": 1046, "k": 274, "name": "name 346", "price": Decimal("251.50"), "v": [1046.0, None, -1046.0, 0.5],
         "tags": [1046, 1047], "note": "new 1046"},
        {"id": 1047, "k": 193, "name": "name 347", "price": Decimal("251.75"), "v": [1047.0, None, -1047.0, 0.5],
         "tags": [1047, 1048, 1049], "note": "new 1047"},
        {"id": 1048, "k": 112, "name": "name 348", "price": Decimal("252.00"), "v": [1048.0, None, -1048.0, 0.5],
         "tags": [], "note": "new 1048"},
        {"id": 1049, "k": 31, "name": "name 349", "price": Decimal("252.25"), "v": [1049.0, None, -1049.0, 0.5],
         "tags": [1049], "note": "new 1049"},
    ]


@requires_lance
def test_versions_and_paths(session):
    for version, rows in ((1, 900), (2, 486), (3, 636), (None, 636)):
        assert pa.table(session.scan_lance(str(HISTORY), columns=["id"], version=version).collect()).num_rows == rows
    with pytest.raises(FileNotFoundError):
        session.scan_lance(HISTORY, version=5)
    with pytest.raises(FileNotFoundError):
        session.scan_lance(TABLES / "nothing.lance")


@requires_lance
def test_tables_of_sql(session):
    def count(query):
        return pa.table(query.collect())["n"].to_pylist()

    assert count(session.sql("SELECT count(*) AS n FROM read_lance(?)", params=[str(HISTORY)])) == [636]
    assert count(session.sql("SELECT count(*) AS n FROM t", tables={"t": HISTORY})) == [636]
    session.register("h", str(HISTORY) + "/")
    session.register("first", session.scan_lance(HISTORY, version=1))
    assert count(session.sql("SELECT count(*) AS n FROM h")) == [636]
    assert count(session.sql("SELECT count(*) AS n FROM first")) == [900]


@requires_lance
def test_unsupported_columns_are_named(session):
    with pytest.raises(NotImplementedError, match="picture.*blobs"):
        session.scan_lance(TABLES / "unsupported.lance", columns=["id", "picture"])
    rows = session.scan_lance(TABLES / "unsupported.lance", columns=["id"]).collect()
    assert pa.table(rows)["id"].to_pylist() == list(range(10))


@pytest.mark.skipif(bool(os.environ.get("QUIXOTE_TEST_LANCE")), reason="only for a build without Lance")
def test_build_without_lance(session):
    with pytest.raises(NotImplementedError, match="built without Lance support"):
        session.scan_lance(HISTORY)
