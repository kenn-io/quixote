# SPDX-License-Identifier: MIT
"""How the error for text that is not valid UTF-8 leaves the engine. What is valid is in tests/native/parquet_utf8_test.cc."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

MESSAGE = 'Parquet column "name" has a string that is not valid UTF-8, in file ".*bad.parquet"'


@pytest.fixture
def path(tmp_path):
    # Four row groups for several threads to share. The third one has the damage.
    values = [f"{i} straße".encode() + b"\xc3" * (i == 4321) for i in range(6000)]
    text = pa.array(values, pa.binary()).view(pa.string())
    pq.write_table(pa.table({"name": text}), tmp_path / "bad.parquet", row_group_size=1500, write_statistics=False)
    return str(tmp_path / "bad.parquet")


@pytest.mark.parametrize("threads", [1, 4])
def test_every_way_out_of_the_engine(tmp_path, path, threads):
    with qe.Runtime(cpu_threads=threads, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit="1 GiB") as session:
        query = lambda: session.scan_parquet(path).select("name")
        def stream():
            with query().stream() as stream:
                pa.RecordBatchReader.from_stream(stream).read_all()
        ways = [query().collect, query().to_arrow, stream, lambda: query().write_parquet(tmp_path / "copy.parquet")]
        if os.environ.get("QUIXOTE_TEST_VORTEX"):
            ways.append(lambda: query().write_vortex(tmp_path / "copy.vortex"))
        for way in ways:
            with pytest.raises((ValueError, pa.ArrowException), match=MESSAGE):
                way()
        assert sorted(p.name for p in tmp_path.iterdir()) == ["bad.parquet"]


def test_through_adbc(path):
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc
    with quixote.adbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as connection, connection.cursor() as cursor:
        with pytest.raises(Exception, match=MESSAGE):
            cursor.execute(f"SELECT name FROM read_parquet('{path}')")
            cursor.fetch_arrow_table()
