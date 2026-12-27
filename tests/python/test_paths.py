"""Filesystem paths cross the binding boundary before worker execution."""
import os
import sys
import threading

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="Parquet component not selected")


def test_pathlike_scan_and_sink(tmp_path):
    source, target = tmp_path / "données.parquet", tmp_path / "résultat.parquet"
    pq.write_table(pa.table({"x": [1, None, 3]}), source, compression="zstd")
    caller = threading.get_ident()
    calls = []

    class Path:
        def __fspath__(self):
            calls.append(threading.get_ident())
            return str(target)

    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(source).select((qe.col("x") + 1).alias("next"))
        query.write_parquet(Path())
        assert pa.table(session.scan_parquet(target).collect()).to_pydict() == {"next": [2, None, 4]}
    assert calls == [caller]


def test_null_character_does_not_alias_an_existing_path(tmp_path):
    path = tmp_path / "keep.parquet"
    pq.write_table(pa.table({"x": [7]}), path)
    original = path.read_bytes()
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError):
            session.scan_parquet(str(path) + "\x00ignored")
        query = session.from_arrow(pa.record_batch({"x": [99]}))
        with pytest.raises(ValueError):
            query.write_parquet(str(path) + "\x00ignored", overwrite=True)
    assert path.read_bytes() == original


@pytest.mark.skipif(sys.platform != "linux", reason="Linux filesystem byte-name support")
def test_pathlike_surrogateescaped_filename(tmp_path):
    path = tmp_path / os.fsdecode(b"data-\xff.parquet")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.from_arrow(pa.record_batch({"x": [2, None, 4]})).write_parquet(path)
        assert pa.table(session.scan_parquet(path).collect()).to_pydict() == {"x": [2, None, 4]}
        assert pa.table(session.scan_parquet([str(path), path]).collect()).to_pydict() == {
            "x": [2, None, 4] * 2}


def test_multi_file_paths_bind_at_planning(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    pq.write_table(pa.table({"x": [1]}), "a")
    pq.write_table(pa.table({"x": [2]}), "b")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(["b", "a"])
        monkeypatch.chdir(tmp_path.parent)
        assert pa.table(scan.collect()).column("x").to_pylist() == [2, 1]
        pq.write_table(pa.table({"x": [9]}), tmp_path / "replacement")
        (tmp_path / "replacement").replace(tmp_path / "b")
        with pytest.raises(OSError, match="changed"):
            scan.collect()

@pytest.mark.parametrize("path", [b"data.parquet", bytearray(), [b"a.parquet"], [bytearray(b"a")]])
def test_scan_rejects_byte_paths(path):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(TypeError):
            session.scan_parquet(path)
