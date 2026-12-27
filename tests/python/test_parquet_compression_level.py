"""`compression_level` for Parquet files: what it takes in Python, and that other readers read the files.
Sizes, memory and COMPRESSION_LEVEL in COPY are in tests/native/parquet_write_level_test.cc."""
import os

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


def test_levels(tmp_path):
    table = pa.table({"id": range(5000), "text": [f"{i * 7919 % 1009} and {i * 104729 % 997}" for i in range(5000)], "list": [[i / 7] * (i % 3) for i in range(5000)]})
    files = {}
    with qe.Session() as session, duckdb.connect() as db:
        for level in (None, 1, 9, 22):
            path = tmp_path / f"{level}.parquet"
            session.from_arrow(table).write_parquet(path, compression_level=level)
            files[level] = path.read_bytes()
            assert {pq.read_metadata(path).row_group(0).column(i).compression for i in range(3)} == {"ZSTD"}
            assert pq.read_table(path).equals(table)
            assert db.execute(f"SELECT id, text, list FROM '{path}'").fetchall() == [tuple(row.values()) for row in table.to_pylist()]
        session.from_arrow(table).write_parquet(tmp_path / "default.parquet")
    assert files[None] == files[1] == (tmp_path / "default.parquet").read_bytes()
    assert len(files[1]) > len(files[22])


def test_wrong_levels(tmp_path):
    with qe.Session() as session:
        query = session.from_arrow(pa.table({"x": [1]}))
        for error, message, options in [
                *((ValueError, "from 1 to 22", {"compression_level": level}) for level in (0, -1, 23, 2**40, -2**80)),
                *((TypeError, "compression_level must be an integer or None", {"compression_level": level}) for level in (True, "9", 9.0)),
                (ValueError, "only zstd has a compression level", {"compression": "gzip", "compression_level": 1})]:
            with pytest.raises(error, match=message):
                query.write_parquet(tmp_path / "t.parquet", **options)
    assert not list(tmp_path.iterdir())
