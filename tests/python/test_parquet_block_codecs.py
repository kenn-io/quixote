"""Pages that Quixote compresses with Snappy and LZ4, read by the libraries behind PyArrow and DuckDB."""
import os
import random

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

# Around these sizes the length of a run, or the distance of a match, needs one more byte or is too large.
LIMITS = [60, 256, 270, 2048, 4096, 65_536]


def texts():
    generator = random.Random(8)
    noise = lambda size: generator.randbytes(size)
    sizes = [*range(0, 130), *(limit + i for limit in LIMITS for i in range(-20, 21))]
    for size in sizes:
        yield noise(size)
        yield b"x" * size
        yield (noise(40) * (size // 40 + 1))[:size]
        yield noise(size // 2) + b"=" * (size - size // 2)
        same = noise(min(size // 3, 50))
        yield same + b"-" * (size - 2 * len(same)) + same


@pytest.mark.parametrize("codec", ["snappy", "lz4"])
def test_pages_of_all_sizes(tmp_path, codec):
    values = list(texts())
    table = pa.table({"i": range(len(values)), "b": pa.array(values, pa.binary())})
    path = tmp_path / "t.parquet"
    # Each value has a page of its own.
    with qe.Session() as session:
        session.from_arrow(table).sink_parquet(path, compression=codec, page_rows=1, row_group_rows=500)
        assert session.scan_parquet(path).collect().to_arrow().equals(table)
    assert pq.read_metadata(path).row_group(0).column(1).compression == {"snappy": "SNAPPY", "lz4": "LZ4_RAW"}[codec]
    assert pq.read_table(path).equals(table)
    with duckdb.connect() as db:
        assert db.execute(f"SELECT b FROM '{path}' ORDER BY i").to_arrow_table()["b"].combine_chunks().equals(table["b"].combine_chunks())


@pytest.mark.parametrize("codec", ["snappy", "lz4"])
def test_one_page_of_many_megabytes(tmp_path, codec):
    generator = random.Random(9)
    words = [generator.randbytes(generator.randrange(1, 30)) for _ in range(3000)]
    large = b"".join(generator.choices(words, k=400_000)) + generator.randbytes(2**24 + 5) + b"end" * 1000
    table = pa.table({"b": pa.array([large, large[::-1]], pa.binary())})
    path = tmp_path / "t.parquet"
    with qe.Session() as session:
        session.from_arrow(table).sink_parquet(path, compression=codec, page_rows=1)
        assert session.scan_parquet(path).collect().to_arrow().equals(table)
    assert pq.read_table(path).equals(table)
    with duckdb.connect() as db:
        assert [row[0] for row in db.execute(f"SELECT b FROM '{path}'").fetchall()] == table["b"].to_pylist()
