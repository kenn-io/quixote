"""The level of Zstd for Parquet files: `compression_level` in Python and COMPRESSION_LEVEL in COPY."""
import os
import random

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.fixture(scope="module")
def table():
    generator = random.Random(3)
    words = ["".join(generator.choices("abcdefgh", k=generator.randrange(2, 9))) for _ in range(500)]
    return pa.table({"id": range(20_000), "text": [" ".join(generator.choices(words, k=12)) for _ in range(20_000)],
                     "list": [[generator.random()] * (i % 3) for i in range(20_000)]})


def write(path, table, **options):
    with qe.Session() as session:
        session.from_arrow(table).write_parquet(path, **options)
    return path.stat().st_size


def test_higher_levels_make_smaller_files_with_the_same_rows(tmp_path, table):
    sizes = [write(tmp_path / f"{level}.parquet", table, compression_level=level) for level in (1, 9, 22)]
    assert sizes[0] > sizes[1] > sizes[2]
    for level in (9, 22):
        path = tmp_path / f"{level}.parquet"
        assert {pq.read_metadata(path).row_group(0).column(i).compression for i in range(3)} == {"ZSTD"}
        assert pq.read_table(path).equals(table)
        with qe.Session() as session, duckdb.connect() as db:
            assert session.scan_parquet(path).collect().to_arrow().equals(table)
            assert db.execute(f"SELECT id, text, list FROM '{path}'").fetchall() == [tuple(r.values()) for r in table.to_pylist()]


def test_a_small_memory_limit_is_enough_for_many_threads(tmp_path):
    """The writer encodes fewer columns at a time, because each of them needs a large workspace."""
    generator = random.Random(4)
    words = ["".join(generator.choices("abcdefgh", k=6)) for _ in range(300)]
    table = pa.table({f"t{i}": [" ".join(generator.choices(words, k=20)) for _ in range(8192)] for i in range(8)})
    with qe.Runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        session.from_arrow(table).write_parquet(tmp_path / "t.parquet", compression_level=9, memory_limit="64 MiB")
    assert pq.read_table(tmp_path / "t.parquet").equals(table)


@pytest.mark.parametrize("level", [1, 19, 22])
def test_empty_pages_need_no_memory(tmp_path, level):
    """Pages of nulls, of empty lists and of empty texts have few bytes or none, which is not an unknown size."""
    table = pa.table({"nulls": pa.nulls(20_000, pa.int64()), "texts": pa.nulls(20_000, pa.string()), "empty texts": [""] * 20_000,
                      "lists": pa.array([[]] * 20_000, pa.list_(pa.string()))})
    path = tmp_path / "t.parquet"
    write(path, table, compression_level=level, memory_limit="8 MiB")
    assert pq.read_table(path).equals(table)


def test_level_one_is_the_default(tmp_path, table):
    write(tmp_path / "default.parquet", table)
    write(tmp_path / "none.parquet", table, compression_level=None)
    write(tmp_path / "one.parquet", table, compression_level=1)
    files = {name: (tmp_path / f"{name}.parquet").read_bytes() for name in ("default", "none", "one")}
    assert files["default"] == files["none"] == files["one"]


def test_copy_takes_the_level(tmp_path, table):
    write(tmp_path / "python.parquet", table, compression_level=12)
    with qe.Session() as session:
        session.register("t", table)
        for i, options in enumerate(["COMPRESSION_LEVEL 12", "COMPRESSION zstd, compression_level 12, OVERWRITE true"]):
            session.execute(f"COPY t TO '{tmp_path}/{i}.parquet' (FORMAT PARQUET, {options})")
            assert (tmp_path / f"{i}.parquet").read_bytes() == (tmp_path / "python.parquet").read_bytes()


@pytest.mark.parametrize("codec", ["snappy", "lz4", "gzip", "uncompressed"])
def test_other_codecs_have_no_level(tmp_path, table, codec):
    path = tmp_path / "t.parquet"
    with pytest.raises(ValueError, match="only zstd has a compression level"):
        write(path, table, compression=codec, compression_level=1)
    with qe.Session() as session:
        session.register("t", table)
        with pytest.raises(ValueError, match="only zstd has a compression level"):
            session.execute(f"COPY t TO '{path}' (FORMAT PARQUET, COMPRESSION {codec}, COMPRESSION_LEVEL 1)")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("level", [0, -1, 23, 2**40, -2**80])
def test_a_level_out_of_range_leaves_no_file(tmp_path, table, level):
    with pytest.raises(ValueError, match="from 1 to 22"):
        write(tmp_path / "t.parquet", table, compression_level=level)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("level", [True, "9", 9.0])
def test_a_level_is_an_integer(tmp_path, table, level):
    with pytest.raises(TypeError, match="compression_level must be an integer or None"):
        write(tmp_path / "t.parquet", table, compression_level=level)


@pytest.mark.parametrize("level, message", [("0", "from 1 to 22"), ("23", "from 1 to 22"), ("99999999999", "from 1 to 22"), ("-1", "expected"),
                                            ("9.5", "expected an integer"), ("'9'", "expected an integer"), ("high", "expected an integer")])
def test_copy_rejects_other_levels(tmp_path, level, message):
    with qe.Session() as session, pytest.raises(ValueError, match=message):
        session.execute(f"COPY (SELECT 1 AS x) TO '{tmp_path}/t.parquet' (FORMAT PARQUET, COMPRESSION_LEVEL {level})")
    assert not list(tmp_path.iterdir())
