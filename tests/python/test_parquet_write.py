"""Writing a Parquet file from Python: the arguments, what an error leaves behind, and files of other writers in every codec.
How a column is stored is in tests/native/parquet_write_choices_test.cc, and what others read of it in test_parquet_write_readers.py."""
import os
from decimal import Decimal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.fixture
def session():
    """Afterwards nothing of the memory is in use."""
    with make_runtime(cpu_threads=4, io_threads=2) as runtime, qe.Session(runtime) as session:
        yield session
        stats = runtime.stats()
        assert stats["held_bytes"] == stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0


def test_a_file_is_replaced_only_if_asked(tmp_path, session):
    path = tmp_path / "t.parquet"
    query = session.from_arrow(pa.table({"x": [1, None, 600, 3] * 1000, "y": [10, 20, 30, 40] * 1000}))
    assert query.filter(qe.col("x") < 512).write_parquet(str(path), compression="uncompressed", row_group_rows=501, page_rows=257, max_contexts=4) is None
    assert pq.read_table(path).to_pydict() == {"x": [1, 3] * 1000, "y": [10, 40] * 1000}
    assert pq.read_metadata(path).num_row_groups == 4
    with pytest.raises(OSError):
        query.write_parquet(path)
    assert pq.read_table(path).num_rows == 2000
    # The new file can come from the old one.
    session.scan_parquet(path).group_by("x").agg(qe.count_rows().alias("n")).write_parquet(path, overwrite=True)
    assert sorted(zip(*pq.read_table(path).to_pydict().values())) == [(1, 1000), (3, 1000)]
    assert list(tmp_path.iterdir()) == [path]


def test_wrong_options(tmp_path, session):
    path = tmp_path / "t.parquet"
    path.write_bytes(b"old")
    query = session.from_arrow(pa.table({"x": [1, 2]}))
    for error, options in [(TypeError, {"page_rows": True}), (TypeError, {"row_group_rows": True, "page_rows": 1}), (TypeError, {"page_rows": False}), (TypeError, {"row_group_rows": False}),
                           (OverflowError, {"page_rows": -1}), (OverflowError, {"row_group_rows": 1 << 32}), (ValueError, {"page_rows": 0}), (ValueError, {"row_group_rows": 0}),
                           (ValueError, {"page_rows": 2, "row_group_rows": 1}), (ValueError, {"compression": "unknown"})]:
        with pytest.raises(error):
            query.write_parquet(path, overwrite=True, **options)
        assert path.read_bytes() == b"old" and list(tmp_path.iterdir()) == [path], options


def test_a_write_that_fails_leaves_the_old_file(tmp_path, session):
    path = tmp_path / "t.parquet"
    path.write_bytes(b"old")
    batch = pa.record_batch({"k": ["apple", "pear", "pear", "apple"] * 4, "v": pa.array([None, 0, 42, 42] * 4, pa.uint8())})

    def batches(then):
        yield batch
        then()
        yield batch

    def fail():
        raise ValueError("the source has failed")

    for error, then, options in [(ValueError, fail, {}), (qe.CancelledError, session.cancel, {}), (qe.ResourceLimitError, lambda: None, {"memory_limit": "1 KiB"})]:
        source = pa.RecordBatchReader.from_batches(batch.schema, batches(then))
        with pytest.raises(error):
            session.from_arrow(source).write_parquet(path, overwrite=True, row_group_rows=16, page_rows=8, **options)
        assert path.read_bytes() == b"old" and list(tmp_path.iterdir()) == [path], error
    session.from_arrow(batch).write_parquet(path, overwrite=True)
    assert pq.read_table(path).equals(pa.Table.from_batches([batch]))


def test_files_of_other_writers(tmp_path, session):
    """Each type with and without nulls, in every codec, and then the same from a file of Quixote."""
    table = pa.table({
        "key": pa.array([None, 1, 4, -2] * 512, pa.int32()), "sequence": range(2048), "flag": [True, False, None, True] * 512, "value": [None, 1.5, -0.25, 10.0] * 512,
        "label": ["repeated" * 50, "ä", "", None] * 512, "day": pa.array([1, -2, None, 45] * 512, pa.date32()), "price": pa.array([Decimal("1.23"), None] * 1024, pa.decimal128(24, 2))})
    full = pa.schema([pa.field(f"{field.name}_required", field.type, nullable=False) for field in table.schema])
    table = pa.Table.from_arrays([*table.columns, *(column.fill_null(column.drop_null()[0]) for column in table.columns)], schema=pa.schema([*table.schema, *full]))
    duckdb_names = {"uncompressed": "UNCOMPRESSED", "snappy": "SNAPPY", "lz4": "LZ4_RAW", "gzip": "GZIP", "zstd": "ZSTD"}
    ours = tmp_path / "ours.parquet"
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("source", table)
        for codec, name in duckdb_names.items():
            files = {writer: tmp_path / f"{writer}.{codec}.parquet" for writer in ("arrow1", "arrow2", "duckdb")}
            for version in "12":
                pq.write_table(table, files[f"arrow{version}"], compression="none" if codec == "uncompressed" else codec, data_page_version=f"{version}.0", use_dictionary=["label", "key"],
                               column_encoding={"sequence": "DELTA_BINARY_PACKED"})
            db.execute(f"COPY source TO '{files['duckdb']}' (FORMAT PARQUET, COMPRESSION {name})")
            for writer, path in files.items():
                want = table if writer != "duckdb" else table.cast(pa.schema([field.with_nullable(True) for field in table.schema]))
                assert pq.read_metadata(path).row_group(0).column(0).compression == name.removesuffix("_RAW")
                assert pa.table(session.scan_parquet(path).collect()).equals(want), path
                session.scan_parquet(path).write_parquet(ours, compression=codec, page_rows=257, overwrite=True)
                assert pa.table(session.scan_parquet(ours).collect()).equals(want), path
                assert pq.read_table(ours).equals(want), path
                assert db.read_parquet(str(ours)).to_arrow_table().equals(db.sql("FROM source").to_arrow_table()), path
