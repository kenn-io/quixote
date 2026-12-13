import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.mark.parametrize("dictionary", [False, True])
def test_partition_statistics_and_page_offsets_are_local(tmp_path, dictionary):
    paths = [tmp_path / f"{i}.parquet" for i in range(3)]
    for path, start, codec in zip(paths, [0, 8, 16], ["snappy", "zstd", "lz4"]):
        rows = range(start, start + 8)
        table = pa.table({"key": rows, "unused": [None, "x"] * 4,
                          "label": [str(i) * 32 for i in rows]})
        pq.write_table(table, path, row_group_size=4, max_rows_per_page=2, write_batch_size=2,
                       write_page_index=True, use_dictionary=dictionary, compression=codec)

    # Damage the first payload page of the matching group. Only the second
    # page can have a match, and the two other files have disjoint bounds.
    chunk = pq.read_metadata(paths[1]).row_group(1).column(2)
    with paths[1].open("r+b") as f:
        f.seek(chunk.data_page_offset)
        f.write(bytes(8))
    with make_runtime(cpu_threads=4, io_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(paths, columns=["label", "key"])
        with pytest.raises(ValueError):
            scan.collect()
        result = scan.filter(qe.col("key") == 14).collect(profile=True)
        assert pa.table(result).to_pydict() == {"label": ["14" * 32], "key": [14]}
        op, = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
        assert op["row_groups_pruned"] == 5
        assert op["pages_pruned"] >= 1
        assert runtime.stats()["working_live_bytes"] == 0


def test_unprojected_partition_path_still_checked(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    pq.write_table(pa.table({"key": [1, 2], "unused": [3, 4]}), a, store_schema=False)
    data = bytearray(a.read_bytes())
    # The schema and file-level fields agree. Change only the path in ColumnMetaData.
    data[data.rindex(b"unused")] = ord("X")
    b.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="disagrees with schema"):
            session.scan_parquet([a, b], columns=["key"])


def test_partition_arrow_hints_can_change_without_a_physical_type_change(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    for path, dtype in [(a, pa.string()), (b, pa.large_string())]:
        pq.write_table(pa.table({"key": [1], "s": pa.array(["a"], dtype)}), path)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="incompatible Parquet type"):
            session.scan_parquet([a, b])
        assert session.scan_parquet([a, b], columns=["key"]).to_arrow().to_pydict() == {"key": [1, 1]}


def test_partition_stream_restarts_after_cancel_and_budget_failure(tmp_path):
    paths = [tmp_path / f"{i}.parquet" for i in range(4)]
    table = pa.table({"key": [1, 2, 3, 4], "v": ["a", None, "b", "c"]})
    with pq.ParquetWriter(paths[0], table.schema):
        pass
    pq.write_table(table.slice(0, 0), paths[1])
    for path in paths[2:]:
        pq.write_table(table, path, row_group_size=1, compression="zstd")
    with make_runtime(cpu_threads=2, io_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(paths)
        with pytest.raises(qe.ResourceLimitError):
            scan.collect(memory_limit="1 KiB")
        with scan.stream(max_contexts=1) as stream:
            first = pa.record_batch(next(stream))
            session.cancel()
            with pytest.raises(qe.CancelledError):
                list(stream)
        assert first.to_pydict() == {"key": [1], "v": ["a"]}
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
        assert scan.to_arrow(max_contexts=2, memory_limit="2 MiB").equals(pa.concat_tables([table, table]))


def test_partition_lengths_and_file_versions(tmp_path):
    a, b, c = [tmp_path / name for name in ("a", "b", "c")]
    # The middle file needs a longer Thrift varint for its row count.
    for path, keys in [(a, [1, 2]), (b, range(3, 68)), (c, [68])]:
        pq.write_table(pa.table({"key": keys}), path, row_group_size=16)
    with make_runtime(cpu_threads=3, io_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet([a, b, c])
        assert scan.to_arrow().to_pydict() == {"key": list(range(1, 69))}
        c.replace(b)
        with pytest.raises(OSError, match="changed since planning"):
            scan.filter(qe.col("key") < 68).collect()
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("damage", ["truncated_path", "repeated_count"])
def test_corrupt_later_partition_footer(tmp_path, damage):
    a, b = tmp_path / "a", tmp_path / "b"
    pq.write_table(pa.table({"key": [1, 2], "unused": [3, 4]}), a, store_schema=False)
    data = bytearray(a.read_bytes())
    footer = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    if damage == "truncated_path":
        del data[data.rindex(b"unused") + 3:-8]
    else:
        # Repeat FileMetaData.num_rows with a count of 3 before the STOP.
        data[-9:-9] = bytes([6, 6, 6])
    data[-8:-4] = (len(data) - 8 - footer).to_bytes(4, "little")
    b.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError):
            session.scan_parquet([a, b], columns=[])
