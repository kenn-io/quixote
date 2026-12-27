"""Check an installed Parquet engine using only Python's standard library.

Run with uv in the bare wheel environment, passing tests/consumer/numeric.parquet.
"""
import ctypes
from pathlib import Path
import sys
import tempfile

import quixote as qe


class ArrowArray(ctypes.Structure):
    pass


ArrowArray._fields_ = [
    (name, ctypes.c_int64)
    for name in ("length", "null_count", "offset", "n_buffers", "n_children")
] + [
    ("buffers", ctypes.POINTER(ctypes.c_void_p)),
    ("children", ctypes.POINTER(ctypes.POINTER(ArrowArray))),
    ("dictionary", ctypes.POINTER(ArrowArray)),
    ("release", ctypes.c_void_p),
    ("private_data", ctypes.c_void_p),
]


def int64_values(batch):
    # Keep the capsules live until all borrowed C Data pointers have been read.
    capsules = batch.__arrow_c_array__()
    address = ctypes.pythonapi.PyCapsule_GetPointer
    address.argtypes = [ctypes.py_object, ctypes.c_char_p]
    address.restype = ctypes.c_void_p
    array = ctypes.cast(address(capsules[1], b"arrow_array"),
                        ctypes.POINTER(ArrowArray)).contents
    assert array.n_children == 1 and array.null_count == 0
    column = array.children[0].contents
    assert column.n_buffers == 2
    validity = ctypes.cast(column.buffers[0], ctypes.POINTER(ctypes.c_uint8))
    values = ctypes.cast(column.buffers[1], ctypes.POINTER(ctypes.c_int64))
    # C Data permits null_count=-1; the bitmap remains authoritative.
    return [values[index] if not validity or validity[index // 8] & (1 << (index % 8))
            else None for index in range(column.offset, column.offset + column.length)]


def main(fixture):
    with tempfile.TemporaryDirectory(prefix="quixote-bare-") as directory:
        output = str(Path(directory) / "result.parquet")
        with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as runtime:
            with qe.Session(runtime, query_memory_limit="4 MiB") as session:
                query = session.scan_parquet(str(fixture)).filter(qe.col("x") < 512).select(
                    (qe.col("x") + qe.col("y")).alias("z"))
                retained = list(query.stream())
                assert [value for batch in retained for value in int64_values(batch)] == [11, 43]
                ordered = query.sort(qe.SortKey("z", descending=True)).collect()
                assert [value for batch in ordered.iter_batches() for value in int64_values(batch)] == [43, 11]
                result = query.collect()
                assert result.num_rows == 2
                for codec in ("zstd", "snappy", "lz4"):
                    query.write_parquet(output, compression=codec, overwrite=True)
                    with session.scan_parquet(output).stream() as stream:
                        assert [value for batch in stream for value in int64_values(batch)] == [11, 43]
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
        assert [value for batch in retained for value in int64_values(batch)] == [11, 43]
    assert "pyarrow" not in sys.modules and "polars" not in sys.modules
    print("STANDALONE_PARQUET_VALUES_AND_LIFETIMES_OK")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
