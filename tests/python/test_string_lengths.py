# SPDX-License-Identifier: MIT
"""Length and empty-string filters on Arrow arrays with sliced offsets."""

import struct

import pyarrow as pa
import pytest
import quixote as qe


def test_byte_lengths_and_empty_filters(subtests):
    for dtype in [pa.string(), pa.large_string(), pa.binary(), pa.large_binary()]:
        with subtests.test(dtype=str(dtype)):
            # The null row has a nonempty payload. Both offsets and validity are sliced.
            data = pa.py_buffer("skipgonexé\0".encode())
            fmt = "q" if dtype in (pa.large_string(), pa.large_binary()) else "i"
            offsets = pa.py_buffer(b"_" + struct.pack("=" + fmt * 8, 0, 4, 4, 8, 9, 9, 11, 12)).slice(1)
            values = pa.Array.from_buffers(dtype, 7, [pa.py_buffer(b"\xfb"), offsets, data]).slice(1)
            required = pa.Array.from_buffers(dtype, 7, [None, offsets, data]).slice(1)
            batch = pa.record_batch({"s": values, "t": required, "i": range(6)})
            empty = qe.lit("" if pa.types.is_string(dtype) or pa.types.is_large_string(dtype) else b"")
            s, i = qe.col("s"), qe.col("i")
            with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
                q = session.from_arrow(batch)
                out = pa.table(q.select(s.byte_length(), qe.col("t").byte_length()).collect())
                assert out[0].to_pylist() == [0, None, 1, 0, 2, 1]
                assert out[1].to_pylist() == [0, 4, 1, 0, 2, 1]
                for expr in [s == empty, empty == s]:
                    assert pa.table(q.filter(expr).select(i).collect())[0].to_pylist() == [0, 3]
                for expr in [s != empty, empty != s]:
                    out = pa.table(q.filter((i != 2) & expr).select(i, qe.col("t").byte_length()).collect())
                    assert [c.to_pylist() for c in out.columns] == [[4, 5], [2, 1]]


def test_length_counts_code_points_across_blocks(subtests):
    for dtype in [pa.string(), pa.large_string()]:
        with subtests.test(dtype=str(dtype)):
            values = ["", "\0", "é雪😀e\u0301", "a" * 31 + "😀", "雪" * 32, "b" * 64, "😀" * 17]
            batch = pa.record_batch({"s": pa.array(["skip", *values], dtype).slice(1)})
            with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
                session.register("t", batch)
                result = pa.table(session.sql(
                    "select length(s), octet_length(s), length(s || 'é') from t"
                ).collect())
                assert result[0].to_pylist() == [0, 1, 5, 32, 32, 64, 17]
                assert result[1].to_pylist() == [0, 1, 12, 35, 96, 64, 68]
                assert result[2].to_pylist() == [1, 2, 6, 33, 33, 65, 18]
                result = pa.table(session.sql(
                    "select octet_length(s) from t where s <> '' and s <> 'b'"
                ).collect())
                assert result[0].to_pylist() == [1, 12, 35, 96, 64, 68]
