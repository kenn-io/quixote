"""Decimals with more digits than their type allows. tests/native/large_decimals_test.cc has the others."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import declare_precision

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")


def test_a_list_in_a_parquet_file(tmp_path):
    path = tmp_path / "lists.parquet"
    with qe.Session() as session:
        for last, fits in ((3, True), (2**64 + 700, False)):
            numbers = [700, None, -5, 2**62, -(2**63), 2**63 - 1] * 50 + [last]
            words = b"".join((2**64 + 5 if n is None else n).to_bytes(16, "little", signed=True) for n in numbers)
            values = pa.Array.from_buffers(pa.decimal128(38, 2), len(numbers), [pa.array([n is not None for n in numbers]).buffers()[1], pa.py_buffer(words)])
            pq.write_table(pa.table({"d": pa.ListArray.from_arrays(pa.array([0, 7, 7, len(numbers)], pa.int32()), values)}), path, store_schema=False)
            declare_precision(path, "element", 12)
            query = session.scan_parquet(path)
            if fits:
                assert [None if d is None else int(d.scaleb(2)) for row in query.collect().to_arrow()["d"].to_pylist() for d in row] == numbers
            else:
                with pytest.raises(ValueError, match="Parquet column \"d\" has a value with more digits"):
                    query.collect()
