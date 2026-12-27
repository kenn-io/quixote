# SPDX-License-Identifier: MIT
"""Whole numbers with more than 64 bits in SQL. DuckDB is the reference."""

import os
from decimal import Decimal as D

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

TOP = 2**64 - 1
T = pa.table({
    "k": [0, 1, 2, 3],
    "u": pa.array([0, TOP, 2**63, None], pa.uint64()),
    "b": pa.array([2**63 - 1, -(2**63), 0, None], pa.int64()),
    "i": pa.array([1, -1, 0, None], pa.int32()),
    "d": pa.array([D(2**64), D(-1), D(10) ** 20, None], pa.decimal128(25, 0)),
    "p": pa.array([D("18446744073709551615.5"), D("0.5"), D(-1), None], pa.decimal128(24, 1)),
    "f": [2.0**64, -1.0, 1e30, None],
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_statistics_skip_row_groups(session, tmp_path):
    path = tmp_path / "ids.parquet"
    table = pa.table({"k": range(6), "u": pa.array([1, 2, 2**63, 2**63 + 1, TOP - 1, TOP], pa.uint64()), "d": pa.array([D(-(2**65)), D(0), D(1), D(2), D(3), D(4)], pa.decimal128(25, 0))})
    pq.write_table(table, path, row_group_size=2)
    for condition, found, pruned in (
            (f"u = {TOP}", [5], 2), (f"u >= {2**63}", [2, 3, 4, 5], 1), (f"u IN ({TOP}, {2**63})", [2, 5], 1), (f"u BETWEEN {2**63} AND {2**63 + 1}", [2, 3], 2), (f"{TOP} = u", [5], 2), (f"d < -{2**64}", [0], 2)):
        result = session.sql(f"SELECT k FROM read_parquet('{path}') WHERE {condition} ORDER BY k").collect(profile=True)
        assert pa.table(result)["k"].to_pylist() == found, condition
        scan, = (op for op in result.profile.operators if op["name"] == "ParquetScan")
        assert (scan["row_groups_total"], scan["row_groups_pruned"]) == (3, pruned), condition
