# SPDX-License-Identifier: MIT
"""A Parquet scan that feeds a top-K leaves out row groups by their statistics, which other writers cut in other ways.

The answers are those over the same table in memory. parquet_topk_test has the statistics of any other form.
"""
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

GROUP = 256
ORDERS = ["ASC NULLS LAST", "ASC NULLS FIRST", "DESC NULLS LAST", "DESC NULLS FIRST"]


def _keys(shared):
    """4,096 strings in 16 groups, one of them all null. Signed and unsigned bytes sort differently."""
    letters = "aéz€~ß"
    keys = [None if i % 11 == 0 else shared + letters[i // GROUP % 6] + f"{(i * 77) % GROUP + i // GROUP * 1000:05d}" + "é" * (i % 3)
            for i in range(16 * GROUP)]
    keys[5 * GROUP:6 * GROUP] = [None] * GROUP
    # The best keys in either direction lie one to a group, the best one in the last.
    for group in range(16):
        if group != 5:
            keys[group * GROUP + 100] = f"{shared}A{15 - group:02d}"
            keys[group * GROUP + 101] = f"{shared}😀{group:02d}"
    return keys


@pytest.mark.parametrize("writer", ["polars", "duckdb"])
def test_text_keys_with_the_statistics_of_other_writers(tmp_path, writer):
    # Both cut long bounds, Polars after 64 bytes and DuckDB after 256.
    for shared in ("", "p" * 60, "p" * 300):
        table = pa.table({"id": pa.array(range(16 * GROUP), pa.int64()), "k": pa.array(_keys(shared), pa.string())})
        path = str(tmp_path / "t.parquet")
        if writer == "polars":
            pytest.importorskip("polars").from_arrow(table).write_parquet(path, row_group_size=GROUP)
        else:
            pytest.importorskip("duckdb").from_arrow(table).write_parquet(path, row_group_size=GROUP)
        with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
            s.register("ref", table)
            s.register("pq", path)
            for order in ORDERS:
                sql = f"SELECT id, k FROM {{t}} ORDER BY k {order} LIMIT 7"
                assert pa.table(s.sql(sql.format(t="pq")).collect()).to_pylist() == pa.table(s.sql(sql.format(t="ref")).collect()).to_pylist()
