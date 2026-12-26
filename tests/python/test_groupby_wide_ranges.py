# SPDX-License-Identifier: MIT
"""Few integer keys in a wide range: arrays over the range would take many times the memory of the keys."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

KEYS = 20_000


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("gap", [1 << 8, 1 << 9, 1 << 12, 1 << 16])
@pytest.mark.parametrize("statement", ["SELECT DISTINCT k FROM t", "SELECT k, count(*) AS c FROM t GROUP BY k"])
def test_few_keys_take_little_memory(statement, gap, workers):
    keys = [i * 48_271 % KEYS * gap for i in range(KEYS)]
    with make_runtime(cpu_threads=workers) as rt, qe.Session(rt) as s:
        s.register("t", pa.table({"k": pa.array(keys, pa.int64())}))
        result = s.sql(statement).collect(profile=True)
        table = pa.table(result)
        assert sorted(table["k"].to_pylist()) == sorted(keys)
        if "c" in table.column_names:
            assert set(table["c"].to_pylist()) == {1}
        # Bits for a gap of 4,096 take 16 MiB, and counters for a gap of 256 as well.
        assert result.profile.peak_working_bytes < 12 << 20
