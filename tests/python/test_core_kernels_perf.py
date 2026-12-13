# SPDX-License-Identifier: MIT
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()])
def test_grouped_float_average_fits_the_sum_budget(dtype):
    batch = pa.record_batch({
        "k": [0, 1, 2, 3, 4, 5, 6, 7, 1, 2, 3, 0],
        "x": pa.array([99, 1, None, 4, 5, 6, -1, 0, 2, None, None, 99], dtype),
    }).slice(1, 10)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        groups = session.from_arrow(batch).group_by("k")
        # Both reductions need a double and a count per group. Measure the
        # grant on this build so the test is independent of allocator sizes.
        totals = groups.agg(qe.col("x").sum().alias("v")).collect()
        assert pa.table(totals).sort_by("k")["v"].to_pylist() == [3, None, 4, 5, 6, -1, 0]
        del totals
        limit = runtime.stats()["peak_working_bytes"]
        result = groups.agg(qe.col("x").avg().alias("v")).collect(memory_limit=limit)
        assert pa.table(result).sort_by("k")["v"].to_pylist() == [1.5, None, 4, 5, 6, -1, 0]
        assert runtime.stats()["working_live_bytes"] == 0


def test_grouped_float_averages_after_selection():
    # Slice through a validity byte and leave three selected rows in the tail.
    batch = pa.record_batch({
        "k": [9] + [0, 1, 0, 1] * 16 + [0, 1, 1],
        "keep": [None] + [1, 1, 0, None] * 16 + [1, 1, 1],
        "x": [99.0] + [0.5, None, 37.0, 37.0] * 16 + [9.0, 4.0, 8.0],
    }).slice(1)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", batch)
        query = session.sql("SELECT k, avg(x), avg(DISTINCT x) FROM t "
                            "WHERE keep = 1 GROUP BY k ORDER BY k")
        assert [col.to_pylist() for col in pa.table(query.collect()).columns] == [
            [0, 1], [1, 6], [4.75, 6],
        ]
        assert runtime.stats()["working_live_bytes"] == 0


def test_float_average_with_wide_neighbors():
    high = 2**64 - 1
    big = Decimal(10**38 - 1)
    table = pa.table({
        "k": [1, 1, 1, 2],
        "i": pa.array([high, high, None, 3], pa.uint64()),
        "x": [0.5, 0.5, 2.0, None],
        "d": pa.array([big, big, None, 7], pa.decimal128(38, 0)),
    })
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        query = session.sql("SELECT k, avg(i), avg(x), avg(d), avg(DISTINCT x) "
                            "FROM t GROUP BY k ORDER BY k")
        assert [col.to_pylist() for col in pa.table(query.collect()).columns] == [
            [1, 2], [float(high), 3], [1, None], [float(big), 7], [1.25, None],
        ]
        with pytest.raises(ValueError, match="decimal sum overflow"):
            session.sql("SELECT k, avg(x), sum(d) FROM t GROUP BY k").collect()
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize(("values", "expected"), [
    ([], [None, None]),
    ([None], [None, None]),
    ([None, 0.5, 2.0, 0.5], [1, 1.25]),
])
def test_float_averages_without_wide_aggregates(values, expected):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"x": pa.array(values, pa.float64())}))
        result = session.sql("SELECT avg(x), avg(DISTINCT x) FROM t").collect()
        assert [col[0].as_py() for col in pa.table(result).columns] == expected
        assert runtime.stats()["working_live_bytes"] == 0
