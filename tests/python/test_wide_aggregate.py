# SPDX-License-Identifier: MIT
"""Behavioral tests for fused and cached linear integer SUM expressions."""

import os
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe


@pytest.mark.parametrize("arrow_type", [
    pa.int8(), pa.int16(), pa.int32(), pa.int64(),
    pa.uint8(), pa.uint16(), pa.uint32(),
])
@pytest.mark.parametrize("nullable", [False, True])
def test_wide_linear_integer_sums_match_exact_reference(arrow_type, nullable):
    vals = [
        None if (nullable and i % 7 == 0) else ((i * 13) % 100 - (0 if pa.types.is_unsigned_integer(arrow_type) else 40))
        for i in range(500)
    ]
    flags = [i % 3 != 0 for i in range(500)]
    batch = pa.record_batch({
        "w": pa.array(vals, arrow_type),
        "f": pa.array(flags, pa.bool_()),
    }).slice(5, 480)
    sliced_vals = vals[5:485]
    sliced_flags = flags[5:485]

    non_null_all = [v for v in sliced_vals if v is not None]
    non_null_filt = [v for v, f in zip(sliced_vals, sliced_flags) if f and v is not None]

    sums_sql = ", ".join(
        ['SUM("w")']
        + [f'SUM("w" + {k})' for k in range(1, 30)]
        + ['SUM("w" - 17)', 'SUM(100 - "w")', 'SUM(25 + "w")']
    )

    with qe.Runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        s.register("t", pa.Table.from_batches([batch]))

        res_all = pa.table(s.sql(f"SELECT {sums_sql} FROM t").collect())
        base_sum = sum(non_null_all)
        base_cnt = len(non_null_all)
        expected_all = (
            [base_sum]
            + [base_sum + k * base_cnt for k in range(1, 30)]
            + [base_sum - 17 * base_cnt, 100 * base_cnt - base_sum, base_sum + 25 * base_cnt]
        )
        assert [res_all.column(i)[0].as_py() for i in range(res_all.num_columns)] == expected_all

        res_filt = pa.table(s.sql(f"SELECT {sums_sql} FROM t WHERE f").collect())
        f_sum = sum(non_null_filt)
        f_cnt = len(non_null_filt)
        expected_filt = (
            [f_sum]
            + [f_sum + k * f_cnt for k in range(1, 30)]
            + [f_sum - 17 * f_cnt, 100 * f_cnt - f_sum, f_sum + 25 * f_cnt]
        )
        assert [res_filt.column(i)[0].as_py() for i in range(res_filt.num_columns)] == expected_filt


def test_linear_integer_sums_all_null_and_null_literal():
    table = pa.table({"w": pa.array([None, None, None], pa.int16())})
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        s.register("t", table)
        res = pa.table(s.sql('SELECT SUM("w"), SUM("w" + 5), SUM(10 - "w") FROM t').collect())
        assert [res.column(i)[0].as_py() for i in range(3)] == [None, None, None]

    table2 = pa.table({"w": pa.array([1, 2, 3], pa.int32())})
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        s.register("t", table2)
        res = pa.table(s.sql('SELECT SUM("w" + CAST(NULL AS BIGINT)), SUM("w" + 1) FROM t').collect())
        assert [res.column(i)[0].as_py() for i in range(2)] == [None, 9]


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_q29_shape_90_sums_on_parquet(tmp_path):
    path = tmp_path / "hits.parquet"
    vals = [(i * 37) % 1920 for i in range(20_000)]
    pq.write_table(pa.table({"ResolutionWidth": pa.array(vals, pa.int16())}), path, row_group_size=5000)

    exprs = ", ".join(['SUM("ResolutionWidth")'] + [f'SUM("ResolutionWidth" + {k})' for k in range(1, 90)])
    with qe.Runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("hits", s.scan_parquet(str(path)))
        res = pa.table(s.sql(f"SELECT {exprs} FROM hits").collect())
        base = sum(vals)
        n = len(vals)
        expected = [base] + [base + k * n for k in range(1, 90)]
        assert [res.column(i)[0].as_py() for i in range(90)] == expected
        del res
        stats = rt.stats()
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
