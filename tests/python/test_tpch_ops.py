"""TPC-H expression and key contracts through Arrow inputs and outputs."""
from datetime import date
from decimal import Decimal

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def test_join_build_string_key_budget():
    # No output pairs. The only large allocation belongs to the build key.
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        probe = session.from_arrow(pa.record_batch({"s": ["missing"]}))
        build = session.from_arrow(pa.record_batch({"s": ["x" * 1024**2]}))
        assert probe.join(probe, "s", how="semi").collect(memory_limit="512 KiB").num_rows == 1
        with pytest.raises(qe.ResourceLimitError):
            probe.join(build, "s", how="semi").collect(memory_limit="512 KiB")
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
        assert probe.join(build, "s").collect().num_rows == 0


def test_nested_string_filter_and_decimal_branch_errors():
    batch = pa.record_batch({"s": ["zz", "雪🔥", "🔥", "", None], "i": [1, 2, 3, 4, 5]})
    s = qe.col("s")
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(batch)
        assert pa.table(q.filter(s.like("_")).select(s.substr(0, 2)).collect())[0].to_pylist() == ["🔥"]
        assert pa.table(q.filter(s.like("%")).filter(s.substr(2, 1).is_in(["🔥", "z"]))
                        .select(qe.col("i")).collect())[0].to_pylist() == [1, 2]
        with pytest.raises(ValueError):
            s.substr(1, -1)
        with pytest.raises(TypeError):
            q.filter(s.is_in([1]))
        with pytest.raises(TypeError):
            q.select(qe.if_else(s, 1, 0))
        with pytest.raises(TypeError):
            q.select(s.year())
        bad = qe.lit(Decimal("9" * 38)) + Decimal(1)
        assert pa.table(q.select(qe.if_else(False, bad, 0)).collect())[0].to_pylist() == [0] * 5
        with pytest.raises(ValueError):
            q.select(qe.if_else(True, bad, 0)).collect()


def test_date32_year_across_gregorian_eras():
    leap_day = (date(2000, 2, 29) - date(1970, 1, 1)).days
    offsets = [leap_day + era * 146097 for era in (-1000, -5, 0, 1000)]
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        days = pa.array(offsets, pa.int32()).cast(pa.date32())
        result = session.from_arrow(pa.record_batch({"d": days})).select(qe.col("d").year()).collect()
        assert pa.table(result)[0].to_pylist() == [-398000, 0, 2000, 402000]


def test_decimal_case_checks_only_the_selected_value():
    table = pa.record_batch({
        "p": [True, False],
        "whole": pa.array([Decimal(1), Decimal("9" * 38)], pa.decimal128(38, 0)),
        "fraction": pa.array([Decimal(".25"), Decimal(".75")], pa.decimal128(38, 2)),
    })
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(table)
        a, b = qe.col("whole"), qe.col("fraction")
        result = pa.table(source.select(qe.if_else(qe.col("p"), a, b)).collect())[0]
        assert result.type == pa.decimal128(38, 2)
        assert result.to_pylist() == [Decimal("1.00"), Decimal("0.75")]
        with pytest.raises(ValueError):
            source.select(qe.if_else(~qe.col("p"), a, b)).collect()


def test_distinct_budget_failure_releases_group_state():
    values = pa.record_batch({"k": [str(i) for i in range(16000)]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(values).group_by("k").agg()
        with pytest.raises(qe.ResourceLimitError):
            q.collect(memory_limit="128 KiB")
        assert runtime.stats()["active_reserved_bytes"] == runtime.stats()["working_live_bytes"] == 0
        assert q.collect().num_rows == values.num_rows
