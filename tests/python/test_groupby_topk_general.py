# SPDX-License-Identifier: MIT
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        yield session
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0


def top_input(result):
    return next(op["rows_in"] for op in result.profile.operators if op["name"] == "TopK")


def test_secondary_key_decides_the_whole_boundary(session):
    session.register("t", pa.table({
        "k": ["z", "y", "w", "v", "b", "a", None, "x", "x"] + list("cdefghijkl"),
        "v": [5] * 7 + [4, 2] + [0] * 10,
    }))
    result = session.sql("""
        SELECT k, SUM(v) AS total, k IS NULL AS missing FROM t GROUP BY k
        ORDER BY total DESC, missing DESC, k ASC LIMIT 3 OFFSET 1
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {
        "k": [None, "a", "b"], "total": [5, 5, 5], "missing": [True, False, False],
    }
    # Keep all seven tied groups and the one above the cutoff.
    assert top_input(result) == 8


@pytest.mark.parametrize(("order", "expected"), [
    ("SUM(v) DESC NULLS LAST", ["nan", "inf"]),
    ("MIN(v) ASC NULLS FIRST", ["null", "negative"]),
    ("AVG(v) DESC NULLS FIRST", ["null", "nan"]),
    ("MAX(v) ASC NULLS LAST", ["negative", "zero"]),
    ("AVG(v) ASC NULLS LAST, k ASC", ["negative", "minus_zero"]),
])
def test_floating_primary_order(session, order, expected):
    session.register("t", pa.table({
        "k": ["null", "nan", "zero", "inf", "minus_zero", "negative"] + list("abcdefghijkl"),
        "v": [None, float("nan"), 0.0, float("inf"), -0.0, -1.0] + [1.0] * 12,
    }))
    result = session.sql(f"SELECT k FROM t GROUP BY k ORDER BY {order} LIMIT 2").collect(profile=True)
    assert pa.table(result)["k"].to_pylist() == expected
    assert top_input(result) == (3 if "," in order else 2)


@pytest.mark.parametrize("dtype", [
    pa.int64(), pa.uint64(), pa.decimal128(38, 0), pa.date32(), pa.timestamp("us"), pa.string(),
])
def test_order_by_group_key(session, dtype):
    keys = [7, None, 3, -1, *range(10, 26)]
    if pa.types.is_string(dtype):
        keys = ["z", None, "a\x00b", "a", *list("bcdefghijklmnopq")]
    elif pa.types.is_uint64(dtype):
        keys[0], keys[3] = 2**64 - 1, 1
    elif pa.types.is_decimal(dtype):
        keys[0], keys[3] = Decimal("1e36"), Decimal("-1e36")
    data = pa.table({"k": pa.array(keys, dtype)})
    grouped = session.from_arrow(data).group_by("k").agg(qe.count_rows().alias("n"))
    result = grouped.sort(qe.SortKey("k", nulls_first=True)).limit(2, offset=1).collect(profile=True)
    assert pa.table(result)["k"].to_pylist() == data.take([3, 2])["k"].to_pylist()
    assert top_input(result) == 3


@pytest.mark.parametrize(("limit", "expected", "candidates"), [
    (1, {"k": [1], "m": [None]}, 3),
    (4, {"k": [1, 0, 2, 16], "m": [None, None, "z", "b"]}, 5),
])
def test_parallel_string_extrema(limit, expected, candidates):
    data = pa.table({"k": [*range(18), 2, 16], "v": [None] * 4 + ["a"] * 14 + ["z", "b"]})
    batches = data.to_batches(max_chunksize=4)
    reader = pa.RecordBatchReader.from_batches(data.schema, batches)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        groups = session.from_arrow(reader).group_by("k").agg(qe.col("v").max().alias("m"))
        page = groups.sort(qe.SortKey("m", descending=True, nulls_first=True), qe.SortKey("k", descending=True, nulls_first=True)).limit(limit, offset=1)
        result = page.collect(max_contexts=4, profile=True)
        assert pa.table(result).to_pydict() == expected
        assert top_input(result) == candidates


def test_distinct_and_computed_payload(session):
    data = pa.table({"k": [7, 7, 7, 8, 8] + list(range(10, 26)), "v": [0, 1, 1, None, None] + [1] * 16})
    grouped = session.from_arrow(data).group_by("k").agg(
        qe.col("v").count_distinct().alias("d"), qe.count_rows().alias("n")
    )
    projected = grouped.select((qe.col("k") - 1).alias("x"), "d", "n")
    result = projected.sort(qe.SortKey("d", descending=True)).limit(1).collect(profile=True)
    assert pa.table(result).to_pydict() == {"x": [6], "d": [2], "n": [3]}
    assert top_input(result) == 1


def test_having_excludes_the_best_scores(session):
    session.register("t", pa.table({
        "k": ["a", "a", "b", "b", "c", "c"] + list("defghijklmnopq"),
        "v": [4, 8, 5, 6, 7, 7] + [100] * 14,
    }))
    result = session.sql("""
        SELECT k, AVG(v) AS score FROM t GROUP BY k HAVING COUNT(*) > 1
        ORDER BY score DESC LIMIT 2
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {"k": ["c", "a"], "score": [7.0, 6.0]}
    assert top_input(result) == 2


def test_having_counts_non_null_distinct_values(session):
    session.register("t", pa.table({
        "k": ["a", "a", "b", "b", "c", "c"] + list("defghijklmnopq"),
        "v": [1, 2, None, None, 3, 3] + [1] * 14,
    }))
    result = session.sql("""
        SELECT k, COUNT(DISTINCT v) AS n FROM t GROUP BY k
        HAVING COUNT(DISTINCT v) <= 1 ORDER BY k LIMIT 2
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {"k": ["b", "c"], "n": [0, 1]}
    assert top_input(result) == 2


def test_arithmetic_cannot_hide_failing_operand(session):
    session.register("t", pa.table({"k": list("abcdefghijklmnopq"), "v": [1] * 16 + [0]}))
    with pytest.raises(ValueError, match="invalid modulo"):
        session.sql("""
            SELECT k, 1 + 5 % SUM(v) AS value FROM t GROUP BY k ORDER BY k, value LIMIT 1
        """).collect()


def test_wide_decimal_order(session):
    high = Decimal("9" * 37 + ".1")
    higher = Decimal("9" * 37 + ".2")
    data = pa.table({
        "k": ["b", "a", "c"] + list("defghijklmnopq"),
        "v": pa.array([high, higher, None] + [0] * 14, pa.decimal128(38, 1)),
    })
    grouped = session.from_arrow(data).group_by("k").agg(qe.col("v").sum().alias("s"))
    result = grouped.sort(qe.SortKey("s", descending=True)).limit(2).collect(profile=True)
    assert pa.table(result).to_pydict() == {"k": ["a", "b"], "s": [higher, high]}
    assert top_input(result) == 2


@pytest.mark.parametrize("order", ["s", "k DESC", "COUNT(*) ASC, k"])
def test_overflow_below_cutoff(session, order):
    session.register("t", pa.table({
        "k": ["a", "a"] + list("bcdefghijklmnopq"),
        "v": pa.array([Decimal("9" * 38)] * 2 + [1] * 16, pa.decimal128(38, 0)),
    }))
    with pytest.raises(ValueError, match="decimal sum overflow"):
        session.sql(f"SELECT k, SUM(v) AS s FROM t GROUP BY k ORDER BY {order} LIMIT 1").collect()


def test_empty_multikey_page(session):
    session.register("t", pa.table({"k": pa.array([], pa.string())}))
    rows = session.sql("SELECT k FROM t GROUP BY k ORDER BY MAX(k) DESC, k LIMIT 1 OFFSET 1")
    assert pa.table(rows.collect()).num_rows == 0
