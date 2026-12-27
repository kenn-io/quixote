# SPDX-License-Identifier: MIT
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        # The tail puts this table beyond the small-group path. Every
        # extra key ties on count and falls between the extreme sums.
        session.register("t", pa.table({
            "k": ["z", "w", "y", "x", "w", "w", "z", None] + [f"zz{i}" for i in range(16)],
            "b": [4, 5, 3, 2, 5, 5, 4, 7] + [0] * 16,
            "v": [None, 1, 4, -2, 1, 1, None, 0] + [2] * 16,
        }))
        yield session
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0


def test_top_counts_keep_first_tie_and_reordered_payload(session):
    result = session.sql("""
        SELECT AVG(v) AS m, b, SUM(v) AS s, k, COUNT(*) AS n
        FROM t GROUP BY k, b ORDER BY n DESC LIMIT 2 OFFSET 1
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {
        "m": [None, 4.0], "b": [4, 3], "s": [None, 4], "k": ["z", "y"], "n": [2, 1],
    }
    # One partition passes just the page and its offset to the final sort.
    top = next(op for op in result.profile.operators if op["name"] == "TopK")
    assert top["rows_in"] == 3


@pytest.mark.parametrize(("order", "keys"), [
    ("SUM(v) ASC NULLS FIRST", ["z", "x"]),
    ("SUM(v) DESC NULLS LAST", ["y", "w"]),
    ("SUM(v) DESC NULLS FIRST", ["z", "y"]),
    ("SUM(v) ASC NULLS LAST", ["x", None]),
    ("COUNT(v) ASC", ["z", "y"]),
    ("COUNT(*) ASC, k ASC NULLS FIRST", [None, "x"]),
    ("SUM(v) + b DESC", ["w", "y"]),
])
def test_group_order(session, order, keys):
    query = session.sql(f"SELECT k FROM t GROUP BY k, b ORDER BY {order} LIMIT 2")
    assert pa.table(query.collect())["k"].to_pylist() == keys


def test_having_eliminates_the_highest_ranks_before_limit(session):
    query = session.sql("""
        SELECT k, SUM(v) + b AS score FROM t GROUP BY k, b HAVING SUM(v) < 3
        ORDER BY COUNT(*) DESC, score DESC LIMIT 1
    """)
    assert pa.table(query.collect()).to_pydict() == {"k": [None], "score": [7]}
    filtered = session.sql("SELECT k FROM t GROUP BY k HAVING COUNT(*) < 3 ORDER BY COUNT(*) DESC LIMIT 1")
    assert pa.table(filtered.collect())["k"].to_pylist() == ["z"]


def test_top_unsigned_sums_use_full_range(session):
    data = pa.table({
        "k": pa.array(range(20), pa.int32()),
        "v": pa.array([1, None, 2**64 - 1, 2] + [0] * 16, pa.uint64()),
    })
    groups = session.from_arrow(data).group_by("k").agg(qe.col("v").sum().alias("s"))
    result = groups.sort(qe.SortKey("s", descending=True)).limit(2).collect()
    assert pa.table(result).to_pydict() == {"k": [2, 3], "s": [2**64 - 1, 2]}


def test_losing_group_still_reports_decimal_overflow(session):
    maximum = Decimal("9" * 38)
    data = pa.table({
        "k": [0, 0, *range(1, 17)],
        "v": pa.array([maximum, maximum] + [1] * 16, pa.decimal128(38, 0)),
    })
    groups = session.from_arrow(data).group_by("k").agg(qe.count_rows().alias("n"), qe.col("v").sum())
    with pytest.raises(ValueError, match="decimal sum overflow"):
        groups.sort("n").limit(1).collect()


def test_losing_group_still_evaluates_computed_projection(session):
    with pytest.raises(ValueError, match="invalid modulo"):
        session.sql("""
            SELECT k, 5 % SUM(v) AS r FROM t GROUP BY k
            ORDER BY COUNT(*) DESC LIMIT 1
        """).collect()


@pytest.mark.parametrize(("where", "page"), [
    ("", "LIMIT 0"), ("WHERE FALSE", "LIMIT 1"), ("", "LIMIT 1 OFFSET 21"),
])
def test_empty_group_page(session, where, page):
    query = session.sql(f"SELECT k FROM t {where} GROUP BY k ORDER BY COUNT(*) DESC {page}")
    with query.stream() as stream:
        assert list(stream) == []


def test_cancel_grouped_topk_at_source_eof(session):
    batch = pa.record_batch({"k": [2, 3, 1, 2]})

    def batches():
        yield batch
        session.cancel()

    reader = pa.RecordBatchReader.from_batches(batch.schema, batches())
    query = session.from_arrow(reader).group_by("k").agg(qe.count_rows().alias("n"))
    with pytest.raises(qe.CancelledError):
        query.sort(qe.SortKey("n", descending=True)).limit(1).collect()
    assert pa.table(session.sql("SELECT COUNT(*) AS n FROM t").collect())["n"].to_pylist() == [24]
