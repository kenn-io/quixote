"""The TPC-H text for chDB and ClickHouse's own client."""
from __future__ import annotations


def tpch_queries() -> dict[int, str]:
    """DuckDB's TPC-H text with the one change that ClickHouse needs."""
    from benchmarks.tpch.harness import load_tpch_sql_queries

    queries = {qid: text.strip().rstrip(";") for qid, text in load_tpch_sql_queries().items()}
    # Q08 divides Decimal(38, 4) by Decimal(38, 4) over the two final output
    # rows; ClickHouse preserves scale 4 (0.0344 vs. 0.034435...), which
    # exceeds the 1e-5 relative tolerance. Casting the outer denominator to
    # DOUBLE keeps full precision without changing the query plan.
    q08 = queries[8].replace("/ sum(volume) AS mkt_share", "/ CAST(sum(volume) AS DOUBLE) AS mkt_share")
    if q08 == queries[8]:
        raise RuntimeError("failed to apply Q08 DOUBLE denominator cast to DuckDB tpch_queries() text")
    queries[8] = q08
    return queries
