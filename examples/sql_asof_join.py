"""Give each trade the last quote before it, in SQL."""
import pyarrow as pa
import quixote as qe

tables = {
    "trades": pa.table({
        "sym": ["A", "B", "A", "A"],
        "ts": [1_000, 2_000, 4_000, 9_000],
        "price": [10.0, 20.0, 10.2, 10.1],
    }),
    "quotes": pa.table({
        "sym": ["A", "A", "B"],
        "ts": [900, 3_500, 2_100],
        "bid": [9.9, 10.1, 19.8],
    }),
}

# B has no quote before its trade. LEFT keeps that trade, and the quote is NULL.
query = """
    SELECT t.sym, t.ts, t.price, q.bid, t.ts - q.ts AS age
    FROM trades t
    ASOF LEFT JOIN quotes q ON t.sym = q.sym AND t.ts >= q.ts
    ORDER BY t.ts
"""
result = qe.sql(query, tables=tables).to_arrow()

assert result["bid"].to_pylist() == [9.9, None, 10.1, 10.1]
assert result["age"].to_pylist() == [100, None, 500, 5_500]
print(result)

# No quote that is older than 1000. Without LEFT only trades with a quote stay.
query = """
    SELECT t.sym, t.ts, q.bid
    FROM trades t
    ASOF JOIN quotes q ON t.sym = q.sym AND t.ts >= q.ts AND t.ts - q.ts <= 1000
    ORDER BY t.ts
"""
result = qe.sql(query, tables=tables).to_arrow()

assert result["ts"].to_pylist() == [1_000, 4_000]
print(result)
