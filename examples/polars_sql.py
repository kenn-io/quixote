"""Query Polars DataFrames directly with SQL and return a Polars DataFrame."""
import polars as pl
import quixote as qe

orders = pl.DataFrame({
    "region": ["east", "west", "east", "north"],
    "amount": [120, 75, 30, 200],
})

totals = qe.sql("""
    SELECT region, sum(amount) AS total, count(*) AS n
    FROM orders
    WHERE amount >= 50
    GROUP BY region
    ORDER BY total DESC
""", python_tables=True).to_polars()

assert totals.to_dict(as_series=False) == {
    "region": ["north", "east", "west"],
    "total": [200, 120, 75],
    "n": [1, 1, 1],
}
print(totals.to_dict(as_series=False))
