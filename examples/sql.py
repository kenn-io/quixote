"""Register Arrow data, define a view, and query it with SQL."""
import pyarrow as pa
import quixote as qe

orders = pa.table({
    "region": ["east", "west", "east", "north"],
    "amount": pa.array([120, 75, 30, 200], type=pa.int64()),
})

qe.register("orders", orders)
qe.execute("CREATE VIEW large_orders AS SELECT * FROM orders WHERE amount >= 50")
table = qe.sql("""
    SELECT region, sum(amount) AS total, count(*) AS n
    FROM large_orders
    GROUP BY region
    ORDER BY total DESC
""").to_arrow()

assert table.to_pydict() == {"region": ["north", "east", "west"], "total": [200, 120, 75], "n": [1, 1, 1]}
print(table)
