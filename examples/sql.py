"""Register Arrow data, define a view, and query it with SQL."""
import pyarrow as pa
import quixote as qe

orders = pa.table({
    "region": ["east", "west", "east", "north"],
    "amount": pa.array([120, 75, 30, 200], type=pa.int64()),
})

with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
    session.register("orders", orders)
    session.execute("CREATE VIEW large_orders AS SELECT * FROM orders WHERE amount >= 50")
    result = session.sql("""
        SELECT region, sum(amount) AS total, count(*) AS n
        FROM large_orders
        GROUP BY region
        ORDER BY total DESC
    """).collect()

table = pa.table(result)
assert table.to_pydict() == {"region": ["north", "east", "west"], "total": [200, 120, 75], "n": [1, 1, 1]}
print(table)
