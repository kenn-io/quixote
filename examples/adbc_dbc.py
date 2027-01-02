"""Load a table and query it through the Quixote ADBC driver installed with dbc."""
import pyarrow as pa
from adbc_driver_manager import dbapi

orders = pa.table({"region": ["east", "west", "east"], "amount": [120, 75, 30]})

with dbapi.connect(driver="quixote", autocommit=True) as conn, conn.cursor() as cur:
    cur.adbc_ingest("orders", orders, mode="create")
    cur.execute(
        """
        SELECT region, sum(amount) AS total
        FROM orders
        WHERE amount > ?
        GROUP BY region
        ORDER BY region
        """,
        (50,),
    )
    result = cur.fetch_arrow_table()

assert result.to_pydict() == {"region": ["east", "west"], "total": [120, 75]}
print(result)
