"""The highest and the lowest price of each symbol, from Python and through ADBC."""
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import quixote as qe
import quixote.adbc

PROGRAM = """
input trades
  series sym : text
  time   ts : instant
  price : float

table result: each group of trades by sym
  high = max(price)
  low  = min(price)
"""
SANCHO = {"quixote.statement.language": "sancho"}

start = datetime(2026, 3, 2, 14, 30, tzinfo=timezone.utc)
trades = pa.table({
    "sym": ["MSFT", "AAPL", "AAPL"],
    "ts": [start + timedelta(minutes=m) for m in (0, 1, 2)],
    "price": [420.25, 180.25, 181.0],
})

with qe.Session() as session:
    session.register("trades", trades)
    result = session.sancho(PROGRAM).to_arrow()

with quixote.adbc.connect() as connection:
    with connection.cursor() as sql:
        sql.adbc_ingest("trades", trades)
    with connection.cursor(adbc_stmt_kwargs=SANCHO) as cursor:
        cursor.execute(PROGRAM)
        assert cursor.fetch_arrow_table().equals(result)

assert result.to_pylist() == [
    {"sym": "AAPL", "high": 181.0, "low": 180.25},
    {"sym": "MSFT", "high": 420.25, "low": 420.25},
]
print(result)
