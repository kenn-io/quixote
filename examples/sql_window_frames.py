"""Smooth daily sales with a moving average and carry the last known price forward."""
from datetime import date

import pyarrow as pa
import quixote as qe

sales = pa.table({
    "day": [date(2024, 3, 1), date(2024, 3, 2), date(2024, 3, 3), date(2024, 3, 9)],
    "units": [10, 20, 60, 30],
    "price": [5.0, None, 6.5, None],
})

query = """
    SELECT day,
           avg(units) OVER (ORDER BY day ROWS 1 PRECEDING) AS last_two_rows,
           sum(units) OVER (ORDER BY day RANGE INTERVAL 7 DAY PRECEDING) AS last_week,
           last_value(price IGNORE NULLS) OVER (ORDER BY day) AS known_price
    FROM sales ORDER BY day
"""
result = qe.sql(query, tables={"sales": sales}).to_arrow()

assert result["last_two_rows"].to_pylist() == [10.0, 15.0, 40.0, 45.0]
assert result["last_week"].to_pylist() == [10, 30, 90, 110]
assert result["known_price"].to_pylist() == [5.0, 5.0, 6.5, 6.5]
print(result)
