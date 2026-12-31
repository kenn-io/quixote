"""The lowest bid of the two minutes before each trade, also where no quote came in that time."""
from datetime import datetime, timedelta

import pyarrow as pa
import quixote as qe

ten = datetime(2026, 3, 2, 10, 0)
trades = pa.table({"ts": [ten + timedelta(minutes=2), ten + timedelta(minutes=9)]})
quotes = pa.table({"ts": [ten - timedelta(minutes=2), ten + timedelta(seconds=90)], "bid": [10.0, 12.0]})

session = qe.Session()
low, two_minutes = qe.col("bid").min(), timedelta(minutes=2)
came = session.from_arrow(trades).window_join(session.from_arrow(quotes), low.alias("came"), on="ts", start=-two_minutes, end=0)
both = came.window_join(session.from_arrow(quotes), low.alias("valid"), on="ts", start=-two_minutes, end=0, valid_at_start=True)
fresh = both.window_join(session.from_arrow(quotes), low.alias("at most 5 minutes old"), on="ts", start=-two_minutes, end=0,
                         valid_at_start=timedelta(minutes=5))
result = fresh.collect().to_arrow()

assert result["came"].to_pylist() == [12.0, None]  # In the two minutes before the second trade no quote came.
assert result["valid"].to_pylist() == [10.0, 12.0]
assert result["at most 5 minutes old"].to_pylist() == [10.0, None]
print(result)
