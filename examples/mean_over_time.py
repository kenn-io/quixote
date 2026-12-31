"""The bid of the ten minutes before each trade as a mean over time, beside that of the quotes."""
from datetime import datetime, timedelta

import pyarrow as pa
import quixote as qe

ten = datetime(2026, 3, 2, 10, 0)
trades = pa.table({"ts": [ten]})
quotes = pa.table({"ts": [ten - timedelta(minutes=m) for m in (15, 4, 1)], "bid": [10.0, 12.0, 20.0]})

session = qe.Session()
bid = qe.col("bid")
result = session.from_arrow(trades).window_join(
    session.from_arrow(quotes), bid.time_mean().alias("over time"), bid.avg().alias("of the quotes"),
    on="ts", start=-timedelta(minutes=10), end=0).collect().to_arrow()

# 10.0 was valid at the start and held for 6 minutes, 12.0 for 3 and 20.0 for 1.
assert result["over time"].to_pylist() == [(10 * 6 + 12 * 3 + 20 * 1) / 10]
assert result["of the quotes"].to_pylist() == [16.0]
print(result)
