"""Give each stock a bar for every minute, also where nobody traded."""
from datetime import datetime, timedelta

import pyarrow as pa
import quixote as qe

nine = datetime(2026, 3, 2, 9, 0)
bars = pa.table({
    "sym": ["AB", "AB", "XY", "XY"],
    "minute": [nine + timedelta(minutes=m) for m in (0, 3, 1, 2)],
    "close": [10.0, 10.5, 7.0, 7.1],
    "volume": [300, 100, 50, 20],
})

filled = qe.Session().from_arrow(bars).fill_gaps(
    "minute", by="sym", every=timedelta(minutes=1), carry="close", zero="volume")
result = filled.sort("sym", "minute").collect().to_arrow()

assert result["minute"].to_pylist() == [nine + timedelta(minutes=m) for m in (0, 1, 2, 3, 1, 2)]
assert result["close"].to_pylist() == [10.0, 10.0, 10.0, 10.5, 7.0, 7.1]
assert result["volume"].to_pylist() == [300, 0, 0, 100, 50, 20]
print(result)
