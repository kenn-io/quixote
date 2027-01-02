"""What the market traded while each order was open, and since 9:30. Both windows have ends that each row says by itself."""
from datetime import datetime, time, timedelta

import pyarrow as pa
import quixote as qe

day = datetime(2026, 3, 2)
at = lambda hour, minute: day + timedelta(hours=hour, minutes=minute)
orders = pa.table({"id": [1, 2, 3], "opened": [at(9, 31), at(9, 45), at(10, 0)], "closed": [at(9, 40), at(10, 5), None],
                   "morning": [datetime.combine(day, time(9, 30))] * 3})
trades = pa.table({"ts": [at(9, 30), at(9, 35), at(9, 40), at(10, 1)], "size": [100, 200, 300, 400]})

session = qe.Session()
volume = qe.col("size").sum()
open_time = session.from_arrow(orders).window_join(
    session.from_arrow(trades), volume.alias("while open"), right_on="ts", start=qe.col("opened"), end=qe.col("closed"))
result = open_time.window_join(
    session.from_arrow(trades), volume.alias("before it"), left_on="opened", right_on="ts",
    start=qe.col("morning"), end=0, closed="left").select("id", "while open", "before it").collect().to_arrow()

assert result["while open"].to_pylist() == [500, 400, None]  # Order 3 has no end, so it has no window.
assert result["before it"].to_pylist() == [100, 600, 600]
print(result)
