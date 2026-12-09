"""Keep the rows dated in 1994 and total their values for each day."""
import datetime as dt

import pyarrow as pa
import quixote as qe

data = pa.record_batch({
    "day": pa.array([dt.date(1993, 12, 31), dt.date(1994, 1, 1), dt.date(1994, 12, 31),
                     dt.date(1995, 1, 1), dt.date(1994, 1, 1), None], type=pa.date32()),
    "value": [99, 5, 8, 100, 2, 7],
})

query = qe.from_arrow(data).filter(qe.col("day") >= dt.date(1994, 1, 1))
query = query.filter(qe.col("day") < dt.date(1995, 1, 1))
table = query.group_by("day").agg(qe.col("value").sum().alias("total")).sort("day").to_arrow()
assert table.to_pydict() == {
    "day": [dt.date(1994, 1, 1), dt.date(1994, 12, 31)], "total": [7, 8]}
print(table)
