"""Query multiple Parquet files directly with SQL."""
from pathlib import Path
import tempfile

import pyarrow as pa
import quixote as qe

with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    for i, region in enumerate(["east", "west"]):
        rows = pa.table({
            "region": [region, region],
            "amount": pa.array([100 + i * 50, 25], type=pa.int64()),
        })
        qe.from_arrow(rows).write_parquet(root / f"sales-{i}.parquet")
    table = qe.sql(f"""
        SELECT region, sum(amount) AS total
        FROM '{root / "sales-*.parquet"}'
        GROUP BY region
        ORDER BY total DESC
    """).to_arrow()

assert table.to_pydict() == {"region": ["west", "east"], "total": [175, 125]}
print(table)
