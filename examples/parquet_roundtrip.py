"""Write two Parquet files, filter them together, append rows, and write the result."""
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import quixote as qe

data = pa.record_batch({"id": [1, 2, 3], "value": [10, None, 30]})

with TemporaryDirectory() as directory:
    parts = [Path(directory) / f"part-{i}.parquet" for i in range(2)]
    output_path = Path(directory) / "output.parquet"
    for part, rows in zip(parts, [data.slice(0, 2), data.slice(2)], strict=True):
        qe.from_arrow(rows).write_parquet(part)
    selected = qe.scan_parquet(parts).filter(
        qe.col("value").is_not_null()
    ).select("id", "value")
    arrivals = qe.from_arrow(pa.record_batch({"id": [4], "value": [40]}))
    selected.union_all(arrivals).write_parquet(output_path)
    table = qe.scan_parquet(output_path).to_arrow()

assert table.to_pydict() == {"id": [1, 3, 4], "value": [10, 30, 40]}
print(table)
