"""Write two Parquet files, filter them together, append rows, and write the result."""
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import quixote as qe

data = pa.record_batch({"id": [1, 2, 3], "value": [10, None, 30]})

with TemporaryDirectory() as directory:
    parts = [Path(directory) / f"part-{i}.parquet" for i in range(2)]
    output_path = Path(directory) / "output.parquet"
    with qe.Runtime(cpu_threads=2, io_threads=2) as runtime, qe.Session(runtime) as session:
        for part, rows in zip(parts, [data.slice(0, 2), data.slice(2)], strict=True):
            session.from_arrow(rows).sink_parquet(part)
        selected = session.scan_parquet(parts).filter(
            qe.col("value").is_not_null()
        ).select("id", "value")
        arrivals = session.from_arrow(pa.record_batch({"id": [4], "value": [40]}))
        selected.union_all(arrivals).sink_parquet(output_path)
        result = session.scan_parquet(output_path).collect()

table = pa.table(result)
assert table.to_pydict() == {"id": [1, 3, 4], "value": [10, 30, 40]}
print(table)
