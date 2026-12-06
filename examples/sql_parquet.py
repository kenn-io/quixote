"""Query multiple Parquet files directly with SQL."""
from pathlib import Path
import tempfile

import pyarrow as pa
import quixote as qe


def run():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        with qe.Runtime(cpu_threads=2, io_threads=1, memory_limit="64 MiB") as runtime:
            with qe.Session(runtime, query_memory_limit="16 MiB") as session:
                for i, region in enumerate(["east", "west"]):
                    rows = pa.table({
                        "region": [region, region],
                        "amount": pa.array([100 + i * 50, 25], type=pa.int64()),
                    })
                    session.from_arrow(rows).sink_parquet(root / f"sales-{i}.parquet")
                result = session.sql(f"""
                    SELECT region, sum(amount) AS total
                    FROM '{root / "sales-*.parquet"}'
                    GROUP BY region
                    ORDER BY total DESC
                """).collect()
    return pa.table(result)


if __name__ == "__main__":
    result = run()
    assert result.to_pydict() == {"region": ["west", "east"], "total": [175, 125]}
    print(result)
