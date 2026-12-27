"""Write sales to Vortex, filter them in Python and query the result in SQL."""
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import quixote as qe

sales = pa.table({
    "region": ["east", "west", "east", "west"],
    "amount": [120, 75, 30, 200],
})

with TemporaryDirectory() as directory:
    path = Path(directory) / "sales.vortex"
    large = Path(directory) / "large.vortex"
    qe.from_arrow(sales).write_vortex(path)
    qe.scan_vortex(path).filter(qe.col("amount") >= 100).write_vortex(large)
    table = qe.sql(
        "SELECT region, amount FROM large_sales ORDER BY amount DESC",
        tables={"large_sales": large},
    ).to_arrow()

assert table.to_pydict() == {"region": ["west", "east"], "amount": [200, 120]}
print(table)
