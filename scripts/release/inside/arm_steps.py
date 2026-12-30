"""The first steps in Python on ARM, with enough rows for groupings, joins, sorts, Parquet and work on disk. An emulator is slow, so there are few."""
from __future__ import annotations

from pathlib import Path
import platform
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
import quixote as qe

ROWS = 60_000


def check(runtime: qe.Runtime, table: pa.Table, file: Path) -> None:
    with qe.Session(runtime) as session:
        session.register("t", table)

        def rows(query: str) -> list[dict]:
            return session.sql(query).collect().to_arrow().to_pylist()

        assert rows(f"SELECT count(*) AS c, sum(x) AS x FROM read_parquet('{file}') WHERE k < 10") == [
            {"c": ROWS // 100, "x": sum(i / 8 for i in range(ROWS) if i % 1000 < 10)}
        ]
        assert rows("SELECT s, count(*) AS c FROM t WHERE s LIKE '%7' GROUP BY s ORDER BY s LIMIT 1") == [
            {"s": "text 17", "c": sum(i % 77 == 17 for i in range(ROWS))}
        ]
        largest = "SELECT k, max(x) AS m FROM t GROUP BY k"
        assert rows(f"SELECT count(*) AS c FROM t AS a JOIN ({largest}) AS b ON a.k = b.k AND a.x = b.m") == [{"c": 1000}]
        in_order = rows("SELECT x, s FROM t ORDER BY s, x DESC")
        assert len(in_order) == ROWS and in_order == sorted(in_order, key=lambda row: (row["s"], -row["x"]))
        copy = file.with_name("copy.parquet")
        session.execute(f"COPY (SELECT * FROM t WHERE k = 1) TO '{copy}' (FORMAT parquet)")
        assert pq.read_table(copy).num_rows == ROWS // 1000


def main() -> None:
    assert platform.machine() == "aarch64", platform.machine()
    print("quixote", qe.__version__, "Python", platform.python_version(), platform.machine())
    table = pa.table({"k": [i % 1000 for i in range(ROWS)], "s": [f"text {i % 77}" for i in range(ROWS)], "x": [i / 8 for i in range(ROWS)]})
    with tempfile.TemporaryDirectory() as folder:
        file = Path(folder, "t.parquet")
        pq.write_table(table, file, compression="zstd")
        with qe.Runtime(cpu_threads=4) as runtime:
            check(runtime, table, file)
        print("ok   in memory")
        with qe.Runtime(cpu_threads=2, memory_limit="6 MiB", spill_directory=folder) as runtime:
            check(runtime, table, file)
        print("ok   with 6 MiB and a folder on disk")


if __name__ == "__main__":
    main()
