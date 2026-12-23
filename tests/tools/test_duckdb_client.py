"""Our DuckDB call must not make DuckDB do more work than the query needs."""
from collections import Counter
from pathlib import Path
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

duckdb = pytest.importorskip("duckdb")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from benchmarks import duckdb_client  # noqa: E402


@pytest.mark.parametrize("cached, reads", [(False, 1), (True, 0)])
def test_one_query_reads_each_footer_once(tmp_path: Path, cached: bool, reads: int):
    files = {name: tmp_path / f"{name}.parquet" for name in ("a", "b")}
    with duckdb.connect(config={"threads": "1", "parquet_metadata_cache": cached}) as con:
        for name, path in files.items():
            pq.write_table(pa.table({"k": range(100), "v": range(100)}), path)
            con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path.as_posix()}')")
        con.execute("CALL enable_logging('FileSystem', storage = 'memory')")
        result = duckdb_client.fetch(con, "SELECT sum(a.v) AS total FROM a JOIN b USING (k)")
        log = con.execute(
            "SELECT path, pos + bytes FROM duckdb_logs_parsed('FileSystem') WHERE op = 'READ'").fetchall()
    assert result.to_pydict() == {"total": [4950]}
    # A footer is the end of its file.
    footers = Counter(Path(path).name for path, end in log if path.endswith(".parquet") and end == Path(path).stat().st_size)
    assert footers == Counter({path.name: reads for path in files.values() if reads})
