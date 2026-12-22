"""What the comparison of single SQL statements reports, and when it refuses to."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from benchmarks import compare_sql  # noqa: E402


def test_a_comment_names_each_statement():
    text = "-- first one\nSELECT 1\nFROM {a};\n\n-- second\nSELECT 2 -- not a name\nFROM {b}\n"
    assert compare_sql.read_statements(text) == {
        "first one": "SELECT 1\nFROM {a}", "second": "SELECT 2 -- not a name\nFROM {b}"}
    for bad in ("SELECT 1", "-- a\nSELECT 1;\n-- a\nSELECT 2;"):
        with pytest.raises(ValueError):
            compare_sql.read_statements(bad)


def test_overlapping_ranges_are_equal():
    fast = compare_sql.spread([[10, 11, 90], [12, 12, 12], [9, 10, 10]])
    assert fast == (11, 10, 12)
    assert compare_sql.ratio(fast, compare_sql.spread([[12], [20], [21]])) == "equal"
    assert compare_sql.ratio(fast, compare_sql.spread([[22], [20], [44]])) == "0.50"


def test_answers_must_agree():
    answer = pa.table({"g": [1, 2], "x": [0.5, None]})
    compare_sql.check_answer("q", pa.table({"a": [2, 1], "b": [None, 0.5 + 1e-12]}), answer)
    for other in (pa.table({"g": [1, 2], "x": [0.5, 1.0]}), pa.table({"g": [1], "x": [0.5]}), pa.table({"g": [1, 2]})):
        with pytest.raises(ValueError, match="q: the answers differ"):
            compare_sql.check_answer("q", other, answer)


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="needs a build with Parquet")
def test_engines_take_turns_on_every_folder(tmp_path):
    for folder, version in (("old", "1.0"), ("new", "2.6")):
        (tmp_path / folder / "sales").mkdir(parents=True)
        for part in range(2):
            pq.write_table(pa.table({"region": [part, part, 7], "amount": [1.5, 2.5, 4.0]}),
                           tmp_path / folder / "sales" / f"{part}.parquet", version=version)
    (tmp_path / "statements.sql").write_text(
        "-- median by region\nSELECT region, sum(amount) AS s FROM {sales} GROUP BY region;\n"
        "-- rows\nSELECT count(*) FROM {sales}\n")
    command = [sys.executable, "benchmarks/compare_sql.py", str(tmp_path / "statements.sql"),
               "--files", f"old={tmp_path / 'old'}", "--files", f"new={tmp_path / 'new'}",
               "--threads", "1", "--runs", "1", "--quixote-revision", "test", "--out", str(tmp_path / "out.json")]
    temporary = tmp_path / "temporary"
    done = subprocess.run(command, cwd=REPO_ROOT, capture_output=True, text=True, env={**os.environ, "TMPDIR": str(temporary)})
    assert done.returncode == 0, done.stderr
    assert not any(temporary.iterdir())  # Made there, and nothing is left behind.
    record = json.loads((tmp_path / "out.json").read_text())
    assert [(r["round"], r["files"], r["engine"]) for r in record["rounds"]][:6] == [
        (1, "old", "Quixote"), (1, "old", "DuckDB"), (1, "new", "Quixote"), (1, "new", "DuckDB"),
        (2, "old", "DuckDB"), (2, "old", "Quixote")]
    assert len(record["rounds"]) == 12
    rows = [line.split(" | ")[:2] for line in done.stdout.splitlines() if line.startswith("| ")][2:]
    assert rows == [["| median by region", "old"], ["| median by region", "new"], ["| rows", "old"], ["| rows", "new"]]
    assert "parquet_metadata_cache = true" in done.stdout
