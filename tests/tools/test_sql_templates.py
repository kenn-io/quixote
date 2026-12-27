"""The files that tests/sql_templates writes. The test program checks what is in them."""
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).parents[2]


def generate(folder, *options):
    """What it says, and the text of its files. A test that reads Parquet files names the folder, which is left out here."""
    result = subprocess.run([sys.executable, ROOT / "tests/sql_templates/generate.py", folder, *options], capture_output=True, text=True, check=False)
    return result, {path.relative_to(folder).as_posix(): path.read_text(encoding="utf-8").replace(folder.resolve().as_posix(), "") for path in folder.rglob("*.test")}


def test_a_seed_gives_the_same_files(tmp_path):
    (first, files), (_, same), (_, other) = (generate(tmp_path / name, "--no-duckdb", "--seed", seed) for name, seed in (("a", "7"), ("b", "7"), ("c", "8")))
    assert first.returncode == 0, first.stderr
    assert files == same and files.keys() == other.keys() and all(files[name] != other[name] for name in files)
    # Without DuckDB, the test program compares a query with a plain run of it. Python's own answers are there all the same.
    assert "query same\n" in files["outer_joins/using.test"] and "query same\n" not in files["integers/bigint.test"]


def test_duckdb_answers(tmp_path):
    pytest.importorskip("duckdb")
    # The files of an earlier run go away, and nothing else in the folder does.
    (tmp_path / "old.test").write_text("# Written by tests/sql_templates/generate.py from the template old\n", encoding="utf-8")
    for name in ("old.t0.0.parquet", "older.t0.0.parquet", "mine.parquet"):
        (tmp_path / name).touch()
    result, files = generate(tmp_path)
    assert result.returncode == 0, result.stderr
    assert "old.test" not in files and sorted(path.name for path in tmp_path.glob("*.parquet")) == ["mine.parquet", "older.t0.0.parquet"]
    assert (tmp_path / "orders/peers.t0.0.parquet").exists()
    assert not any("query same\n" in text for text in files.values())


def test_only_its_own_files_are_replaced(tmp_path):
    (tmp_path / "mine.test").write_text("query\nSELECT 1 AS x\n----\nx int64\n1\n", encoding="utf-8")
    result, files = generate(tmp_path, "--no-duckdb")
    assert result.returncode == 1 and "mine.test is not from a template" in result.stderr and list(files) == ["mine.test"]
