"""The files that tests/sql_templates writes. The test program checks what is in them."""
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest

ROOT = Path(__file__).parents[2]
SHORT = "52111579213"  # Refuses few of its first statements in table_changes/random_merges.


def generate(folder, *options, root=ROOT):
    """What it says, and the text of its files. A test that reads Parquet files names the folder, which is left out here."""
    result = subprocess.run([sys.executable, root / "tests/sql_templates/generate.py", folder, *options], capture_output=True, text=True, check=False)
    return result, {path.relative_to(folder).as_posix(): path.read_text(encoding="utf-8").replace(folder.resolve().as_posix(), "") for path in folder.rglob("*.test")}


def test_a_seed_gives_the_same_files(tmp_path):
    (first, files), (_, same), (_, other) = (generate(tmp_path / name, "--no-duckdb", "--seed", seed) for name, seed in (("a", SHORT), ("b", SHORT), ("c", "8")))
    assert first.returncode == 0, first.stderr
    assert files == same and files.keys() == other.keys() and all(files[name] != other[name] for name in files)
    # Without DuckDB, the test program compares a query with a plain run of it. Python's own answers are there all the same.
    assert "query same\n" in files["outer_joins/using.test"] and "query same\n" not in files["integers/bigint.test"]
    # A template that draws its statements goes on until it has enough of each kind.
    merges = files["table_changes/random_merges.test"]
    changed = len(re.findall(r"^statement count [1-9]", merges, re.MULTILINE))
    assert min(merges.count("statement error Invalid\n"), merges.count("statement count 0\n"), changed) > 10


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


@pytest.mark.parametrize("processes", ["1", "2"])
def test_a_template_that_fails_keeps_no_other_file_back(tmp_path, processes):
    templates = tmp_path / "tests/sql_templates"
    templates.mkdir(parents=True)
    (tmp_path / "scripts").mkdir()
    shutil.copy(ROOT / "scripts/check_sql_tests.py", tmp_path / "scripts")
    shutil.copy(ROOT / "tests/sql_templates/generate.py", templates)
    (templates / "mixed.py").write_text(
        "import pyarrow as pa\n"
        "def broken(file):\n    file.parquet('t', pa.table({'i': [1]}))\n    raise ValueError('no luck with ' + file.parts[0])\n"
        "def sound(file):\n    file.query('SELECT 1 AS x', ['x int64'], [(1,)])\n"
        "FILES = {'broken': broken, 'sound': sound}\n", encoding="utf-8")
    out = tmp_path / "out"
    result, files = generate(out, "--no-duckdb", "--seed", "5", "--processes", processes, root=tmp_path)
    assert result.returncode == 1 and result.stdout == "1 queries in 1 files\n"
    assert "mixed/broken, seed 5:" in result.stderr and "ValueError: no luck" in result.stderr and "1 files are missing" in result.stderr
    assert list(files) == ["mixed/sound.test"] and not list(out.rglob("*.parquet"))


def test_only_its_own_files_are_replaced(tmp_path):
    (tmp_path / "mine.test").write_text("query\nSELECT 1 AS x\n----\nx int64\n1\n", encoding="utf-8")
    result, files = generate(tmp_path, "--no-duckdb")
    assert result.returncode == 1 and "mine.test is not from a template" in result.stderr and list(files) == ["mine.test"]
