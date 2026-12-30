"""Every SQL/Sancho pair in examples/sancho/from_sql returns the same rows and matches its output."""
from pathlib import Path
import runpy

import pytest

EXAMPLES = next(
    path for folder in Path(__file__).resolve().parents
    if (path := folder / "examples" / "sancho" / "from_sql").is_dir()
)
MOD = runpy.run_path(str(EXAMPLES / "run.py"))
PAIRS = MOD["pairs"]()
REFUSED = MOD["refused"]()


@pytest.mark.parametrize("stem", PAIRS)
def test_sql_and_sancho_pair_return_the_same_rows(stem: str):
    sql_table, sancho_table, text = MOD["run_pair"](stem)
    assert sql_table.column_names == sancho_table.column_names
    assert sql_table.to_pylist() == sancho_table.to_pylist()
    assert text + "\n" == (EXAMPLES / f"{stem}.txt").read_text(encoding="utf-8")


@pytest.mark.parametrize("stem", REFUSED)
def test_refused_sancho_example_matches_message(stem: str):
    assert MOD["run_refused"](stem) + "\n" == (EXAMPLES / f"{stem}.txt").read_text(encoding="utf-8")
