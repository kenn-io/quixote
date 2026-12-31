"""Every SQL/Sancho pair in examples/sancho/functions returns the same rows and matches its output."""
from pathlib import Path
import runpy

import pytest

EXAMPLES = next(
    path for folder in Path(__file__).resolve().parents
    if (path := folder / "examples" / "sancho" / "functions").is_dir()
)
MOD = runpy.run_path(str(EXAMPLES / "run.py"))
PAIRS = MOD["pairs"]()


@pytest.mark.parametrize("stem", PAIRS)
def test_sql_and_sancho_function_example_return_the_same_rows(stem: str):
    sql_table, sancho_table, text = MOD["run_pair"](stem)
    assert sql_table.column_names == sancho_table.column_names
    assert sql_table.to_pylist() == sancho_table.to_pylist()
    assert text + "\n" == (EXAMPLES / f"{stem}.txt").read_text(encoding="utf-8")
