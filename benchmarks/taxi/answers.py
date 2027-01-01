# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""The answers of the taxi benchmark, checked with a second engine.

  uv run --no-project benchmarks/taxi/answers.py build/taxi-data

writes answers.json with DuckDB's answers. Only a change of the files or of a query needs it.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.taxi.prepare import ZONES
from benchmarks.taxi.queries import QUERIES, quoted, trips_view

ANSWERS = Path(__file__).with_name("answers.json")


def _plain(value):
    return value.isoformat() if isinstance(value, (dt.date, dt.datetime)) else value


def as_answer(table) -> dict:
    rows = [[_plain(value) for value in row.values()] for row in table.to_pylist()]
    return {"columns": table.column_names, "rows": rows}


def _same(got, want) -> bool:
    # The threads add floating-point numbers in another order each time, so their last digits
    # differ. Everything else has to be equal.
    if isinstance(got, float) and isinstance(want, float):
        return math.isclose(got, want, rel_tol=1e-9)
    return type(got) is type(want) and got == want


def difference(got: dict, want: dict) -> str | None:
    """What is wrong with an answer, or None."""
    if got["columns"] != want["columns"]:
        return f"the columns are {got['columns']} and not {want['columns']}"
    if len(got["rows"]) != len(want["rows"]):
        return f"{len(got['rows'])} rows and not {len(want['rows'])}"
    for number, (row, right) in enumerate(zip(got["rows"], want["rows"], strict=True)):
        if not all(_same(a, b) for a, b in zip(row, right, strict=True)):
            return f"row {number} is {row} and not {right}"
    return None


def compute(directory: Path) -> dict[str, dict]:
    import duckdb

    answers = {}
    with duckdb.connect() as connection:
        connection.execute(trips_view(directory))
        connection.execute(f"CREATE VIEW zones AS SELECT * FROM read_csv({quoted(directory / ZONES)})")
        for query in QUERIES:
            answers[query.name] = as_answer(connection.sql(query.check or query.sql).to_arrow_table())
    return answers


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("directory", type=Path, help="as prepare.py made it")
    answers = compute(parser.parse_args(argv).directory)
    entries = []
    for name, answer in answers.items():
        rows = ",\n".join(f"    {json.dumps(row, default=int)}" for row in answer["rows"])
        entries.append(f'  {json.dumps(name)}: {{"columns": {json.dumps(answer["columns"])}, "rows": [\n{rows}\n  ]}}')
    ANSWERS.write_text("{\n" + ",\n".join(entries) + "\n}\n", encoding="utf-8")


if __name__ == "__main__":
    main()
