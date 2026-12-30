"""Run every SQL/Sancho pair in examples/sancho/from_sql and format its output."""
from __future__ import annotations

from pathlib import Path
import sys

import pyarrow as pa
import quixote as qe

HERE = Path(__file__).resolve().parent
TABLES = HERE / "tables.sql"

TYPES = {
    "string": "text",
    "timestamp[ns, tz=UTC]": "instant",
    "double": "float",
    "int64": "int",
    "bool": "bool",
    "date32[day]": "date",
    "time64[ns]": "time_of_day",
}
WORDS = {"None": "missing", "True": "true", "False": "false"}

# Positional SQL params and named Sancho params for parameterized examples.
PARAMS: dict[str, tuple[tuple[object, ...], dict[str, object]]] = {
    "17_parameters": (("paid", 50.0), {"wanted": "paid", "least": 50.0}),
}


def format_sancho_table(table: pa.Table) -> str:
    """Format a Sancho result table with column names and inferred types."""
    rows = [
        table.column_names,
        [TYPES.get(str(field.type), str(field.type)) + "?" * field.nullable for field in table.schema],
    ]
    for row in table.to_pylist():
        rows.append([
            WORDS.get(str(value), str(value).removesuffix("+00:00"))
            for value in row.values()
        ])
    widths = [max(map(len, column)) for column in zip(*rows)]
    return "\n".join("  ".join(map(str.ljust, row, widths)).rstrip() for row in rows)


def run_pair(stem: str) -> tuple[pa.Table, pa.Table, str]:
    """Run both `<stem>.sql` and `<stem>.sancho` on the shared tables."""
    sql_text = (HERE / f"{stem}.sql").read_text(encoding="utf-8")
    sancho_text = (HERE / f"{stem}.sancho").read_text(encoding="utf-8")
    sql_params, sancho_params = PARAMS.get(stem, (None, None))
    with qe.Session() as session:
        session.execute(TABLES.read_text(encoding="utf-8"))
        sql_table = session.sql(sql_text, params=sql_params).to_arrow()
        sancho_table = session.sancho(sancho_text, params=sancho_params).to_arrow()
    return sql_table, sancho_table, format_sancho_table(sancho_table)


def run_refused(stem: str) -> str:
    """Run a Sancho program that must be refused and return its message."""
    source = (HERE / f"{stem}.sancho").read_text(encoding="utf-8")
    with qe.Session() as session:
        session.execute(TABLES.read_text(encoding="utf-8"))
        try:
            session.sancho(source).to_arrow()
        except (ValueError, TypeError, NotImplementedError) as refused:
            return str(refused)
    raise AssertionError(f"expected {stem}.sancho to be refused")


def pairs() -> list[str]:
    """Every `<stem>` that has both a `.sql` and a `.sancho` file here."""
    return sorted(
        path.stem for path in HERE.glob("*.sancho")
        if path.with_suffix(".sql").is_file()
    )


def refused() -> list[str]:
    """Every `<stem>` that has only a `.sancho` file (demonstrating a check error)."""
    return sorted(
        path.stem for path in HERE.glob("*.sancho")
        if not path.with_suffix(".sql").is_file()
    )


if __name__ == "__main__":
    for stem in pairs():
        _, _, text = run_pair(stem)
        out = HERE / f"{stem}.txt"
        out.write_text(text + "\n", encoding="utf-8")
        print(f"=== {out.name} ===\n{text}\n")
    for stem in refused():
        text = run_refused(stem)
        out = HERE / f"{stem}.txt"
        out.write_text(text + "\n", encoding="utf-8")
        print(f"=== {out.name} ===\n{text}\n")
