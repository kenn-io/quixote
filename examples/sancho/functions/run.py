"""Run every SQL/Sancho pair in examples/sancho/functions and format its output."""
from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import quixote as qe

HERE = Path(__file__).resolve().parent
TABLES = HERE.parent / "tables.sql"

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


def format_sancho_table(table: pa.Table) -> str:
    """Format a Sancho result table with column names and inferred types."""
    rows = [
        table.column_names,
        [TYPES.get(str(field.type), str(field.type).replace("decimal128", "decimal")) + "?" * field.nullable for field in table.schema],
    ]
    for row in table.to_pylist():
        rows.append([
            WORDS.get(str(value), str(value).removesuffix("+00:00"))
            for value in row.values()
        ])
    widths = [max(map(len, column)) for column in zip(*rows)]
    return "\n".join("  ".join(map(str.ljust, row, widths)).rstrip() for row in rows)


def run_pair(stem: str) -> tuple[pa.Table, pa.Table, str]:
    """Run both `<stem>.sql` and `<stem>.sancho` on examples/sancho/tables.sql."""
    sql_text = (HERE / f"{stem}.sql").read_text(encoding="utf-8")
    sancho_text = (HERE / f"{stem}.sancho").read_text(encoding="utf-8")
    with qe.Session() as session:
        session.execute(TABLES.read_text(encoding="utf-8"))
        sql_table = session.sql(sql_text).to_arrow()
        sancho_table = session.sancho(sancho_text).to_arrow()
    return sql_table, sancho_table, format_sancho_table(sancho_table)


def pairs() -> list[str]:
    """Every `<stem>` that has both a `.sql` and a `.sancho` file here."""
    return sorted(
        path.stem for path in HERE.glob("*.sancho")
        if path.with_suffix(".sql").is_file()
    )


if __name__ == "__main__":
    for stem in pairs():
        sql_table, sancho_table, text = run_pair(stem)
        assert sql_table.column_names == sancho_table.column_names, f"{stem}: columns {sql_table.column_names} != {sancho_table.column_names}"
        assert sql_table.to_pylist() == sancho_table.to_pylist(), f"{stem}: rows differ\nSQL: {sql_table.to_pylist()}\nSANCHO: {sancho_table.to_pylist()}"
        out = HERE / f"{stem}.txt"
        out.write_text(text + "\n", encoding="utf-8")
        print(f"OK {stem}")
