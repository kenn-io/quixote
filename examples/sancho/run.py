"""Run a Sancho program on the two small tables of this folder: python run.py last_quote.sancho"""
import sys
from pathlib import Path

import quixote as qe

HERE = Path(__file__).parent
# The texts of the files that a program here can use, under the names that it gives them.
FILES = {path.relative_to(HERE).as_posix(): path.read_text(encoding="utf-8") for path in HERE.glob("library/*.sancho")}
TYPES = {"string": "text", "timestamp[ns, tz=UTC]": "instant", "double": "float", "int64": "int", "bool": "bool", "date32[day]": "date",
         "time64[ns]": "time_of_day"}
WORDS = {"None": "missing", "True": "true", "False": "false"}


def run(program: str) -> str:
    """The rows of the program's last table as text, below the name and the type of each column."""
    with qe.Session() as session:
        session.execute(Path(__file__).with_name("tables.sql").read_text())
        table = session.sancho(program, files=FILES).to_arrow()
    rows = [table.column_names, [TYPES.get(str(field.type), str(field.type).replace("decimal128", "decimal")) + "?" * field.nullable for field in table.schema]]
    for row in table.to_pylist():
        rows.append([WORDS.get(str(value), str(value).removesuffix("+00:00")) for value in row.values()])
    widths = [max(map(len, column)) for column in zip(*rows)]
    return "\n".join("  ".join(map(str.ljust, row, widths)).rstrip() for row in rows)


if __name__ == "__main__":
    print(run(Path(sys.argv[1]).read_text()))
