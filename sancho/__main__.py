"""python -m sancho check|run|explain FILE"""
from __future__ import annotations

import argparse
import os
import sys
import time

from . import RunError, SanchoError, Unsupported, load, run
from .core import Checked, TableInfo
from .known import show_duration


def when_known(table: TableInfo, its: str = "") -> str:
    """When a row is known. A day is over only at its end."""
    moment = f"the end of {its}{table.time} in {table.clock.zone}" if table.clock.name == "date" else its + table.time
    return f"{show_duration(table.delay)} after {moment}" if table.delay else f"at {moment}"


def describe(table: TableInfo) -> list[str]:
    """What a table is: what one row stands for, when it is known, and its columns."""
    kinds = {"input": "an input", "row": "a row for each row of {0}", "grid": "rows at equal distances for each row of {0}", "one": "one row for all of {0}",
             "group": "a row for each group of {0}", "pair": "a row for each pair of {0} and {1}"}
    lines = [f"{table.name}: " + kinds[table.kind].format(*(source.name for source in table.sources))]
    facts = []
    if table.key:
        facts.append(f"key {', '.join(table.key)}")
    if table.series:
        facts.append(f"series {', '.join(table.series)}")
    if table.order:
        facts.append(f"{'time' if table.clock else 'order'} {', '.join(name + (' down' if down else '') for name, down in table.order)}")
    if table.status == "timed":
        facts.append(f"known {when_known(table)}")
    elif table.clock or table.status == "open":
        facts.append("complete only at the end of the data")
    if facts:
        lines.append("  " + "; ".join(facts))
    width = max(map(len, table.result))
    for name in table.result:
        column = table.columns[name]
        lines.append(f"  {name:{width}}  {column.type}" + ("   hindsight" if column.marked else ""))
    for name, definition in table.definitions.items():
        lines.append(f"  {name:{width}}  {'measure' if definition.kind == 'measure' else 'define'}")
    return lines


def assumptions(program: Checked) -> list[str]:
    lines = []
    for table in program.inputs:
        if table.status == "constant":
            lines.append(f"{table.name} has no time, so it counts as known from the beginning")
        else:
            lines.append(f"a row of {table.name} is known {when_known(table, 'its ')}")
    return lines


def show(table, limit: int) -> str:
    rows = [[text(value) for value in row.values()] for row in table.slice(0, limit).to_pylist()]
    names = table.column_names
    widths = [max(len(name), *(len(row[i]) for row in rows)) if rows else len(name) for i, name in enumerate(names)]
    lines = ["  ".join(name.ljust(width) for name, width in zip(names, widths)), "  ".join("-" * width for width in widths)]
    lines += ["  ".join(value.ljust(width) for value, width in zip(row, widths)).rstrip() for row in rows]
    if table.num_rows > limit:
        lines.append(f"… {table.num_rows - limit} more rows")
    return "\n".join(lines)


def text(value) -> str:
    return "missing" if value is None else f"{value:.6g}" if isinstance(value, float) else str(value)


def sources(program: Checked, folder: str) -> dict[str, str]:
    found = {}
    for table in program.inputs:
        path = os.path.join(folder, table.name)
        found[table.name] = path if os.path.isdir(path) else path + ".parquet"
    return found


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="sancho", description="Checks and runs programs in Sancho.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help in (("check", "show what each table is and when it is known, or the first mistake"), ("run", "show the rows of a table"),
                       ("explain", "show the plan of the engine")):
        command = commands.add_parser(name, help=help)
        command.add_argument("file")
        if name != "check":
            command.add_argument("--data", default=".", help="a folder with NAME.parquet, or a folder NAME with Parquet files, for each input")
            command.add_argument("--table", help="by default the last one of the program")
        if name == "run":
            command.add_argument("--rows", type=int, default=20, help="how many rows to show")
            command.add_argument("--out", help="write all rows to this Parquet file")
            command.add_argument("--reference", action="store_true", help="use the slow interpreter that follows the definition of the language")
    options = parser.parse_args(arguments)
    try:
        program = load(options.file)
        if options.command == "check":
            for table in program.names.values():
                print("\n".join(describe(table)) + "\n")
            if program.inputs:
                print("Assumed about the data:\n" + "\n".join(f"  {line}" for line in assumptions(program)))
            return 0
        data = sources(program, options.data)
        if options.command == "explain":
            from . import files
            from .compile import Compiler
            print(Compiler(program, {name: files(path) for name, path in data.items()}).query(options.table or list(program.names)[-1]).explain())
            return 0
        start = time.perf_counter()
        result = run(options.file, data, options.table, reference=options.reference)
        print(show(result, options.rows))
        print(f"\n{result.num_rows} rows in {time.perf_counter() - start:.2f} s")
        if options.out:
            import pyarrow.parquet as pq
            pq.write_table(result, options.out)
        return 0
    except (SanchoError, RunError, Unsupported, OSError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
