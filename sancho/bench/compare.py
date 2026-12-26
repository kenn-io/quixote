"""Times the programs in `programs` on Quixote, and the same questions in SQL on DuckDB, over the same Parquet files.

    python -m sancho.bench.compare DATA [--threads 16] [--runs 3] [--only 02 05] [--out results.json]

Each engine reads the files from disk in every run. The first run of a program is reported apart from the best of the
later ones, for which the files are in the page cache. The time for Quixote holds everything from the text of the
program to the last row of the result: reading, checking and compiling it, and running the plan.
The settings of DuckDB come from benchmarks/engines.py. The results must agree in every row, or nothing is reported.
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import math
import os
import time
from pathlib import Path

import pyarrow as pa

from ..check import check
from ..compile import Compiler

PROGRAMS = Path(__file__).parent / "programs"
TABLES = ("trades", "quotes", "news")


class Quixote:
    name = "Sancho on Quixote"
    suffix = ".sancho"

    def __init__(self, data: str, threads: int, memory: str):
        import quixote as qe
        self.files = {table: sorted(glob.glob(f"{data}/{table}/*.parquet")) for table in TABLES}
        amount = int(memory.split("GiB")[0])
        self.runtime = qe.Runtime(cpu_threads=threads, memory_limit=f"{amount} GiB")
        self.session = lambda: qe.Session(self.runtime, query_memory_limit=f"{amount * 9 // 10} GiB")  # Nearly all of it for one query, as in DuckDB.

    def run(self, path: Path) -> pa.Table:
        program = check(path.read_text(), str(path))
        return Compiler(program, self.files, session=self.session()).run(list(program.names)[-1])


class DuckDB:
    name = "DuckDB"
    suffix = ".sql"

    def __init__(self, data: str, threads: int, memory: str, configuration: str = "duckdb"):
        import duckdb
        from benchmarks.engines import CONFIGURATIONS
        settings = CONFIGURATIONS[configuration]
        self.connection = duckdb.connect(config={"threads": threads, "memory_limit": memory.replace(" ", "")})
        for name, value in settings.options.items():
            self.connection.execute(f"SET {name} = {value}")
        self.connection.execute("SET TimeZone = 'UTC'")
        self.settings = f"{settings.label} {duckdb.__version__}, {settings.settings}"
        for table in TABLES:
            self.connection.execute(f"CREATE VIEW {table} AS FROM read_parquet('{data}/{table}/*.parquet')")

    def run(self, path: Path) -> pa.Table:
        return self.connection.sql(path.read_text()).to_arrow_table()


ENGINES = {"quixote": Quixote, "duckdb": DuckDB}


def rows(table: pa.Table, names: list[str]) -> list[tuple]:
    columns = []
    for name in names:
        column = table[name]
        if pa.types.is_timestamp(column.type):
            column = column.cast(pa.timestamp("us", "UTC")).cast(pa.int64())
        columns.append(column.to_pylist())
    return list(zip(*columns))


def agree(left: pa.Table, right: pa.Table) -> str | None:
    """What is different, if something is. Floats may differ in their last digits."""
    if set(left.column_names) != set(right.column_names):
        return f"columns {left.column_names} and {right.column_names}"
    if left.num_rows != right.num_rows:
        return f"{left.num_rows} and {right.num_rows} rows"
    names = sorted(left.column_names, key=lambda name: pa.types.is_floating(left[name].type))

    def key(row):
        return tuple((value is None, value if value is not None and not isinstance(value, float) else 0) for value in row)

    for a, b in zip(sorted(rows(left, names), key=key), sorted(rows(right, names), key=key)):
        for name, x, y in zip(names, a, b):
            numbers = all(isinstance(v, (int, float)) or type(v).__name__ == "Decimal" for v in (x, y))
            if x != y and not (numbers and (math.isclose(x, y, rel_tol=1e-7, abs_tol=1e-7) or x != x and y != y)) and not (x is None and y != y):
                return f"{name}: {x!r} and {y!r} in {a}"
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data")
    parser.add_argument("--threads", type=int, default=16)
    parser.add_argument("--memory", default="64 GiB")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--only", nargs="*", default=[])
    parser.add_argument("--engines", nargs="*", default=list(ENGINES))
    parser.add_argument("--out")
    options = parser.parse_args()
    engines = {name: ENGINES[name](options.data, options.threads, options.memory) for name in options.engines}
    results, wrong = {}, []
    print(f"{'program':26}" + "".join(f"{engine.name:>30}" for engine in engines.values()) + "   (seconds: first run, best of the others)")
    for path in sorted(PROGRAMS.glob("[0-9]*.sancho")):
        if options.only and not any(path.name.startswith(only) for only in options.only):
            continue
        answers, times = {}, {}
        for name, engine in engines.items():
            times[name] = []
            for _ in range(options.runs):
                start = time.perf_counter()
                answers[name] = engine.run(path.with_suffix(engine.suffix))
                times[name].append(time.perf_counter() - start)
        tables = list(answers.values())
        difference = agree(*tables) if len(tables) == 2 else None
        if difference:
            wrong.append(path.stem)
        results[path.stem] = {"rows": tables[0].num_rows, **times}
        print(f"{path.stem:26}" + "".join(f"{t[0]:>20.2f}{min(t[1:] or t):>10.2f}" for t in times.values()) + f"   {tables[0].num_rows} rows"
              + (f"   DIFFERENT {difference}" if difference else ""), flush=True)
    if options.out:
        about = json.loads(Path(options.data, "about.json").read_text())
        settings = [getattr(engine, "settings", engine.name) for engine in engines.values()]
        Path(options.out).write_text(json.dumps({"data": about, "threads": options.threads, "settings": settings, "cpus": os.cpu_count(),
                                                 "date": dt.date.today().isoformat(), "programs": results}, indent=1))
    if wrong:
        raise SystemExit(f"different results: {', '.join(wrong)}")


if __name__ == "__main__":
    main()
