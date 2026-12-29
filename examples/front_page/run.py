"""Run the examples shown on the front page and format their results."""
from __future__ import annotations

import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa
import quixote as qe

HERE = Path(__file__).resolve().parent
SANCHO_TABLES = HERE.parent / "sancho" / "tables.sql"
LOOKAHEAD_TABLES = HERE / "lookahead_trades.sql"

SANCHO_TYPES = {
    "string": "text",
    "timestamp[ns, tz=UTC]": "instant",
    "double": "float",
    "int64": "int",
    "bool": "bool",
    "date32[day]": "date",
    "time64[ns]": "time_of_day",
}
SANCHO_WORDS = {"None": "missing", "True": "true", "False": "false"}


def format_table(table: pa.Table) -> str:
    """Format an Arrow table with aligned columns, right-aligning numbers."""
    numeric = [pa.types.is_integer(f.type) or pa.types.is_floating(f.type) or pa.types.is_decimal(f.type)
               for f in table.schema]
    rows = [table.column_names]
    for row in table.to_pylist():
        rows.append([
            "NULL" if value is None else str(value).removesuffix("+00:00")
            for value in row.values()
        ])
    widths = [max(len(cell) for cell in col) for col in zip(*rows)]
    lines = []
    for row_index, row in enumerate(rows):
        cells = [
            cell.rjust(width) if (row_index > 0 and is_num) else cell.ljust(width)
            for cell, width, is_num in zip(row, widths, numeric)
        ]
        lines.append("  ".join(cells).rstrip())
        if row_index == 0:
            lines.append("  ".join("-" * width for width in widths))
    return "\n".join(lines)


def format_sancho_table(table: pa.Table) -> str:
    """Format a Sancho result table with column names and inferred types."""
    rows = [
        table.column_names,
        [SANCHO_TYPES.get(str(field.type), str(field.type)) + "?" * field.nullable for field in table.schema],
    ]
    for row in table.to_pylist():
        rows.append([
            SANCHO_WORDS.get(str(value), str(value).removesuffix("+00:00"))
            for value in row.values()
        ])
    widths = [max(map(len, column)) for column in zip(*rows)]
    return "\n".join("  ".join(map(str.ljust, row, widths)).rstrip() for row in rows)


def run_bars(sql: str | None = None) -> tuple[pa.Table, str]:
    """Run the 5-minute bars SQL query against the same trades table as Sancho."""
    query = sql if sql is not None else (HERE / "bars.sql").read_text(encoding="utf-8")
    with qe.Session() as session:
        session.execute(SANCHO_TABLES.read_text(encoding="utf-8"))
        table = session.sql(query).to_arrow()
    return table, format_table(table)


def run_parquet_orders(sql: str | None = None) -> tuple[pa.Table, str]:
    """Write monthly order Parquet files and run the Parquet SQL query over them."""
    query = sql if sql is not None else (HERE / "parquet_orders.sql").read_text(encoding="utf-8")
    months = {
        "2026-01.parquet": pa.table({
            "order_id": pa.array([101, 102, 103, 104, 105, 106], type=pa.int64()),
            "region": ["north", "west", "east", "north", "south", "west"],
            "status": ["paid", "paid", "paid", "refunded", "paid", "paid"],
            "amount": pa.array([420, 310, 260, 190, 145, 290], type=pa.int64()),
        }),
        "2026-02.parquet": pa.table({
            "order_id": pa.array([201, 202, 203, 204, 205, 206], type=pa.int64()),
            "region": ["north", "east", "west", "north", "south", "east"],
            "status": ["paid", "paid", "cancelled", "paid", "paid", "paid"],
            "amount": pa.array([580, 340, 220, 460, 185, 210], type=pa.int64()),
        }),
    }
    with TemporaryDirectory() as directory:
        orders_dir = Path(directory) / "orders"
        orders_dir.mkdir()
        with qe.Session() as session:
            for name, rows in months.items():
                session.from_arrow(rows).sink_parquet(orders_dir / name)
            previous = Path.cwd()
            os.chdir(directory)
            try:
                table = session.sql(query).to_arrow()
            finally:
                os.chdir(previous)
    return table, format_table(table)


def run_lookahead_sql(sql: str | None = None) -> tuple[pa.Table, str]:
    """Run the look-ahead SQL join that reads prices from the future of the bar."""
    query = sql if sql is not None else (HERE / "lookahead.sql").read_text(encoding="utf-8")
    with qe.Session() as session:
        session.execute(LOOKAHEAD_TABLES.read_text(encoding="utf-8"))
        table = session.sql(query).to_arrow()
    return table, format_table(table)


def run_lookahead_broken(program: str | None = None) -> tuple[None, str]:
    """Run the broken Sancho program and return the check-time rejection message."""
    source = program if program is not None else (HERE / "lookahead_broken.sancho").read_text(encoding="utf-8")
    with qe.Session() as session:
        session.execute(LOOKAHEAD_TABLES.read_text(encoding="utf-8"))
        try:
            session.sancho(source).to_arrow()
        except (ValueError, TypeError, NotImplementedError) as refused:
            return None, str(refused)
    raise AssertionError("expected lookahead_broken.sancho to be refused")


def run_lookahead_fixed(program: str | None = None) -> tuple[pa.Table, str]:
    """Run the repaired Sancho program with `known by ts`."""
    source = program if program is not None else (HERE / "lookahead_fixed.sancho").read_text(encoding="utf-8")
    with qe.Session() as session:
        session.execute(LOOKAHEAD_TABLES.read_text(encoding="utf-8"))
        table = session.sancho(source).to_arrow()
    return table, format_sancho_table(table)


RUNNERS = {
    "bars": run_bars,
    "parquet_orders": run_parquet_orders,
    "lookahead_sql": run_lookahead_sql,
    "lookahead_broken": run_lookahead_broken,
    "lookahead_fixed": run_lookahead_fixed,
}


if __name__ == "__main__":
    names = sys.argv[1:] or list(RUNNERS)
    for name in names:
        _, text = RUNNERS[name]()
        out = HERE / f"{name}.txt"
        out.write_text(text + "\n", encoding="utf-8")
        print(f"=== {out.name} ===\n{text}\n")
