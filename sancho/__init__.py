"""Sancho, a query language for time series and tables.

    import sancho
    result = sancho.run("fills.sancho", {"trades": trades, "quotes": "quotes/*.parquet"})

`data` gives each input of the program a PyArrow table, a Quixote query, or the path of Parquet files.
"""
from __future__ import annotations

import glob
import os

import pyarrow as pa

from .check import check
from .data import RunError, Unsupported, types_in_files
from .syntax import SanchoError

__all__ = ["RunError", "SanchoError", "Unsupported", "check", "run"]


def load(program: str | os.PathLike):
    """A checked program, from its text or from the path of a file."""
    text = os.fspath(program)
    if "\n" in text or not text.endswith(".sancho"):
        return check(text)
    with open(text, encoding="utf-8") as file:
        return check(file.read(), text)


def files(path: str | os.PathLike) -> list[str]:
    """The Parquet files behind a path: a file, a folder or a pattern."""
    path = os.fspath(path)
    if os.path.isfile(path):  # Also if its name could be read as a pattern.
        return [path]
    found = sorted(glob.glob(os.path.join(path, "*.parquet")) if os.path.isdir(path) else glob.glob(path))
    if not found:
        raise RunError(f"there are no Parquet files at {path}")
    return found


def source_of(name: str, given):
    """What is given for an input as a table, a query or a list of files: a path, or anything that Arrow makes a table of."""
    import quixote as qe
    if isinstance(given, (str, os.PathLike)):
        return files(given)
    if isinstance(given, (list, tuple)) and given:
        if all(isinstance(part, (str, os.PathLike)) for part in given):
            return [file for part in given for file in files(part)]
        if all(isinstance(part, pa.RecordBatch) for part in given):
            return pa.Table.from_batches(given)
    if isinstance(given, (pa.Table, qe.Query)):
        return given
    if hasattr(given, "to_table"):  # A dataset or its scanner
        return given.to_table()
    if hasattr(given, "__arrow_c_stream__") or hasattr(given, "__arrow_c_array__"):
        return pa.table(given)
    raise RunError(f"the data for {name} are of the type {type(given).__name__}; give an Arrow table, the path of Parquet files or a query of Quixote")


def run(program, data: dict[str, object], table: str | None = None, *, parameters: dict[str, object] | None = None, session=None,
        reference: bool = False):
    """The rows of a table of the program, by default its last one, as a PyArrow table.

    `reference` uses the slow interpreter that follows the definition of the language step by step.
    """
    checked = load(program)
    table = table or list(checked.names)[-1]
    if table not in checked.names:
        raise RunError(f"the program has no table {table!r}; it has {', '.join(checked.names)}")
    data = {name: source_of(name, given) for name, given in data.items()}
    if reference:
        import pyarrow.parquet as pq
        import quixote as qe

        from .reference import Reference
        for source in checked.inputs:
            if isinstance(data.get(source.name), list):
                types_in_files(source, data[source.name])
        tables = {name: pq.read_table(source) if isinstance(source, list) else source.to_arrow() if isinstance(source, qe.Query) else source
                  for name, source in data.items()}
        return Reference(checked, tables, parameters).run(table)
    from .compile import Compiler
    return Compiler(checked, data, parameters, session).run(table)
