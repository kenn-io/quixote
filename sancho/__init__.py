"""Sancho, a query language for time series and tables.

    import sancho
    result = sancho.run("fills.sancho", {"trades": trades, "quotes": "quotes/*.parquet"})

`data` gives each input of the program a PyArrow table, a Quixote query, or the path of Parquet files.
"""
from __future__ import annotations

import glob
import os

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


def files(path: str) -> list[str]:
    """The Parquet files behind a path: a file, a folder or a pattern."""
    found = sorted(glob.glob(os.path.join(path, "*.parquet")) if os.path.isdir(path) else glob.glob(path))
    if not found:
        raise RunError(f"there are no Parquet files at {path}")
    return found


def run(program, data: dict[str, object], table: str | None = None, *, parameters: dict[str, object] | None = None, session=None,
        reference: bool = False):
    """The rows of a table of the program, by default its last one, as a PyArrow table.

    `reference` uses the slow interpreter that follows the definition of the language step by step.
    """
    checked = load(program)
    table = table or list(checked.names)[-1]
    if table not in checked.names:
        raise RunError(f"the program has no table {table!r}; it has {', '.join(checked.names)}")
    data = {name: files(source) if isinstance(source, (str, os.PathLike)) else source for name, source in data.items()}
    if reference:
        import pyarrow.parquet as pq

        from .reference import Reference
        import quixote as qe
        for source in checked.inputs:
            if isinstance(data.get(source.name), list):
                types_in_files(source, data[source.name])
        tables = {name: pq.read_table(source) if isinstance(source, list) else source.to_arrow() if isinstance(source, qe.Query) else source
                  for name, source in data.items()}
        return Reference(checked, tables, parameters).run(table)
    from .compile import Compiler
    return Compiler(checked, data, parameters, session).run(table)
