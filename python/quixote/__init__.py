"""An embeddable Arrow-compatible query engine."""

from __future__ import annotations

import atexit
from collections.abc import Iterable, Mapping, Sequence
import os
import threading

from . import _native
from ._native import (
    Batch, CancelledError, Expr, Field, GroupedQuery, Query, QueryProfile, ResourceLimitError, Result, Runtime,
    lit_int8, lit_int16, lit_uint8, lit_uint16, lit_uint32, lit_uint64,
    Schema, Session, SortKey, Stream, Type, TypeId, WindowFrame, __version__, coalesce, col, count_rows, dense_rank, greatest, groups_between, if_else, least, make_date, make_time, make_timestamp, null_if, lit, list_, lit_float32, lit_null, range_between, rank, row_number, rows_between, struct_,
)

int8 = Type.int8
int16 = Type.int16
uint8 = Type.uint8
uint16 = Type.uint16
uint32 = Type.uint32
uint64 = Type.uint64
float32 = Type.float32

__all__ = [
    "Batch", "CancelledError", "Expr", "Field", "GroupedQuery", "Query", "QueryProfile", "ResourceLimitError", "Result",
    "int8", "lit_int8", "int16", "lit_int16", "uint8", "lit_uint8", "uint16", "lit_uint16", "uint32", "lit_uint32", "uint64", "lit_uint64",
    "Runtime", "Schema", "Session", "SortKey", "Stream", "Type", "TypeId", "WindowFrame", "__version__",
    "close_default_session", "coalesce", "col", "count_rows", "default_runtime", "default_session", "dense_rank",
    "execute", "float32", "from_arrow", "from_polars", "greatest", "groups_between", "if_else", "least", "list_", "lit", "lit_float32", "lit_null", "make_date", "make_time", "make_timestamp", "null_if", "range_between", "rank",
    "register", "row_number", "rows_between", "scan_parquet", "scan_vortex", "set_default_session", "sql", "struct_",
    "tables", "union_all", "unregister",
]


def __getattr__(name: str) -> object:
    hint = ". Count rows with quixote.count_rows()" if name == "count" else ""
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}{hint}", name=name)


_state_lock = threading.Lock()
_default_runtime: Runtime | None = None
_default_session: Session | None = None
_default_session_owned = False


def _parse_env_int(name: str) -> int | None:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    text = raw.strip()
    try:
        value = int(text)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}")
    return value


def _parse_env_bytes(name: str) -> int | str | None:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    text = raw.strip()
    return int(text) if text.isdigit() else text


def _default_query_memory_limit() -> int | str | None:
    return _parse_env_bytes("QUIXOTE_QUERY_MEMORY_LIMIT")


def _ensure_default_runtime_locked() -> Runtime:
    global _default_runtime
    if _default_runtime is None:
        _default_runtime = Runtime(
            cpu_threads=_parse_env_int("QUIXOTE_CPU_THREADS"),
            io_threads=_parse_env_int("QUIXOTE_IO_THREADS"),
            memory_limit=_parse_env_bytes("QUIXOTE_MEMORY_LIMIT"),
        )
    return _default_runtime


def default_runtime() -> Runtime:
    """Return the lazily created process-default Runtime.

    Respects QUIXOTE_CPU_THREADS, QUIXOTE_IO_THREADS and QUIXOTE_MEMORY_LIMIT
    when read before first initialization. Importing quixote does not create it.
    """
    runtime = _default_runtime
    if runtime is not None:
        return runtime
    with _state_lock:
        return _ensure_default_runtime_locked()


def default_session() -> Session:
    """Return the lazily created process-default Session used by top-level helpers.

    Respects QUIXOTE_QUERY_MEMORY_LIMIT when read before first initialization.
    """
    global _default_session, _default_session_owned
    session = _default_session
    if session is not None:
        return session
    with _state_lock:
        if _default_session is None:
            runtime = _ensure_default_runtime_locked()
            _default_session = Session(
                runtime,
                query_memory_limit=_parse_env_bytes("QUIXOTE_QUERY_MEMORY_LIMIT"),
            )
            _default_session_owned = True
        return _default_session


def set_default_session(session: Session | None) -> None:
    """Replace the process-default Session used by top-level helpers.

    Pass None to clear it so the next top-level call creates a fresh default Session.
    If the previous default Session was created internally, it is closed.
    """
    if session is not None and not isinstance(session, Session):
        raise TypeError("session must be a Session or None")
    previous: Session | None = None
    close_previous = False
    with _state_lock:
        global _default_session, _default_session_owned
        previous = _default_session
        close_previous = _default_session_owned and previous is not session
        _default_session = session
        _default_session_owned = False
    if close_previous and previous is not None:
        previous.close()
    del previous


def close_default_session() -> None:
    """Close and clear the process-default Session without closing the shared default Runtime.

    The next top-level call creates a fresh default Session with an empty catalog.
    """
    previous: Session | None = None
    with _state_lock:
        global _default_session, _default_session_owned
        previous = _default_session
        _default_session = None
        _default_session_owned = False
    if previous is not None:
        previous.close()


def _shutdown() -> None:
    # No thread of the engine may need Python once it shuts down. Handlers that were registered
    # before this one still run after it and can use Quixote as usual, unless a Python source
    # does not return: closing would wait for it.
    if _native._finish_queries():
        _shutdown_defaults()


def _shutdown_defaults() -> None:
    session: Session | None = None
    close_session = False
    runtime: Runtime | None = None
    with _state_lock:
        global _default_session, _default_session_owned, _default_runtime
        session = _default_session
        close_session = _default_session_owned
        _default_session = None
        _default_session_owned = False
        runtime = _default_runtime
        _default_runtime = None
    if close_session and session is not None:
        session.close()
    del session
    if runtime is not None:
        runtime.close()


def _before_fork() -> None:
    _state_lock.acquire()


def _after_fork_in_parent() -> None:
    _state_lock.release()


def _after_fork_in_child() -> None:
    global _state_lock, _default_session, _default_session_owned, _default_runtime
    _native._after_fork_in_child()
    _state_lock = threading.Lock()
    _default_session = None
    _default_session_owned = False
    _default_runtime = None


atexit.register(_shutdown)
if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_before_fork,
        after_in_parent=_after_fork_in_parent,
        after_in_child=_after_fork_in_child,
    )


def from_arrow(input: object) -> Query:
    """Import an Arrow PyCapsule array/stream producer on the default Session.

    A query over a table, a frame or a batch can run any number of times, and one over a stream or a reader once.
    """
    return default_session().from_arrow(input)


def from_polars(df: object) -> Query:
    """Import a Polars DataFrame or Series on the default Session via the Arrow PyCapsule interface."""
    return default_session().from_polars(df)


def scan_parquet(path: str | os.PathLike[str] | Iterable[str | os.PathLike[str]], *,
                 columns: Sequence[str] | None = None, binary_as_string: bool = False, union_by_name: bool = False,
                 hive_partitioning: bool = False) -> Query:
    """Scan local Parquet files, directories, or globs on the default Session."""
    return default_session().scan_parquet(path, columns=columns, binary_as_string=binary_as_string, union_by_name=union_by_name,
                                          hive_partitioning=hive_partitioning)


def scan_vortex(path: str | os.PathLike[str] | Iterable[str | os.PathLike[str]], *,
                columns: Sequence[str] | None = None) -> Query:
    """Scan local Vortex files on the default Session."""
    return default_session().scan_vortex(path, columns=columns)


def register(name: str, source: object, *, primary_key: str | Sequence[str] | None = None) -> None:
    """Register a SQL table or query on the default Session."""
    default_session().register(name, source, primary_key=primary_key)


def unregister(name: str) -> bool:
    """Remove a registered table or view from the default Session."""
    return default_session().unregister(name)


def tables() -> list[str]:
    """List tables and views registered on the default Session."""
    return default_session().tables()


def sql(statement: str, *, params: Sequence[object] | None = None, tables: Mapping[str, object] | None = None,
        python_tables: bool = False) -> Query:
    """Plan one read-only SQL statement as a lazy Query on the default Session.

    params has a value for each ? of the statement, or for $1, $2 and so on.
    Pass python_tables=True (when tables is omitted) to resolve missing
    unqualified names from the caller's Python locals and globals.
    """
    return default_session().sql(statement, params=params, tables=tables, python_tables=python_tables)


def execute(statement: str, *, params: Sequence[object] | None = None, tables: Mapping[str, object] | None = None,
            memory_limit: int | str | None = None, max_contexts: int | None = None,
            profile: bool = False, python_tables: bool = False) -> Result | None:
    """Run one or more semicolon-separated SQL statements on the default Session.

    params has a value for each ? of a single statement, or for $1, $2 and so on.
    Pass python_tables=True (when tables is omitted) to resolve missing
    unqualified names from the caller's Python locals and globals (except
    inside CREATE VIEW).
    """
    return default_session().execute(
        statement,
        params=params,
        tables=tables,
        memory_limit=memory_limit,
        max_contexts=max_contexts,
        profile=profile,
        python_tables=python_tables,
    )


def union_all(queries: Iterable[Query]) -> Query:
    """Append the rows of one or more queries in iterable order, keeping duplicates."""
    items = list(queries)
    if not items:
        raise ValueError("union_all requires at least one query")
    if not all(isinstance(q, Query) for q in items):
        raise TypeError("union_all expects Query objects")
    # Keep the bound tree shallow even for a long list of files.
    while len(items) > 1:
        pairs = [items[i].union_all(items[i + 1]) for i in range(0, len(items) - 1, 2)]
        if len(items) % 2:
            pairs.append(items[-1])
        items = pairs
    return items[0]
