"""A session for a query builder that can only read the verified TPC-H tables. Imports no Quixote."""
from __future__ import annotations

from pathlib import Path


def make_audited_context(
    inner_session, allowed_paths: set[Path]
):
    """Build an unforgeable session/query capability pair backed by closure state.

    Builders never receive a reference to the raw quixote.Session or raw quixote.Query.
    Every returned query handle carries only an opaque token mapped inside this closure.
    """
    allowed = frozenset(allowed_paths)
    queries_by_token: dict[object, object] = {}
    grouped_by_token: dict[object, object] = {}
    scanned_paths: list[Path] = []

    def _wrap_query(q) -> _TrackedQuery:
        token = object()
        queries_by_token[token] = q
        return _TrackedQuery(token)

    def _wrap_grouped(g) -> _TrackedGroupedQuery:
        token = object()
        grouped_by_token[token] = g
        return _TrackedGroupedQuery(token)

    class _TrackedGroupedQuery:
        __slots__ = ("_tok",)

        def __init__(self, tok: object) -> None:
            object.__setattr__(self, "_tok", tok)

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("_TrackedGroupedQuery is immutable")

        def agg(self, *expressions) -> _TrackedQuery:
            return _wrap_query(grouped_by_token[self._tok].agg(*expressions))

    class _TrackedQuery:
        __slots__ = ("_tok",)

        def __init__(self, tok: object) -> None:
            object.__setattr__(self, "_tok", tok)

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("_TrackedQuery is immutable")

        @property
        def schema(self):
            return queries_by_token[self._tok].schema

        def filter(self, predicate) -> _TrackedQuery:
            return _wrap_query(queries_by_token[self._tok].filter(predicate))

        def select(self, *expressions) -> _TrackedQuery:
            return _wrap_query(queries_by_token[self._tok].select(*expressions))

        def group_by(self, *keys) -> _TrackedGroupedQuery:
            return _wrap_grouped(queries_by_token[self._tok].group_by(*keys))

        def limit(self, n: int) -> _TrackedQuery:
            return _wrap_query(queries_by_token[self._tok].limit(n))

        def sort(self, *by, descending=False, nulls_first=False) -> _TrackedQuery:
            return _wrap_query(
                queries_by_token[self._tok].sort(
                    *by, descending=descending, nulls_first=nulls_first
                )
            )

        def join(self, other, *args, **kwargs) -> _TrackedQuery:
            if not isinstance(other, _TrackedQuery) or other._tok not in queries_by_token:
                raise PermissionError(
                    "join right-hand query must originate from the same audited session"
                )
            return _wrap_query(
                queries_by_token[self._tok].join(queries_by_token[other._tok], *args, **kwargs)
            )

        def explain(self) -> str:
            return queries_by_token[self._tok].explain()

    class _AuditedSession:
        __slots__ = ()

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("_AuditedSession is immutable")

        def scan_parquet(self, path: str | Path, *, columns=None) -> _TrackedQuery:
            resolved = Path(path).resolve()
            if resolved not in allowed:
                raise PermissionError(
                    f"disallowed scan path {resolved}; expected one of "
                    f"{sorted(p.name for p in allowed)} in the verified tables directory"
                )
            scanned_paths.append(resolved)
            return _wrap_query(inner_session.scan_parquet(resolved, columns=columns))

        def from_arrow(self, *_args, **_kwargs):
            raise PermissionError(
                "session.from_arrow() is forbidden in TPC-H eval queries; scan the Parquet tables"
            )

    def resolve_query(handle: object):
        if not isinstance(handle, _TrackedQuery) or handle._tok not in queries_by_token:
            raise PermissionError(
                "query builder must return a query constructed from the audited session's scan_parquet()"
            )
        if not scanned_paths or any(p not in allowed for p in scanned_paths):
            raise PermissionError("query builder did not scan verified input tables exclusively")
        native = queries_by_token[handle._tok]
        plan_text = native.explain()
        if "stream ->" in plan_text or "table ->" in plan_text:
            raise PermissionError(
                f"query plan contains non-Parquet source: {plan_text!r}"
            )
        return native

    return _AuditedSession(), resolve_query
