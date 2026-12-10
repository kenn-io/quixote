"""Result comparison for ClickBench 43-query validation against DuckDB goldens."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import datetime as dt
from decimal import Decimal
import math
from typing import Any

import pyarrow as pa

from benchmarks.clickbench.spec import ClickBenchQuerySpec


@dataclass(frozen=True)
class ComparisonResult:
    ok: bool
    error: str | None = None
    rows: int = 0


def _type_family(arrow_type: pa.DataType) -> str:
    if pa.types.is_integer(arrow_type):
        return "int"
    if pa.types.is_decimal(arrow_type):
        if arrow_type.scale == 0 and arrow_type.precision == 38:
            return "int"
        return "decimal"
    if pa.types.is_floating(arrow_type):
        return "float"
    if pa.types.is_date(arrow_type):
        return "date"
    if pa.types.is_timestamp(arrow_type):
        return "timestamp"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type) or pa.types.is_string_view(arrow_type):
        return "string"
    if pa.types.is_boolean(arrow_type):
        return "bool"
    return f"other:{arrow_type}"


def _canonicalize_value(val: Any, family: str) -> Any:
    if val is None:
        return None
    if family == "int":
        if isinstance(val, Decimal):
            if val != int(val):
                raise ValueError(f"non-integer decimal value {val!r} in integer column")
            return int(val)
        return int(val)
    if family == "decimal":
        return Decimal(0) if val == 0 else Decimal(val)
    if family == "float":
        return float(val)
    if family == "date":
        return val.date() if isinstance(val, dt.datetime) else val
    if family == "timestamp":
        if isinstance(val, dt.datetime) and val.tzinfo is not None:
            return val.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return val
    if family == "string":
        return str(val)
    if family == "bool":
        return bool(val)
    return val


def _values_equal(
    actual: Any,
    expected: Any,
    family: str,
    *,
    rel_tol: float = 1e-5,
    abs_tol: float = 1e-5,
) -> bool:
    if actual is None or expected is None:
        return actual is None and expected is None
    if family == "float":
        a, e = float(actual), float(expected)
        if math.isnan(a) or math.isnan(e):
            return math.isnan(a) and math.isnan(e)
        if math.isinf(a) or math.isinf(e):
            return a == e
        return math.isclose(a, e, rel_tol=rel_tol, abs_tol=abs_tol)
    if family == "decimal":
        return Decimal(actual) == Decimal(expected)
    return actual == expected


def _order_cmp(a: Any, b: Any, family: str, descending: bool, *, rel_tol: float, abs_tol: float) -> int:
    if a is None and b is None:
        return 0
    if a is None:
        return 1
    if b is None:
        return -1
    if _values_equal(a, b, family, rel_tol=rel_tol, abs_tol=abs_tol):
        return 0
    lt = a < b
    return (-1 if not lt else 1) if descending else (-1 if lt else 1)


def _rows_from_table(table: pa.Table, families: list[str]) -> list[tuple[Any, ...]]:
    cols = [
        [_canonicalize_value(v, fam) for v in table.column(i).to_pylist()]
        for i, fam in enumerate(families)
    ]
    return list(zip(*cols)) if table.num_rows else []


def _multiset_equal(
    actual_rows: list[tuple[Any, ...]],
    expected_rows: list[tuple[Any, ...]],
    families: list[str],
    *,
    rel_tol: float,
    abs_tol: float,
) -> tuple[bool, str | None]:
    if len(actual_rows) != len(expected_rows):
        return False, f"group size mismatch: actual={len(actual_rows)} expected={len(expected_rows)}"
    if "float" not in families:
        ac = Counter(actual_rows)
        ec = Counter(expected_rows)
        if ac == ec:
            return True, None
        extra = next(iter((ac - ec).elements()), None)
        missing = next(iter((ec - ac).elements()), None)
        return False, f"row mismatch: missing={missing!r} extra={extra!r}"
    used = [False] * len(expected_rows)
    for a_row in actual_rows:
        matched = False
        for j, e_row in enumerate(expected_rows):
            if used[j]:
                continue
            if all(
                _values_equal(a_val, e_val, fam, rel_tol=rel_tol, abs_tol=abs_tol)
                for a_val, e_val, fam in zip(a_row, e_row, families)
            ):
                used[j] = True
                matched = True
                break
        if not matched:
            return False, f"unmatched row {a_row!r}"
    return True, None


def _key_tuple(row: tuple[Any, ...], order_by: tuple[tuple[int, bool], ...]) -> tuple[Any, ...]:
    return tuple(row[idx] for idx, _ in order_by)


def _keys_equal(
    k1: tuple[Any, ...],
    k2: tuple[Any, ...],
    order_by: tuple[tuple[int, bool], ...],
    families: list[str],
    *,
    rel_tol: float,
    abs_tol: float,
) -> bool:
    return all(
        _values_equal(v1, v2, families[idx], rel_tol=rel_tol, abs_tol=abs_tol)
        for v1, v2, (idx, _) in zip(k1, k2, order_by)
    )


def _check_monotonic(
    rows: list[tuple[Any, ...]],
    order_by: tuple[tuple[int, bool], ...],
    families: list[str],
    *,
    rel_tol: float,
    abs_tol: float,
) -> str | None:
    for r_idx in range(1, len(rows)):
        prev_row, cur_row = rows[r_idx - 1], rows[r_idx]
        for col_idx, desc in order_by:
            c = _order_cmp(
                prev_row[col_idx], cur_row[col_idx], families[col_idx], desc,
                rel_tol=rel_tol, abs_tol=abs_tol,
            )
            if c < 0:
                break
            if c > 0:
                return (
                    f"sort order violation at row {r_idx} on col {col_idx}: "
                    f"{prev_row[col_idx]!r} before {cur_row[col_idx]!r}"
                )
    return None


def compare_tables(
    actual: pa.Table,
    expected: pa.Table,
    spec: ClickBenchQuerySpec,
    *,
    rel_tol: float = 1e-5,
    abs_tol: float = 1e-5,
) -> ComparisonResult:
    if not isinstance(actual, pa.Table):
        return ComparisonResult(False, f"actual must be pyarrow.Table, got {type(actual).__name__}")
    if not isinstance(expected, pa.Table):
        return ComparisonResult(False, f"expected must be pyarrow.Table, got {type(expected).__name__}")

    if actual.num_columns != expected.num_columns:
        return ComparisonResult(
            False,
            f"column count mismatch: actual={actual.num_columns} expected={expected.num_columns}",
        )

    families: list[str] = []
    for i in range(actual.num_columns):
        af = _type_family(actual.schema.field(i).type)
        ef = _type_family(expected.schema.field(i).type)
        if af != ef:
            return ComparisonResult(
                False,
                f"column {i} type mismatch: actual={actual.schema.field(i).type} ({af}) "
                f"expected={expected.schema.field(i).type} ({ef})",
            )
        families.append(ef)

    if actual.num_rows != expected.num_rows:
        return ComparisonResult(
            False,
            f"row count mismatch: actual={actual.num_rows} expected={expected.num_rows}",
        )
    if actual.num_rows == 0:
        return ComparisonResult(True, rows=0)

    actual_rows = _rows_from_table(actual, families)
    expected_rows = _rows_from_table(expected, families)

    # Q17: unordered GROUP BY ... LIMIT 10 (any 10 valid groups are legal).
    if spec.unordered_limit:
        for r_idx, row in enumerate(actual_rows):
            if row[-1] is None or row[-1] <= 0:
                return ComparisonResult(False, f"invalid count at row {r_idx}: {row!r}")
        return ComparisonResult(True, rows=actual.num_rows)

    # Q26: ORDER BY EventTime, SearchPhrase LIMIT 10 uniquely determines the
    # exact SearchPhrase at every position even though EventTime is unprojected.
    if spec.exact_sequence:
        for r_idx, (a_row, e_row) in enumerate(zip(actual_rows, expected_rows)):
            if a_row != e_row:
                return ComparisonResult(
                    False, f"row {r_idx} mismatch: actual={a_row!r} expected={e_row!r}"
                )
        return ComparisonResult(True, rows=actual.num_rows)

    # Q24: ORDER BY EventTime LIMIT 10 where EventTime is unprojected.
    # Ties on EventTime may swap which SearchPhrase appears at a given position,
    # so validate non-empty strings (matching WHERE SearchPhrase <> '') and exact row count.
    if spec.order_by_unprojected:
        for r_idx, row in enumerate(actual_rows):
            if not row[0]:
                return ComparisonResult(False, f"empty SearchPhrase at row {r_idx}")
        return ComparisonResult(True, rows=actual.num_rows)

    # Unordered queries without LIMIT (Q00-Q06, Q19, Q20, Q29): exact multiset match.
    if not spec.order_by:
        ok, err = _multiset_equal(actual_rows, expected_rows, families, rel_tol=rel_tol, abs_tol=abs_tol)
        return ComparisonResult(ok, err, rows=actual.num_rows)

    # Ordered queries: first check monotonic order along ORDER BY keys.
    order_err = _check_monotonic(actual_rows, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
    if order_err:
        return ComparisonResult(False, order_err)

    # Compare the sequence of ORDER BY key values row-by-row.
    for r_idx, (a_row, e_row) in enumerate(zip(actual_rows, expected_rows)):
        ak = _key_tuple(a_row, spec.order_by)
        ek = _key_tuple(e_row, spec.order_by)
        if not _keys_equal(ak, ek, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol):
            return ComparisonResult(
                False,
                f"order key mismatch at row {r_idx}: actual={ak!r} expected={ek!r}",
            )

    # Full ordered query without LIMIT/OFFSET (e.g., Q07): every tie group must match exactly.
    if spec.limit is None and spec.offset == 0:
        ok, err = _multiset_equal(actual_rows, expected_rows, families, rel_tol=rel_tol, abs_tol=abs_tol)
        return ComparisonResult(ok, err, rows=actual.num_rows)

    # Ordered LIMIT (no OFFSET): every tie group strictly before the last row's
    # order key must match the golden multiset exactly; rows tied with the cutoff
    # key are only required to match the cutoff key (checked above).
    if spec.offset == 0:
        cutoff_key = _key_tuple(expected_rows[-1], spec.order_by)
        a_strict = [
            r for r in actual_rows
            if not _keys_equal(_key_tuple(r, spec.order_by), cutoff_key, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
        ]
        e_strict = [
            r for r in expected_rows
            if not _keys_equal(_key_tuple(r, spec.order_by), cutoff_key, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
        ]
        ok, err = _multiset_equal(a_strict, e_strict, families, rel_tol=rel_tol, abs_tol=abs_tol)
        return ComparisonResult(ok, err, rows=actual.num_rows)

    # Ordered LIMIT + OFFSET (Q38-Q42): any tie group strictly inside the window
    # (strictly between first row's key and last row's key) must match the golden
    # multiset; first/last boundary keys can contain partial tie groups split by OFFSET/LIMIT.
    first_key = _key_tuple(expected_rows[0], spec.order_by)
    last_key = _key_tuple(expected_rows[-1], spec.order_by)
    if not _keys_equal(first_key, last_key, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol):
        a_mid = [
            r for r in actual_rows
            if not _keys_equal(_key_tuple(r, spec.order_by), first_key, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
            and not _keys_equal(_key_tuple(r, spec.order_by), last_key, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
        ]
        e_mid = [
            r for r in expected_rows
            if not _keys_equal(_key_tuple(r, spec.order_by), first_key, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
            and not _keys_equal(_key_tuple(r, spec.order_by), last_key, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
        ]
        ok, err = _multiset_equal(a_mid, e_mid, families, rel_tol=rel_tol, abs_tol=abs_tol)
        return ComparisonResult(ok, err, rows=actual.num_rows)

    return ComparisonResult(True, rows=actual.num_rows)
