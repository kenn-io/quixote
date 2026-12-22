"""Strict result comparison for TPC-H query validation."""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
import datetime as dt
from decimal import Decimal
import math
from typing import Any

import pyarrow as pa

from benchmarks.tpch.spec import QuerySpec


@dataclass(frozen=True)
class ComparisonResult:
    ok: bool
    error: str | None = None
    rows: int = 0


def _type_family(arrow_type: pa.DataType, *, allow_hugeint_as_int: bool = False) -> str:
    if pa.types.is_integer(arrow_type):
        return "int"
    if pa.types.is_decimal(arrow_type):
        if allow_hugeint_as_int and arrow_type.scale == 0 and arrow_type.precision == 38:
            return "int"
        return "decimal"
    if pa.types.is_floating(arrow_type):
        return "float"
    if pa.types.is_date(arrow_type):
        return "date"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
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
        if isinstance(val, Decimal):
            return Decimal(0) if val == 0 else val
        raise TypeError(f"expected Decimal, got {type(val).__name__}")
    if family == "float":
        return float(val)
    if family == "date":
        if isinstance(val, dt.datetime):
            return val.date()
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
    rel_tol: float = 1e-7,
    abs_tol: float = 1e-7,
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


def _compare_order_values(a: Any, b: Any, family: str, descending: bool) -> int:
    """Return -1 if a precedes b under the given direction, 0 if equal, +1 if violation."""
    if a is None and b is None:
        return 0
    if a is None:
        return 1  # default nulls_last
    if b is None:
        return -1
    if _values_equal(a, b, family):
        return 0
    lt = a < b
    if descending:
        return -1 if not lt else 1
    return -1 if lt else 1


def _row_multiset_equal(
    actual_rows: list[tuple[Any, ...]],
    expected_rows: list[tuple[Any, ...]],
    families: list[str],
    *,
    rel_tol: float = 1e-7,
    abs_tol: float = 1e-7,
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

    # Float-bearing group: exact non-float keys + close float values. A row can be close to several, so
    # taking the first of them can leave another without any. Look for a pairing of all rows, starting
    # from those with the same values.
    def close(a: int, e: int) -> bool:
        return all(
            _values_equal(a_val, e_val, fam, rel_tol=rel_tol, abs_tol=abs_tol)
            for a_val, e_val, fam in zip(actual_rows[a], expected_rows[e], families)
        )

    same = defaultdict(list)
    for e, e_row in enumerate(expected_rows):
        same[e_row].append(e)
    partner = {a: same[a_row].pop() for a, a_row in enumerate(actual_rows) if same.get(a_row)}
    holder = {e: a for a, e in partner.items()}
    for a, a_row in enumerate(actual_rows):
        if a in partner:
            continue
        free = next((e for e in range(len(expected_rows)) if e not in holder and close(a, e)), None)
        reached = {free: a}  # Expected rows, by the actual row that could take each of them.
        if free is None:
            # Every close row is taken. Let those that hold one move on, until one of them finds a free row.
            reached = {}
            movers = [a]
            for mover in movers:
                for e in range(len(expected_rows)):
                    if e not in reached and close(mover, e):
                        reached[e] = mover
                        if e not in holder:
                            free = e
                            break
                        movers.append(holder[e])
                if free is not None:
                    break
            else:
                return False, f"unmatched row {a_row!r}"
        while free is not None:
            mover = reached[free]
            holder[free] = mover
            partner[mover], free = free, partner.get(mover)
    return True, None


def compare_tables(
    actual: pa.Table,
    expected: pa.Table,
    spec: QuerySpec,
    *,
    rel_tol: float = 1e-7,
    abs_tol: float = 1e-7,
) -> ComparisonResult:
    if not isinstance(actual, pa.Table):
        return ComparisonResult(False, f"actual result must be pyarrow.Table, got {type(actual).__name__}")
    if not isinstance(expected, pa.Table):
        return ComparisonResult(False, f"expected result must be pyarrow.Table, got {type(expected).__name__}")

    if actual.num_columns != expected.num_columns:
        return ComparisonResult(
            False,
            f"column count mismatch: actual={actual.num_columns} ({actual.column_names}) "
            f"expected={expected.num_columns} ({expected.column_names})",
        )

    if actual.column_names != expected.column_names:
        return ComparisonResult(
            False,
            f"column names mismatch: actual={actual.column_names} expected={expected.column_names}",
        )

    families: list[str] = []
    for col_name in expected.column_names:
        e_type = expected.schema.field(col_name).type
        a_type = actual.schema.field(col_name).type
        # DuckDB exports HUGEINT (Q12 sum(case ...)) to Parquet as decimal(38, 0).
        e_fam = _type_family(e_type, allow_hugeint_as_int=True)
        a_fam = _type_family(a_type, allow_hugeint_as_int=(e_fam == "int"))
        if col_name in spec.float_columns:
            if e_fam != "float":
                return ComparisonResult(
                    False, f"spec marks {col_name} as float, but golden type is {e_type}"
                )
            if a_fam != "float":
                return ComparisonResult(
                    False, f"column {col_name}: expected float64, got {a_type}"
                )
        elif a_fam != e_fam:
            return ComparisonResult(
                False,
                f"column {col_name}: type family mismatch actual={a_type} ({a_fam}) "
                f"expected={e_type} ({e_fam})",
            )
        families.append(e_fam)

    if actual.num_rows != expected.num_rows:
        return ComparisonResult(
            False,
            f"row count mismatch: actual={actual.num_rows} expected={expected.num_rows}",
            rows=actual.num_rows,
        )

    if actual.num_rows == 0:
        return ComparisonResult(True, rows=0)

    a_cols = [
        [_canonicalize_value(v, fam) for v in actual.column(i).to_pylist()]
        for i, fam in enumerate(families)
    ]
    e_cols = [
        [_canonicalize_value(v, fam) for v in expected.column(i).to_pylist()]
        for i, fam in enumerate(families)
    ]
    a_rows = list(zip(*a_cols))
    e_rows = list(zip(*e_cols))

    if not spec.order_by:
        ok, err = _row_multiset_equal(a_rows, e_rows, families, rel_tol=rel_tol, abs_tol=abs_tol)
        return ComparisonResult(ok, err, rows=actual.num_rows)

    col_index = {name: idx for idx, name in enumerate(expected.column_names)}
    order_indices = [(col_index[name], desc, families[col_index[name]]) for name, desc in spec.order_by]

    # 1. Verify actual rows are monotonically ordered by spec.order_by.
    for row_idx in range(1, len(a_rows)):
        prev_row = a_rows[row_idx - 1]
        curr_row = a_rows[row_idx]
        for ci, desc, fam in order_indices:
            cmp = _compare_order_values(prev_row[ci], curr_row[ci], fam, desc)
            if cmp < 0:
                break
            if cmp > 0:
                return ComparisonResult(
                    False,
                    f"order violation at row {row_idx} on column {expected.column_names[ci]} "
                    f"(descending={desc}): prev={prev_row[ci]!r} curr={curr_row[ci]!r}",
                    rows=actual.num_rows,
                )

    # 2. Partition both actual and expected into consecutive tie groups on order_by keys.
    def partition(rows: list[tuple[Any, ...]]) -> list[tuple[tuple[Any, ...], list[tuple[Any, ...]]]]:
        groups: list[tuple[tuple[Any, ...], list[tuple[Any, ...]]]] = []
        for row in rows:
            key = tuple(row[ci] for ci, _, _ in order_indices)
            if groups and all(
                _values_equal(k1, k2, fam, rel_tol=rel_tol, abs_tol=abs_tol)
                for k1, k2, (_, _, fam) in zip(groups[-1][0], key, order_indices)
            ):
                groups[-1][1].append(row)
            else:
                groups.append((key, [row]))
        return groups

    a_groups = partition(a_rows)
    e_groups = partition(e_rows)
    if len(a_groups) != len(e_groups):
        return ComparisonResult(
            False,
            f"order key group count mismatch: actual={len(a_groups)} expected={len(e_groups)}",
            rows=actual.num_rows,
        )

    row_cursor = 0
    for g_idx, ((a_key, a_grp), (e_key, e_grp)) in enumerate(zip(a_groups, e_groups)):
        if not all(
            _values_equal(k1, k2, fam, rel_tol=rel_tol, abs_tol=abs_tol)
            for k1, k2, (_, _, fam) in zip(a_key, e_key, order_indices)
        ):
            return ComparisonResult(
                False,
                f"order key mismatch at row {row_cursor} (group {g_idx}): "
                f"actual_key={a_key!r} expected_key={e_key!r}",
                rows=actual.num_rows,
            )
        ok, err = _row_multiset_equal(a_grp, e_grp, families, rel_tol=rel_tol, abs_tol=abs_tol)
        if not ok:
            return ComparisonResult(
                False,
                f"row mismatch in order group {g_idx} starting at row {row_cursor}: {err}",
                rows=actual.num_rows,
            )
        row_cursor += len(a_grp)

    return ComparisonResult(True, rows=actual.num_rows)
