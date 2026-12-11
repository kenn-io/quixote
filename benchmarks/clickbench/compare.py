"""Result comparison for ClickBench 43-query validation against DuckDB goldens."""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
import datetime as dt
from decimal import Decimal
import math
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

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


def _is_submultiset(
    actual_rows: list[tuple[Any, ...]],
    reference_rows: list[tuple[Any, ...]],
    families: list[str],
    *,
    rel_tol: float,
    abs_tol: float,
) -> tuple[bool, str | None]:
    if len(actual_rows) > len(reference_rows):
        return (
            False,
            f"boundary group has more rows than reference: actual={len(actual_rows)} ref={len(reference_rows)}",
        )
    if "float" not in families:
        ac = Counter(actual_rows)
        rc = Counter(reference_rows)
        excess = ac - rc
        if not excess:
            return True, None
        bad = next(iter(excess.elements()))
        return False, f"illegal or over-represented boundary row {bad!r} (count={ac[bad]} > ref={rc[bad]})"
    used = [False] * len(reference_rows)
    for a_row in actual_rows:
        matched = False
        for j, r_row in enumerate(reference_rows):
            if used[j]:
                continue
            if all(
                _values_equal(a_val, r_val, fam, rel_tol=rel_tol, abs_tol=abs_tol)
                for a_val, r_val, fam in zip(a_row, r_row, families)
            ):
                used[j] = True
                matched = True
                break
        if not matched:
            return False, f"illegal boundary row {a_row!r}"
    return True, None


def _key_tuple(row: tuple[Any, ...], order_by: tuple[tuple[int, bool], ...]) -> tuple[Any, ...]:
    return tuple(row[idx] for idx, _ in order_by)


def _keys_equal(
    k1: tuple[Any, ...],
    k2: tuple[Any, ...],
    order_by: tuple[tuple[int, bool], ...],
    families: list[str],
    *,
    rel_tol: float = 1e-5,
    abs_tol: float = 1e-5,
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


def _iter_reference_batches(
    reference: pa.Table | None,
    reference_path: Path | None,
    *,
    batch_size: int = 65536,
) -> Iterable[pa.RecordBatch]:
    if reference is not None:
        yield from reference.to_batches(max_chunksize=batch_size)
    elif reference_path is not None:
        pf = pq.ParquetFile(reference_path)
        yield from pf.iter_batches(batch_size=batch_size)


def _filter_batch_for_targets(
    batch: pa.RecordBatch,
    target_rows: list[tuple[Any, ...]],
    families: list[str],
) -> pa.RecordBatch:
    """Narrow a reference RecordBatch in C++ before converting surviving rows to Python."""
    mask: pa.Array | None = None
    for col_idx, fam in enumerate(families):
        if fam in ("float", "decimal"):
            continue
        col = batch.column(col_idx)
        vals = {row[col_idx] for row in target_rows}
        has_null = None in vals
        non_null = [v for v in vals if v is not None]
        col_mask: pa.Array | None = None
        if non_null:
            try:
                value_set = pa.array(non_null, type=col.type)
                col_mask = pc.is_in(col, value_set=value_set)
            except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError, ValueError):
                continue
        if has_null:
            null_mask = pc.is_null(col)
            col_mask = null_mask if col_mask is None else pc.or_kleene(col_mask, null_mask)
        if col_mask is None:
            continue
        mask = col_mask if mask is None else pc.and_kleene(mask, col_mask)
    if mask is None:
        return batch
    return batch.filter(pc.fill_null(mask, False))


def _validate_split_boundaries_batched(
    target_rows: list[tuple[Any, ...]],
    families: list[str],
    batches: Iterable[pa.RecordBatch],
    *,
    rel_tol: float,
    abs_tol: float,
) -> tuple[bool, str | None]:
    """Validate that returned split-boundary rows are a sub-multiset of streamed reference batches."""
    if not target_rows:
        return True, None
    if "float" not in families:
        needed = Counter(target_rows)
        found: Counter[tuple[Any, ...]] = Counter()
        remaining = len(target_rows)
        for batch in batches:
            if batch.num_rows == 0:
                continue
            narrowed = _filter_batch_for_targets(batch, target_rows, families)
            if narrowed.num_rows == 0:
                continue
            for row in _rows_from_table(pa.Table.from_batches([narrowed]), families):
                want = needed.get(row, 0)
                if want and found[row] < want:
                    found[row] += 1
                    remaining -= 1
                    if remaining == 0:
                        return True, None
        for row, want in needed.items():
            if found[row] < want:
                return (
                    False,
                    f"illegal or over-represented boundary row {row!r} (count={want} > ref={found[row]})",
                )
        return True, None

    matched = [False] * len(target_rows)
    remaining = len(target_rows)
    for batch in batches:
        if batch.num_rows == 0:
            continue
        narrowed = _filter_batch_for_targets(batch, target_rows, families)
        if narrowed.num_rows == 0:
            continue
        for ref_row in _rows_from_table(pa.Table.from_batches([narrowed]), families):
            for i, a_row in enumerate(target_rows):
                if matched[i]:
                    continue
                if all(
                    _values_equal(a_val, r_val, fam, rel_tol=rel_tol, abs_tol=abs_tol)
                    for a_val, r_val, fam in zip(a_row, ref_row, families)
                ):
                    matched[i] = True
                    remaining -= 1
                    if remaining == 0:
                        return True, None
                    break
    bad = next(target_rows[i] for i, ok in enumerate(matched) if not ok)
    return False, f"illegal or over-represented boundary row {bad!r}"


def _validate_unprojected_order_batched(
    actual_rows: list[tuple[Any, ...]],
    batches: Iterable[pa.RecordBatch],
) -> ComparisonResult:
    """Validate Q24 EventTime groups in ascending order using bounded per-group memory."""
    total = len(actual_rows)
    pos = 0
    cur_ts: Any = None
    has_group = False
    cur_counts: Counter[str] = Counter()
    cur_size = 0
    ref_families: list[str] | None = None

    # Track only returned phrases once a group could exceed the remaining window.
    tail_needed: Counter[str] | None = None
    tail_found: Counter[str] = Counter()

    def _finish_group() -> ComparisonResult | None:
        nonlocal pos, tail_needed, tail_found
        rem = total - pos
        if rem == 0:
            return None
        if tail_needed is not None or cur_size > rem:
            actual_tail = Counter(r[0] for r in actual_rows[pos:])
            if tail_needed is not None:
                for phrase, want in actual_tail.items():
                    if tail_found[phrase] < want:
                        return ComparisonResult(
                            False,
                            f"boundary EventTime group {cur_ts!r} mismatch: "
                            f"phrase={phrase!r} count={want} > ref={tail_found[phrase]}",
                        )
            else:
                excess = actual_tail - cur_counts
                if excess:
                    bad = next(iter(excess.elements()))
                    return ComparisonResult(
                        False,
                        f"boundary EventTime group {cur_ts!r} mismatch: "
                        f"phrase={bad!r} count={actual_tail[bad]} > ref={cur_counts[bad]}",
                    )
            pos = total
            return None
        actual_counts = Counter(r[0] for r in actual_rows[pos : pos + cur_size])
        if actual_counts != cur_counts:
            extra = next(iter((actual_counts - cur_counts).elements()), None)
            missing = next(iter((cur_counts - actual_counts).elements()), None)
            return ComparisonResult(
                False,
                f"EventTime group {cur_ts!r} mismatch at offset {pos}: "
                f"missing={missing!r} extra={extra!r}",
            )
        pos += cur_size
        return None

    for batch in batches:
        if batch.num_columns != 2:
            return ComparisonResult(
                False, f"invalid unprojected reference column count: {batch.num_columns}"
            )
        if ref_families is None:
            ref_families = [_type_family(batch.schema.field(i).type) for i in range(2)]
        if batch.num_rows == 0:
            continue
        ts_col = [_canonicalize_value(v, ref_families[0]) for v in batch.column(0).to_pylist()]
        ph_col = [_canonicalize_value(v, ref_families[1]) for v in batch.column(1).to_pylist()]
        for ts, phrase in zip(ts_col, ph_col):
            if pos == total:
                return ComparisonResult(True, rows=total)
            if not has_group:
                cur_ts = ts
                has_group = True
            elif ts != cur_ts:
                err = _finish_group()
                if err is not None:
                    return err
                if pos == total:
                    return ComparisonResult(True, rows=total)
                cur_ts = ts
                cur_counts.clear()
                cur_size = 0
                tail_needed = None
                tail_found.clear()
            rem = total - pos
            if tail_needed is None:
                cur_counts[phrase] += 1
                cur_size += 1
                if cur_size > rem:
                    # Switch to bounded tracking of only the remaining returned phrases.
                    tail_needed = Counter(r[0] for r in actual_rows[pos:])
                    tail_found = Counter({p: min(cur_counts[p], want) for p, want in tail_needed.items()})
                    cur_counts.clear()
            else:
                want = tail_needed.get(phrase, 0)
                if want and tail_found[phrase] < want:
                    tail_found[phrase] += 1

    if has_group and pos < total:
        err = _finish_group()
        if err is not None:
            return err
    if pos != total:
        return ComparisonResult(False, f"reference covered {pos} rows, expected {total}")
    return ComparisonResult(True, rows=total)


def compare_tables(
    actual: pa.Table,
    expected: pa.Table,
    spec: ClickBenchQuerySpec,
    *,
    rel_tol: float = 1e-5,
    abs_tol: float = 1e-5,
    reference: pa.Table | None = None,
    reference_path: Path | None = None,
    boundary_splits: tuple[bool, bool] | None = None,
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
    # Ties on EventTime may reorder phrases within an equal-EventTime group, but
    # distinct EventTime groups must appear in ascending order with exact
    # membership and duplicate counts.
    if spec.order_by_unprojected:
        for r_idx, row in enumerate(actual_rows):
            if not row[0]:
                return ComparisonResult(False, f"empty SearchPhrase at row {r_idx}")
        if reference is not None or reference_path is not None:
            return _validate_unprojected_order_batched(
                actual_rows, _iter_reference_batches(reference, reference_path)
            )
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

    if boundary_splits is not None:
        first_split, last_split = boundary_splits
    else:
        first_split = spec.offset > 0
        last_split = spec.limit is not None and actual.num_rows == spec.limit

    # When neither boundary splits a tie group (including LIMIT returning fewer
    # rows than the limit, or unique keys like Q42), compare complete rows.
    if not first_split and not last_split:
        ok, err = _multiset_equal(actual_rows, expected_rows, families, rel_tol=rel_tol, abs_tol=abs_tol)
        return ComparisonResult(ok, err, rows=actual.num_rows)

    first_key = _key_tuple(expected_rows[0], spec.order_by)
    last_key = _key_tuple(expected_rows[-1], spec.order_by)
    split_keys: list[tuple[Any, ...]] = []
    if first_split:
        split_keys.append(first_key)
    if last_split and (
        not first_split
        or not _keys_equal(first_key, last_key, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
    ):
        split_keys.append(last_key)

    def _is_split_row(row: tuple[Any, ...]) -> bool:
        rk = _key_tuple(row, spec.order_by)
        return any(
            _keys_equal(rk, sk, spec.order_by, families, rel_tol=rel_tol, abs_tol=abs_tol)
            for sk in split_keys
        )

    a_strict = [r for r in actual_rows if not _is_split_row(r)]
    e_strict = [r for r in expected_rows if not _is_split_row(r)]
    ok, err = _multiset_equal(a_strict, e_strict, families, rel_tol=rel_tol, abs_tol=abs_tol)
    if not ok:
        return ComparisonResult(False, err, rows=actual.num_rows)

    if reference is not None or reference_path is not None:
        a_split = [r for r in actual_rows if _is_split_row(r)]
        ok, err = _validate_split_boundaries_batched(
            a_split,
            families,
            _iter_reference_batches(reference, reference_path),
            rel_tol=rel_tol,
            abs_tol=abs_tol,
        )
        if not ok:
            return ComparisonResult(False, err, rows=actual.num_rows)

    return ComparisonResult(True, rows=actual.num_rows)
