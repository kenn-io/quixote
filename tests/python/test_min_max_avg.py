# SPDX-License-Identifier: MIT
"""MIN, MAX, AVG and the SUM of floating-point numbers against Python, for every type of number and time."""

import datetime as dt
import math
import random
import struct
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 3_000  # several of the blocks that the engine loads at once
NULLS, LATE = 3, 4  # a group that has only nulls, and one that starts in the last batch


def integers(bits, signed=True):
    least, greatest = (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1) if signed else (0, 2**bits - 1)
    edges = [least, least + 1, greatest - 1, greatest, greatest // 2 + 1, 0, 1]
    return lambda rng: rng.choice([rng.choice(edges), rng.randint(least, greatest), rng.randint(0, 9)])


def quarters(rng):
    # Their sums are exact in any order.
    return rng.choice([rng.randint(-4_000, 4_000) / 4, 0.0, -0.0])


def decimals(digits):
    return lambda rng: Decimal(rng.randint(-(10**digits) + 1, 10**digits - 1)).scaleb(-2)


DAY, NOON = dt.date(1970, 1, 1), dt.datetime(1970, 1, 1, 12)
TYPES = {
    **{f"int{b}": (getattr(pa, f"int{b}")(), integers(b)) for b in (8, 16, 32, 64)},
    **{f"uint{b}": (getattr(pa, f"uint{b}")(), integers(b, False)) for b in (8, 16, 32, 64)},
    "float32": (pa.float32(), quarters),
    "float64": (pa.float64(), quarters),
    "decimal32": (pa.decimal128(9, 2), decimals(9)),
    "decimal64": (pa.decimal128(18, 2), decimals(18)),
    "decimal128": (pa.decimal128(38, 2), decimals(37)),
    "date": (pa.date32(), lambda rng: DAY + dt.timedelta(days=rng.randint(-9_999, 9_999))),
    "time": (pa.time32("ms"), lambda rng: dt.time(rng.randint(0, 23), rng.randint(0, 59))),
    "timestamp": (pa.timestamp("us"), lambda rng: NOON + dt.timedelta(microseconds=rng.randint(-(10**15), 10**15))),
}
AVERAGES = [name for name in TYPES if name.startswith(("int", "uint", "float"))]


def column(name, rng):
    values = [TYPES[name][1](rng) for _ in range(ROWS)]
    groups = [rng.choice([0, 1, 2, NULLS] + [LATE] * (i >= ROWS * 3 // 4)) for i in range(ROWS)]
    valid = [g != NULLS and rng.random() < 0.8 for g in groups]
    data = pa.array(values, TYPES[name][0])
    # What is below a null stays in storage, where it must not count.
    hidden = pa.Array.from_buffers(data.type, ROWS, [pa.array(valid).buffers()[1], data.buffers()[1]])
    keep = [rng.random() < 0.6 for _ in range(ROWS)]
    table = pa.table({"g": groups, "v": hidden, "k": keep, "one": [True] * ROWS})
    return table, [(g, v if ok else None, k) for g, v, ok, k in zip(groups, values, valid, keep, strict=True)]


def check(name, rows, got, grouped):
    """Compares rows of (group, least, greatest, average, sum), without the last two for most types."""
    groups = {}
    for group, value, _ in rows:
        groups.setdefault(group if grouped else None, []).append(value)
    if not grouped:
        groups = groups or {None: []}
    assert sorted(row[0] for row in got) == sorted(groups) if grouped else len(got) == 1
    for group, *found in got:
        present = [v for v in groups[group] if v is not None]
        want = [min(present), max(present)] if present else [None, None]
        if name in AVERAGES:
            want.append(sum(present) / len(present) if present else None)
        if name.startswith("float"):
            want.append(sum(present) if present else None)
        assert found == want, group


@pytest.mark.parametrize("contexts", [1, 3])
@pytest.mark.parametrize(
    ("name", "source"), [(n, s) for n in TYPES for s in ("arrow", "parquet") if (n, s) != ("time", "parquet")]
)
def test_every_type(name, source, contexts, tmp_path):
    table, rows = column(name, random.Random(name))
    functions = "min({0}) AS a, max({0}) AS b" + (", avg({0}) AS c" if name in AVERAGES else "")
    functions += ", sum({0}) AS d" if name.startswith("float") else ""
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        if source == "arrow":
            session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=ROWS // 4)))
        else:
            # Decimals of up to 18 digits keep their four or eight bytes in a scan.
            pq.write_table(table, tmp_path / "t.parquet", row_group_size=ROWS // 4, store_decimal_as_integer=True)
            session.register("t", session.scan_parquet(str(tmp_path / "t.parquet")))
        for value in ("v", "CASE WHEN one THEN v END"):
            for where, kept in (("", rows), (" WHERE k", [r for r in rows if r[2]])):
                chosen = functions.format(value)
                out = pa.table(session.sql(f"SELECT g, {chosen} FROM t{where} GROUP BY g").collect())
                check(name, kept, [tuple(r.values()) for r in out.to_pylist()], True)
                out = pa.table(session.sql(f"SELECT {chosen} FROM t{where}").collect())
                check(name, kept, [(None, *r.values()) for r in out.to_pylist()], False)


CONSTANTS = [
    *((t, "7", 7) for t in ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT")),
    ("UBIGINT", "'18446744073709551615'", 2**64 - 1),
    ("REAL", "1.5", 1.5),
    ("DOUBLE", "1.5", 1.5),
    ("DECIMAL(9,2)", "1.25", Decimal("1.25")),
    ("DECIMAL(38,2)", "1.25", Decimal("1.25")),
    ("DATE", "'2024-02-29'", dt.date(2024, 2, 29)),
    ("TIMESTAMP", "'2024-02-29 01:02:03'", dt.datetime(2024, 2, 29, 1, 2, 3)),
]


@pytest.mark.parametrize("group", ["", " GROUP BY g"])
@pytest.mark.parametrize(("type_", "text", "value"), CONSTANTS)
def test_a_constant_and_a_typed_null(type_, text, value, group):
    functions = ["min", "max", *(["avg"] if isinstance(value, (int, float)) else [])]
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"g": [i % 3 for i in range(ROWS)]}))
        for constant, want in ((text, value), ("NULL", None)):
            chosen = ", ".join(f"{f}(CAST({constant} AS {type_})) AS {f}" for f in functions)
            out = pa.table(session.sql(f"SELECT {chosen} FROM t{group}").collect())
            row = {f: float(want) if f == "avg" and want else want for f in functions}
            assert out.to_pylist() == [row] * (3 if group else 1)


def bits(value):
    return None if value is None else "nan" if math.isnan(value) else struct.pack("<d", value)


@pytest.mark.parametrize("value", ["v", "CASE WHEN g >= 0 THEN v END"])
@pytest.mark.parametrize("type_", [pa.float32(), pa.float64()])
def test_nan_and_zeros(type_, value):
    nan, inf = math.nan, math.inf
    # NaN is greater than any number, and of two zeros the first one stays. The key goes to its least and greatest.
    groups = {
        0: ([nan, 1.0, -2.0], -2.0, nan),
        1: ([1.0, nan, -2.0, inf], -2.0, nan),
        2: ([nan, None, nan], nan, nan),
        3: ([-0.0, 0.0], -0.0, -0.0),
        4: ([0.0, -0.0], 0.0, 0.0),
        5: ([None, 3.0, -inf], -inf, 3.0),
        6: ([None, None], None, None),
    }
    keys = [g for g, (values, *_) in groups.items() for _ in values]
    data = pa.table({"g": keys, "v": pa.array([v for values, *_ in groups.values() for v in values], type_)})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", data)
        out = pa.table(session.sql(f"SELECT g, min({value}) AS a, max({value}) AS b FROM t GROUP BY g").collect())
        assert {r["g"]: (bits(r["a"]), bits(r["b"])) for r in out.to_pylist()} == {
            g: (bits(least), bits(greatest)) for g, (_, least, greatest) in groups.items()
        }
        for g, (_, least, greatest) in groups.items():
            out = pa.table(session.sql(f"SELECT min({value}) AS a, max({value}) AS b FROM t WHERE g = {g}").collect())
            assert [bits(v) for v in out.to_pylist()[0].values()] == [bits(least), bits(greatest)]


@pytest.mark.parametrize("group", ["", " GROUP BY g"])
def test_a_failing_row_fails_the_aggregate_unless_a_filter_drops_it(group):
    data = pa.table({"g": [i % 3 for i in range(ROWS)], "x": range(ROWS)})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", data)
        with pytest.raises(ValueError, match="division by zero"):
            session.sql(f"SELECT max(100 % (x - 1700)) AS a FROM t{group}").collect()
        out = pa.table(session.sql(f"SELECT max(100 % (x - 1700)) AS a FROM t WHERE x <> 1700{group}").collect())
        assert out["a"].to_pylist() == [100] * (3 if group else 1)
