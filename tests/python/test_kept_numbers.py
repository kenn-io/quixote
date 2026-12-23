"""arg_min, arg_max, and first and last with an order, for numbers. Compared with a scan of the rows in Python."""
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
import math
import random

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

NAN, INF = float("nan"), float("inf")
INTS = {pa.int8(): 8, pa.int16(): 16, pa.int32(): 32, pa.int64(): 64, pa.uint8(): 8, pa.uint16(): 16, pa.uint32(): 32, pa.uint64(): 64}
DOMAINS = {
    **{t: [0, 1, 2, 3, 100, 2 ** bits - 1, 2 ** (bits - 1)] if pa.types.is_unsigned_integer(t) else
          [0, 1, -1, 2, 100, 2 ** (bits - 1) - 1, -(2 ** (bits - 1))] for t, bits in INTS.items()},
    pa.float32(): [0.0, -0.0, 1.5, -1.5, INF, -INF, NAN, -NAN, 2.0 ** 100],
    pa.float64(): [0.0, -0.0, 1.5, -1.5, INF, -INF, NAN, -NAN, 1e-300, -1e300],
    pa.bool_(): [True, False],
    pa.date32(): [date(1970, 1, 1), date(1969, 12, 31), date(2024, 2, 29), date(1, 1, 1), date(9999, 12, 31)],
    pa.timestamp("us"): [datetime(1970, 1, 1), datetime(1969, 12, 31, 23, 59), datetime(2024, 2, 29, 1, 2, 3, 4), datetime(1, 1, 1)],
    pa.decimal128(12, 2): [Decimal("0.00"), Decimal("-0.01"), Decimal("9999999999.99"), Decimal("-9999999999.99"), Decimal("1.10")],
    # These are wider than 64 bits. As a key they keep the way of strings.
    pa.decimal128(38, 0): [Decimal(0), Decimal(10 ** 38 - 1), Decimal(1 - 10 ** 38), Decimal(2 ** 64), Decimal(-5)],
}
TYPES = list(DOMAINS)
ROWS = 1200


def column(random_, kind):
    """Mostly from a few values, so that keys tie, with some nulls."""
    values = [None if random_.random() < 0.15 else random_.choice(DOMAINS[kind]) for _ in range(ROWS)]
    return pa.array(values, kind)


def rank(value):
    """Python orders these like SQL, apart from NaN, which comes last."""
    return (1, 0) if isinstance(value, float) and math.isnan(value) else (0, value)


def same(a, b):
    return a == b or (isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b))


def allowed(rows, call, descending, nulls_first):
    """The values of all rows that may be kept: those whose key comes first."""
    if call.startswith("arg"):
        rows = [r for r in rows if r[0] is not None and r[1] is not None]
    elif call == "any_value":
        rows = [r for r in rows if r[0] is not None]
    if not rows:
        return [None]
    nulls = [v for v, k in rows if k is None]
    keys = [k for _, k in rows if k is not None]
    if nulls and (nulls_first or not keys):
        return nulls
    best = (max if descending else min)(rank(k) for k in keys)
    return [v for v, k in rows if k is not None and rank(k) == best]


@pytest.fixture(scope="module")
def runtimes(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("spill"))
    with make_runtime(cpu_threads=1, spill_directory=path) as one, make_runtime(cpu_threads=4, spill_directory=path) as four:
        yield {1: one, 4: four}


CALLS = [  # kind, SQL, whether the key descends and whether nulls come first
    ("arg_min", "arg_min({v}, k)", False, False), ("arg_max", "arg_max({v}, k)", True, False),
    ("first", "first({v} ORDER BY k NULLS FIRST)", False, True), ("first", "first({v} ORDER BY k NULLS LAST)", False, False),
    ("first", "first({v} ORDER BY k DESC NULLS FIRST)", True, True), ("first", "first({v} ORDER BY k DESC NULLS LAST)", True, False),
    ("last", "last({v} ORDER BY k NULLS LAST)", True, True), ("any_value", "any_value({v} ORDER BY k DESC NULLS LAST)", True, False),
]


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("key", TYPES, ids=str)
def test_kept_numbers_of_every_type(runtimes, key, threads):
    seeded = random.Random(f"{key} {threads}")
    values = seeded.sample(TYPES, 4) + [key]
    table = pa.table({"i": range(ROWS), "g": [seeded.randrange(250) for _ in range(ROWS)],
                      "c": [seeded.choice([True, True, True, False, None]) for _ in range(ROWS)],
                      "k": column(seeded, key), **{f"v{i}": column(seeded, t) for i, t in enumerate(values)}})
    # The batches are slices, and the first one does not start at the first row.
    table = pa.Table.from_batches(table.slice(5).to_batches(max_chunksize=150))
    calls = []
    for i in range(len(values)):
        for kind, sql, descending, nulls_first in CALLS:
            filtered = seeded.random() < 0.3
            sql = sql.format(v=f"v{i}") + (" FILTER (WHERE c)" if filtered else "")
            calls.append((kind, f"{sql} AS a{len(calls)}", f"v{i}", filtered, descending, nulls_first))
    columns = {name: table[name].to_pylist() for name in table.column_names}
    select = ", ".join(sql for _, sql, *_ in calls)
    with qe.Session(runtimes[threads]) as session:
        session.register("t", table)
        for query, group in ((f"SELECT {select} FROM t", lambda i, g: 0), (f"SELECT {select} FROM t WHERE i % 3 <> 1", lambda i, g: 0 if i % 3 != 1 else None),
                             (f"SELECT g % 3 AS g, {select} FROM t GROUP BY 1", lambda i, g: g % 3), (f"SELECT g, {select} FROM t GROUP BY g", lambda i, g: g),
                             (f"SELECT g, {select} FROM t WHERE i % 3 <> 1 GROUP BY g", lambda i, g: g if i % 3 != 1 else None)):
            got = pa.table(session.sql(query).collect())
            rows = defaultdict(list)
            for row, (i, g) in enumerate(zip(columns["i"], columns["g"])):
                if group(i, g) is not None:
                    rows[group(i, g)].append(row)
            groups = got["g"].to_pylist() if "g" in got.column_names else [0]
            assert sorted(groups) == sorted(rows)
            for a, (kind, sql, name, filtered, descending, nulls_first) in enumerate(calls):
                assert got.schema.field(f"a{a}").type == table.schema.field(name).type
                for g, value in zip(groups, got[f"a{a}"].to_pylist()):
                    pairs = [(columns[name][r], columns["k"][r]) for r in rows[g] if columns["c"][r] or not filtered]
                    assert any(same(value, v) for v in allowed(pairs, kind, descending, nulls_first)), (sql, query[-30:], g, value)


# No key occurs twice in a group, so there is one right row.
LARGE_KEYS = {
    "int64": lambda i: i * 104_729 % 1_000_003 - 500_000, "uint64": lambda i: 2 ** 63 - 500_000 + i * 104_729 % 1_000_003,
    "double": lambda i: (i * 104_729 % 1_000_003 - 500_000) / 7, "decimal": lambda i: Decimal(i * 104_729 % 1_000_003 - 500_000) / 100,
}


@pytest.mark.parametrize("limit", ["64 MiB", "1 MiB"])
@pytest.mark.parametrize("kind", LARGE_KEYS)
def test_partial_groups_of_kept_numbers(runtimes, kind, limit):
    """Rows of a group are far apart, so several threads and spilled runs each have a part of it."""
    before = runtimes[4].stats()["total_spilled_bytes"]
    n = 21_000
    types = {"uint64": pa.uint64(), "decimal": pa.decimal128(12, 2)}
    keys = [None if i % 11 == 0 else LARGE_KEYS[kind](i) for i in range(n)]
    table = pa.table({"g": [i * 7919 % 7_001 for i in range(n)], "k": pa.array(keys, types.get(kind)),
                      "v": [None if i % 3 == 0 else i - 10_000 for i in range(n)],
                      "w": pa.array([Decimal(i - 10_000) * 10 ** 25 for i in range(n)], pa.decimal128(38, 0))})
    table = pa.Table.from_batches(table.to_batches(max_chunksize=700))
    with qe.Session(runtimes[4]) as session:
        query = """SELECT g, arg_min(v, k) AS a, arg_max(v, k) AS b, first(v ORDER BY k NULLS LAST) AS c, last(v ORDER BY k NULLS FIRST) AS d,
                   arg_max(w, k) AS e, count(DISTINCT v) AS f FROM t GROUP BY g"""
        with session.sql(query, tables={"t": table}).stream(memory_limit=limit) as stream:
            got = pa.Table.from_batches([pa.record_batch(batch) for batch in stream]).to_pylist()
    assert limit != "1 MiB" or runtimes[4].stats()["total_spilled_bytes"] > before
    rows = defaultdict(list)
    for g, k, v, w in zip(*(table[name].to_pylist() for name in "gkvw")):
        rows[g].append((k is None, k or 0, v, w))
    assert len(got) == len(rows)
    for row in got:
        kept = sorted(rows[row["g"]], key=lambda r: r[:2])
        keyed = [r for r in kept if not r[0]]
        known = [r[2] for r in keyed if r[2] is not None] or [None]
        # The last row with NULLS FIRST is one with a key, if there is any.
        last = (keyed or kept[:1])[-1][2]
        want = (known[0], known[-1], kept[0][2], last, keyed[-1][3] if keyed else None, len({r[2] for r in kept} - {None}))
        assert tuple(row[name] for name in "abcdef") == want, row["g"]


def test_equal_kept_numbers_and_the_groups_they_order(runtimes):
    table = pa.table({"g": [1, 1, 2, 3], "v": [1, 2, 3, 0], "k": [5, 4, None, 1]})
    with qe.Session(runtimes[1]) as session:
        # The second and third are the first one in other words, and so are the last two.
        query = """SELECT g, arg_min(v, k) AS a, min_by(v, k) AS b, arg_min(v, k) + 1 AS c, arg_max(v, k) AS d,
                   first(v ORDER BY k DESC NULLS FIRST) AS e, last(v ORDER BY k NULLS LAST) AS f FROM t GROUP BY g ORDER BY g"""
        # The row without a key comes first for first(), and does not count for arg_min.
        assert [tuple(row.values()) for row in pa.table(session.sql(query, tables={"t": table}).collect()).to_pylist()] == [
            (1, 2, 2, 3, 1, 1, 1), (2, None, None, None, None, 3, 3), (3, 0, 0, 1, 0, 0, 0)]
        query = "SELECT g FROM t GROUP BY g HAVING count(*) > 0 ORDER BY arg_min(v, k) DESC NULLS LAST LIMIT 2"
        assert pa.table(session.sql(query, tables={"t": table}).collect())["g"].to_pylist() == [1, 3]
