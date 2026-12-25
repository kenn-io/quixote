# SPDX-License-Identifier: MIT
"""GROUP BY where neighboring rows share their keys, as in a file sorted by them.

Such a run is looked up once. Its rows then go through the grouping together, but the result must be that of the
single rows, in their order.
"""

import math
import random
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

KEYS = {
    "integer and text": ["k", "s"],
    "text": ["s"],
    "date and float": ["d", "f"],
    "computed": ["k % 1000", "k % 7"],
}
AGGREGATES = {
    "count(*)": lambda rows: len(rows["n"]),
    "count(n)": lambda rows: len(present(rows["n"])),
    "sum(n)": lambda rows: sum(present(rows["n"])) if present(rows["n"]) else None,
    "sum(p)": lambda rows: sum(present(rows["p"])) if present(rows["p"]) else None,
    "min(n)": lambda rows: min(present(rows["n"]), default=None),
    "max(x)": lambda rows: max(present(rows["x"]), key=lambda x: (math.isnan(x), x), default=None),
    "min(x)": lambda rows: min(present(rows["x"]), key=lambda x: (math.isnan(x), x), default=None),
    "max(d)": lambda rows: max(present(rows["d"]), default=None),
    # The first and the last value by place, which must see the rows of a run in their order.
    "arg_min(x, o)": lambda rows: next(iter(present(rows["x"])), None),
    "arg_max(n, o)": lambda rows: next(iter(present(rows["n"][::-1])), None),
    "avg(x)": lambda rows: math.fsum(present(rows["x"])) / len(present(rows["x"])) if present(rows["x"]) else None,
}


def present(values):
    return [v for v in values if v is not None]


def same(a, b):
    if isinstance(a, float) and isinstance(b, float):
        return (math.isnan(a) and math.isnan(b)) or math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9)
    return a == b


def make_rows(run, count):
    """Rows whose groups come in runs of that length on average, with a stretch without runs in the middle."""
    r = random.Random(run)
    group, groups, stretch = [], 0, False
    while len(group) < count:
        group += [groups] * r.randint(1, 2 * run - 1)
        groups += 1
        if not stretch and len(group) > count // 2:  # It must not end the search for runs.
            group += [r.randrange(groups) for _ in range(500)]
            stretch = True
    group = group[:count]

    def some(value, share=0.05):
        return None if r.random() < share else value

    texts = {g: some(f"{g % 7919}" * (1 + g % 3)) for g in set(group)}
    floats = {g: some([0.0, -0.0, math.nan, g / 8][g % 4]) for g in set(group)}
    return {
        "k": group,
        "s": [texts[g] for g in group],
        "d": [date(2020, 1, 1) + timedelta(days=g % 5000) for g in group],
        "f": [floats[g] for g in group],
        "n": [some(r.randint(-1000, 1000)) for _ in group],
        "p": [some(Decimal(r.randint(-10**6, 10**6)).scaleb(-2)) for _ in group],
        "x": [some(r.choice([0.25, -1.5, 3.0, math.nan]) if r.random() < 0.1 else r.random()) for _ in group],
        "o": list(range(count)),
    }


def key_of(data, keys, i):
    def normal(v):  # Zero and minus zero are one group, and so are all NaNs.
        return ("nan" if math.isnan(v) else v + 0.0) if isinstance(v, float) else v

    values = {"k % 1000": lambda: data["k"][i] % 1000, "k % 7": lambda: data["k"][i] % 7}
    return tuple(normal(values[k]() if k in values else data[k][i]) for k in keys)


def check(data, keys, aggregates, session, **options):
    rows = defaultdict(lambda: defaultdict(list))
    for i in range(len(data["k"])):
        group = rows[key_of(data, keys, i)]
        for c in ("n", "p", "x", "d"):
            group[c].append(data[c][i])
    table = pa.table({**data, "n": pa.array(data["n"], pa.int32()), "p": pa.array(data["p"], pa.decimal128(12, 2))})
    listed = ", ".join([f"{k} AS k{i}" for i, k in enumerate(keys)] + [f"{a} AS a{i}" for i, a in enumerate(aggregates)])
    by = ", ".join(str(i + 1) for i in range(len(keys)))
    # In several batches, because one can go without a look for runs.
    session.register("t", pa.concat_tables([table.slice(at, 2_000) for at in range(0, len(table), 2_000)]))
    result = session.sql(f"SELECT {listed} FROM t GROUP BY {by}").collect(**options)
    columns = list(pa.table(result).to_pydict().values())
    got = {key_of({k: c for k, c in zip("abcd", columns)}, "abcd"[: len(keys)], i): i for i in range(len(columns[0]))}
    assert got.keys() == rows.keys() and len(got) == len(columns[0])
    for group, i in got.items():
        for column, name in zip(columns[len(keys) :], aggregates):
            assert same(column[i], AGGREGATES[name](rows[group])), (group, name)
    return result


@pytest.mark.parametrize("run", [4, 40], ids=lambda run: f"runs of {run}")
@pytest.mark.parametrize("keys", KEYS.values(), ids=KEYS.keys())
def test_runs_give_the_result_of_their_rows(run, keys):
    with make_runtime(cpu_threads=1, memory_limit="1 GiB") as runtime, qe.Session(runtime) as session:
        check(make_rows(run, 8_000), keys, list(AGGREGATES), session)


def test_runs_go_through_partitions_together():
    data = make_rows(4, 150_000)
    names = list(AGGREGATES)
    # With a limit this small, 16,384 groups of a thread start the partitions.
    with (
        make_runtime(cpu_threads=2, memory_limit="1 GiB") as runtime,
        qe.Session(runtime, query_memory_limit="120 MiB") as session,
    ):
        for chosen in (names[:5], names[5:10]):
            result = check(data, ["k", "s"], chosen, session, max_contexts=2, profile=True)
            assert "GroupBy.RadixBuild" in {span["name"] for span in result.profile.spans}
