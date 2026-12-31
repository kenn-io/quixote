# SPDX-License-Identifier: MIT
"""A length of time and its number of ticks are one column for the engine, and their aggregates round and are typed in another way. So
those of both in one query have to give what each of them gives alone."""
import itertools

import pytest

import quixote as qe
from quixote import col

pa = pytest.importorskip("pyarrow")

AGGREGATES = [*(f"{name}({distinct}{{}})" for name in ("sum", "avg", "count") for distinct in ("", "DISTINCT ")), "min({})", "max({})", "median({})", "quantile_cont({}, 0.3)", "quantile_disc({}, 0.3)",
              "first({} ORDER BY n)", "arg_max({}, n)", "list({} ORDER BY n)", "any_value({})", "avg({}) FILTER (WHERE n > 3)", "avg(DISTINCT {}) FILTER (WHERE n > 3)", "avg({} + {})", "max({}) - min({})"]
# With the keys that stand before the aggregates.
GROUPINGS = {"": "", " GROUP BY g": "g, ", " GROUP BY ROLLUP (g, h)": "g, h, ", " GROUP BY GROUPING SETS ((g), (h), ())": "g, h, ", " GROUP BY g HAVING count(*) > 1": "g, "}
WINDOWS = ["OVER ()", "OVER (PARTITION BY g)", "OVER (ORDER BY n)", "OVER (ORDER BY n ROWS 2 PRECEDING)", "OVER (PARTITION BY g ORDER BY n ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"]
FUNCTIONS = [*(f"{name}({distinct}{{}})" for name in ("sum", "avg", "count") for distinct in ("", "DISTINCT ")), "min({})", "max({})", "median({})", "lag({})", "first_value({})"]


@pytest.fixture(scope="module")
def alone():
    """Runs the parts of a SELECT, and remembers what each gives alone."""
    known = {}
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        table = pa.table({"n": range(24), "g": [n % 2 for n in range(24)], "h": [n % 3 for n in range(24)], "k": [n % 5 for n in range(24)], "x": pa.array([1, 2, 2, None, 7, -4, 11, 5] * 3, pa.duration("s"))})
        session.register("t", session.from_arrow(table).select("n", "g", "h", "k", "x", col("x").cast(qe.Type.int64).alias("i")))

        def run(parts, grouping, keys):
            order = "".join(f"{', ' if key else ' ORDER BY '}{key + 1} NULLS FIRST" for key in range(keys.count(",")))
            result = pa.table(session.sql(f"SELECT {keys}{', '.join(f'{part} AS a{i}' for i, part in enumerate(parts))} FROM t{grouping}{order}").collect())
            return [(column.type, column.cast(pa.int64()).to_pylist() if pa.types.is_duration(column.type) else column.to_pylist()) for column in result.columns[keys.count(","):]]

        def check(parts, grouping="", keys=""):
            for part in parts:
                if (part, grouping) not in known:
                    known[part, grouping] = run([part], grouping, keys)[0]
            assert run(parts, grouping, keys) == [known[part, grouping] for part in parts], (parts, grouping)

        yield check


@pytest.mark.parametrize("aggregate", AGGREGATES)
def test_aggregates(alone, aggregate):
    length, number = aggregate.replace("{}", "x"), aggregate.replace("{}", "i")
    others = ["count(DISTINCT k)", "avg(DISTINCT x)", "avg(DISTINCT i)", "sum(i)"]
    for grouping, keys in GROUPINGS.items():
        for parts in ([length, number], [number, length], *([other, length, number] for other in others), *([number, length, other] for other in others)):
            alone(parts, grouping, keys)


def test_windows(alone):
    for function, window in itertools.product(FUNCTIONS, WINDOWS):
        length, number = (f"{function.replace('{}', name)} {window}" for name in "xi")
        for parts in ([length, number], [number, length]):
            alone(parts, "", "n, ")
