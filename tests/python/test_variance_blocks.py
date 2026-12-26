"""Variances and correlations are computed in blocks of 256 rows. Compared with exact sums in Python."""

import math
import random
from fractions import Fraction

import pyarrow as pa
import pytest
import quixote as qe

FUNCTIONS = ["var_pop", "var_samp", "stddev_samp", "covar_pop", "covar_samp", "corr", "regr_slope"]


def expected(name, pairs):
    """The statistic of (y, x), where the variances read only y. Nothing for too few rows."""
    alone = name.startswith(("var", "stddev"))
    pairs = [(Fraction(y), Fraction(0 if alone else x)) for y, x in pairs if y is not None and (alone or x is not None)]
    count = len(pairs)
    if not count or (name.endswith("samp") and count < 2):
        return None
    mean_y, mean_x = (sum(p[k] for p in pairs) / count for k in (0, 1))
    yy = sum((y - mean_y) ** 2 for y, _ in pairs)
    xx = sum((x - mean_x) ** 2 for _, x in pairs)
    yx = sum((y - mean_y) * (x - mean_x) for y, x in pairs)
    if name == "corr":
        return float(yx) / math.sqrt(yy * xx) if yy * xx else math.nan
    if name == "regr_slope":
        return float(yx / xx) if xx else math.nan
    total = (yx if name.startswith("covar") else yy) / (count - 1 if name.endswith("samp") else count)
    return math.sqrt(total) if name.startswith("stddev") else float(total)


def same(got, want):
    if want is None or got is None:
        return got is want
    return math.isnan(got) if math.isnan(want) else math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9)


def table(rows, groups, empty=0):
    """The first `empty` rows have no value."""
    rng = random.Random(rows * 31 + groups)
    y = [None if i < empty or rng.random() < 0.1 else rng.randrange(-(10**6), 10**6) for i in range(rows)]
    x = [None if rng.random() < 0.1 else rng.randrange(-400, 500) / 8 for _ in range(rows)]
    return pa.table({"g": [rng.randrange(groups) for _ in range(rows)], "y": pa.array(y, pa.int64()), "x": pa.array(x, pa.float64())})


VALUES = ", ".join(f"{f}({'y' if f.startswith(('var', 'stddev')) else 'y, x'}) AS {f}" for f in FUNCTIONS)


# Around the ends of blocks, with a first block without a value, and with so many groups that their states are fetched ahead.
@pytest.mark.parametrize("rows, groups, empty", [(1, 1, 0), (2, 1, 0), (255, 1, 0), (256, 1, 0), (257, 1, 1), (900, 1, 300), (900, 3, 300), (9000, 5000, 0)])
@pytest.mark.parametrize("condition", ["true", "x > 20"])
def test_statistics_of_blocks(rows, groups, empty, condition):
    data = table(rows, groups, empty)
    kept = [row for row in data.to_pylist() if condition == "true" or (row["x"] is not None and row["x"] > 20)]
    with qe.Session() as session:
        session.register("t", data)
        all_rows = pa.table(session.sql(f"SELECT {VALUES} FROM t WHERE {condition}").collect()).to_pylist()[0]
        by_group = pa.table(session.sql(f"SELECT g, {VALUES} FROM t WHERE {condition} GROUP BY g").collect()).to_pylist()
    for name in FUNCTIONS:
        assert same(all_rows[name], expected(name, [(row["y"], row["x"]) for row in kept])), name
    assert len(by_group) == len({row["g"] for row in kept})
    pairs = {}
    for row in kept:
        pairs.setdefault(row["g"], []).append((row["y"], row["x"]))
    for got in by_group:
        for name in FUNCTIONS:
            assert same(got[name], expected(name, pairs[got["g"]])), (name, got["g"])


@pytest.mark.parametrize("position", [0, 5, 299])
def test_an_infinite_value_leaves_no_variance(position):
    values = [float(i % 7) for i in range(300)]
    values[position] = math.inf
    with qe.Session() as session:
        session.register("t", pa.table({"g": [1] * 300, "v": values, "w": [1.0 * i for i in range(300)]}))
        for keys in ("", "GROUP BY g"):
            row = pa.table(session.sql(f"SELECT var_pop(v) AS a, corr(v, w) AS b, corr(w, v) AS c FROM t {keys}").collect()).to_pylist()[0]
            assert all(math.isnan(value) for value in row.values())
