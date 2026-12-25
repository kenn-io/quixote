"""Decimals with more digits than their type allows.

A column from Arrow is taken as it is, so a DECIMAL(12, 2) can hold any 128-bit number. The engine keeps such a
decimal in 64 bits in many places. Every answer must be the exact one or an error, whatever plan the query takes.
"""
from collections import Counter, defaultdict
from decimal import Decimal
from fractions import Fraction
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import declare_precision
from runtime_factory import make_runtime

TYPE = pa.decimal128(12, 2)
TOO_LARGE = re.escape("a value has more digits than its type decimal128(12, 2) allows")
ROWS, GROUPS = 60_000, 20_000


def raw(numbers, kind=TYPE):
    """A decimal column with these unscaled numbers, which nobody checks. Below a NULL there is a large one."""
    valid = pa.array([n is not None for n in numbers]).buffers()[1] if None in numbers else None
    words = b"".join((2**64 + 5 if n is None else n).to_bytes(16, "little", signed=True) for n in numbers)
    return pa.Array.from_buffers(kind, len(numbers), [valid, pa.py_buffer(words)])


def number(value):
    return None if value is None else int(value.scaleb(2))


def quantile(values, which):
    return sorted(values)[max(0, -(-len(values) * which // 100) - 1)]


def middle(values):
    """Between two values the engine rounds toward zero."""
    ordered, half = sorted(values), len(values) // 2
    return ordered[half] if len(values) % 2 else int(Fraction(ordered[half - 1] + ordered[half], 2))


# For each group its rows as (i, d) in the order of i, without nulls. `one` is the same for all rows, `g` has many values.
AGGREGATES = {
    "sum(d)": lambda rows: sum(d for _, d in rows),
    "min(d)": lambda rows: min(d for _, d in rows),
    "max(d)": lambda rows: max(d for _, d in rows),
    "avg(d)": lambda rows: pytest.approx(sum(d for _, d in rows) / len(rows) / 100),
    "count(DISTINCT d)": lambda rows: len({d for _, d in rows}),
    "sum(DISTINCT d)": lambda rows: sum({d for _, d in rows}),
    "median(d)": lambda rows: middle([d for _, d in rows]),
    "quantile_disc(d, 0.9)": lambda rows: quantile([d for _, d in rows], 90),
    "arg_max(i, d)": lambda rows: max(rows, key=lambda r: r[1])[0],
    "arg_min(i, d)": lambda rows: min(rows, key=lambda r: r[1])[0],
    "arg_min(d, i)": lambda rows: rows[0][1],
    "first(d ORDER BY i, g) FILTER (WHERE d IS NOT NULL)": lambda rows: rows[0][1],
    "string_agg(CAST(i AS VARCHAR), ' ' ORDER BY d) FILTER (WHERE d IS NOT NULL)": lambda rows: " ".join(str(i) for i, _ in sorted(rows, key=lambda r: r[1])),
    "first(i ORDER BY d DESC, i) FILTER (WHERE d IS NOT NULL)": lambda rows: max(rows, key=lambda r: (r[1], -r[0]))[0],
}
WINDOWS = {
    "sum(d) OVER (PARTITION BY {})": AGGREGATES["sum(d)"],
    "max(d) OVER (PARTITION BY {} ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)": AGGREGATES["max(d)"],
    "first_value(d) OVER (PARTITION BY {} ORDER BY d IS NULL, i)": AGGREGATES["arg_min(d, i)"],
    "count(DISTINCT d) OVER (PARTITION BY {})": AGGREGATES["count(DISTINCT d)"],
}


@pytest.fixture(scope="module", params=[2**64, 2**62], ids=["beyond 64 bits", "within 64 bits"])
def table(request):
    """Different small numbers, and a few large ones of either sign that have the low bits of another number of their group."""
    small = [i * 37 % 100_003 for i in range(ROWS)]
    values = [None if i % 11 == 0 else (-1) ** (i // 1000) * request.param + small[(i + GROUPS) % ROWS] if i % 1000 == 3 else small[i] for i in range(ROWS)]
    columns = {"i": pa.array(range(ROWS), pa.int64()), "g": pa.array([i % GROUPS for i in range(ROWS)], pa.int64()),
               "one": pa.array([1] * ROWS, pa.int64()), "d": raw(values)}
    return pa.Table.from_batches(pa.table(columns).to_batches(max_chunksize=2000))


@pytest.fixture(scope="module")
def runtimes():
    with make_runtime(cpu_threads=1) as one, make_runtime(cpu_threads=4) as four:
        yield {1: one, 4: four}


def fits(table):
    return all(d is None or abs(number(d)) < 2**63 for d in table["d"].to_pylist())


def answers(runtime, table, query, limit):
    """The rows of the answer, or None if the query says that a value is too large."""
    with qe.Session(runtime) as session:
        try:
            return pa.table(session.sql(query, tables={"t": table}).collect(**({"memory_limit": limit} if limit else {}))).to_pydict()
        except ValueError as error:
            assert re.search(TOO_LARGE, str(error)), error
            return None


PLANS = [(1, None), (4, None), (4, "64 MiB")]


@pytest.mark.parametrize("threads,limit", PLANS)
@pytest.mark.parametrize("key", ["g", "one"])
def test_every_aggregate_is_exact_or_an_error(runtimes, table, key, threads, limit):
    groups = defaultdict(list)
    for i, g, d in zip(*(table[name].to_pylist() for name in ("i", key, "d"))):
        if d is not None:
            groups[g].append((i, number(d)))
    refused = set()
    for call, exact in (AGGREGATES | WINDOWS).items():
        window = call in WINDOWS
        got = answers(runtimes[threads], table, f"SELECT {key} AS k, {call.format(key)} AS x FROM t" + ("" if window else f" GROUP BY {key}"), limit)
        if got is None:
            refused.add(call)
            continue
        assert len(got["k"]) == (ROWS if window else len(groups)), call
        want = {k: exact(rows) for k, rows in groups.items()}
        for k, x in zip(got["k"], got["x"]):
            assert (number(x) if isinstance(x, Decimal) else x) == want[k], (call, k)
    # These keep whole numbers or need none.
    assert not refused & {"min(d)", "max(d)", "arg_min(d, i)", *WINDOWS}
    assert not refused or not fits(table)


# Statements that group, compare or carry the value itself.
STATEMENTS = {
    "SELECT d AS x, count(*) AS n FROM t GROUP BY d": lambda v: sorted(Counter(v).items(), key=str),
    "SELECT DISTINCT d AS x, 1 AS n FROM t": lambda v: sorted(((d, 1) for d in set(v)), key=str),
    "SELECT d AS x, 1 AS n FROM t ORDER BY d DESC NULLS LAST LIMIT 90": lambda v: [(d, 1) for d in sorted((d for d in v if d is not None), reverse=True)[:90]],
    "SELECT d AS x, 1 AS n FROM t WHERE d > 900": lambda v: sorted(((d, 1) for d in v if d is not None and d > 90_000), key=str),
    "SELECT t.d AS x, 1 AS n FROM t JOIN t AS u ON t.d = u.d AND t.i = u.i": lambda v: sorted(((d, 1) for d in v if d is not None), key=str),
    # The way out that the error names.
    "SELECT CAST(d AS DECIMAL(38, 2)) AS x, count(*) AS n FROM t GROUP BY 1": lambda v: sorted(Counter(v).items(), key=str),
}


@pytest.mark.parametrize("threads,limit", PLANS)
@pytest.mark.parametrize("query", STATEMENTS)
def test_the_value_itself_is_exact_or_an_error(runtimes, table, query, threads, limit):
    got = answers(runtimes[threads], table, query, limit)
    if got is None:
        assert ("GROUP BY d" in query or "DISTINCT" in query) and not fits(table)
        return
    rows = list(zip(map(number, got["x"]), got["n"]))
    assert (rows if "ORDER BY" in query else sorted(rows, key=str)) == STATEMENTS[query]([number(d) for d in table["d"].to_pylist()])


@pytest.mark.parametrize("function", ["round", "trunc"])
def test_rounding_to_more_places_than_the_type_has(runtimes, function):
    """A number of the type has nothing left at this place, and one with more digits does."""
    def run(value):
        table = pa.table({"d": raw([value])})
        with qe.Session(runtimes[1]) as session:
            return pa.table(session.sql(f"SELECT {function}(d, -11) AS x FROM t", tables={"t": table}).collect()).column(0).to_pylist()

    assert run(10**12 - 1) == run(-(10**12) + 1) == [0]
    assert run(10**13) == [10**11] and run(-2 * 10**13) == [-2 * 10**11]
    with pytest.raises(ValueError, match="overflow"):
        run(2**64)


def write(path, numbers, declared=12, digits=38, **options):
    """A file whose fields have 10 to 16 bytes, although the column says that it has few digits."""
    pq.write_table(pa.table({"i": range(len(numbers)), "d": raw(numbers, pa.decimal128(digits, 2))}), path, store_schema=False, **options)
    declare_precision(path, "d", declared)
    return str(path)


SMALL = [700, None, -5, 2**62, -(2**63), 2**63 - 1, 3] * 300


@pytest.mark.parametrize("large", [2**64 + 700, -(2**64) - 5, 2**63, -(2**63) - 1])
@pytest.mark.parametrize("options", [{"digits": 38}, {"digits": 22, "use_dictionary": False}, {"digits": 30, "use_dictionary": False, "column_encoding": "BYTE_STREAM_SPLIT"}],
                         ids=["dictionary", "plain", "split"])
def test_a_parquet_column_refuses_what_does_not_fit_64_bits(runtimes, tmp_path, large, options):
    message = re.escape("Parquet column \"d\" has a value with more digits than its type decimal128(12, 2) allows, in file ")
    fits = write(tmp_path / "fits.parquet", SMALL, **options)
    damaged = write(tmp_path / "damaged.parquet", SMALL[:-1] + [large], **options)
    with qe.Session(runtimes[1]) as session:
        def run(path, query):
            return pa.table(session.sql(query, tables={"t": session.scan_parquet(path)}).collect()).column(0).to_pylist()

        assert [number(d) for d in run(fits, "SELECT d FROM t")] == SMALL
        assert number(run(fits, "SELECT sum(d) FROM t")[0]) == sum(d for d in SMALL if d is not None)
        # As a whole column, in some of the rows only, below NULLs or not, and in a filter.
        for query in ("SELECT d FROM t", "SELECT sum(d) FROM t", "SELECT d FROM t WHERE i % 100 = 99", "SELECT d FROM t WHERE i > 2090",
                      "SELECT count(*) FROM t WHERE d = 7", "SELECT d FROM t ORDER BY d LIMIT 3"):
            with pytest.raises(ValueError, match=message + ".*damaged"):
                run(damaged, query)
        assert run(damaged, "SELECT sum(i) FROM t") == [sum(range(len(SMALL)))]
        assert len(run(damaged, "SELECT d FROM t WHERE i < 2000")) == 2000


def test_parquet_values_in_nested_columns_and_wide_types(runtimes, tmp_path):
    numbers = SMALL[:-1] + [2**64 + 700]
    with qe.Session(runtimes[1]) as session:
        def read(path):
            return pa.table(session.scan_parquet(path).collect()).column("d").to_pylist()

        assert [number(d) for d in read(write(tmp_path / "wide.parquet", numbers, declared=20))] == numbers
        path = tmp_path / "lists.parquet"
        lists = lambda values: pa.ListArray.from_arrays(pa.array(range(0, len(numbers) + 1, 7), pa.int32()), values)
        pq.write_table(pa.table({"d": lists(raw(numbers, pa.decimal128(38, 2)))}), path, store_schema=False)
        declare_precision(path, "element", 12)
        with pytest.raises(ValueError, match="Parquet column \"d\" has a value with more digits"):
            read(str(path))


def test_statistics_with_a_value_that_does_not_fit(runtimes, tmp_path):
    """The bounds in the footer are whole numbers, so a filter that rules the row group out needs no value of it."""
    path = write(tmp_path / "x.parquet", [2**64 + 700, 2**64 + 701])
    with qe.Session(runtimes[1]) as session:
        def count(condition):
            return pa.table(session.sql(f"SELECT count(*) AS n FROM t WHERE {condition}", tables={"t": session.scan_parquet(path)}).collect()).to_pydict()

        assert count("d < 8") == {"n": [0]}
        with pytest.raises(ValueError, match="more digits than its type"):
            count("d > 8")
        with pytest.raises(ValueError, match="more digits than its type"):
            session.sql("SELECT max(d) FROM t", tables={"t": session.scan_parquet(path)}).collect()
