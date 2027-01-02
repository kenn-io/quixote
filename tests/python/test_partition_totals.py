"""Windows whose functions add up whole partitions. Their rows are grouped and not sorted, if all functions and keys allow it.
Each answer is compared with loops in Python. The hand-over to the sort has a native test, partition_totals."""
import datetime
import decimal
import itertools
import math

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

N = 900
D = decimal.Decimal
DAY = datetime.date(2000, 1, 1)
KEYS = {
    "number": (pa.int32(), lambda i: i * 7 % 13 - 5),
    "large number": (pa.int64(), lambda i: (i % 5 - 2) * 2**61),
    "unsigned": (pa.uint64(), lambda i: 2**64 - 1 - i % 4),
    "text": (pa.string(), lambda i: ["", "a", "ab", "é", "a text of more than twelve bytes"][i * 3 % 5]),
    "bytes": (pa.binary(), lambda i: bytes([i % 3])),
    "price": (pa.decimal128(12, 2), lambda i: D(i % 6)),
    "wide": (pa.decimal128(38, 0), lambda i: D(i % 6) * 10**30),
    "day": (pa.date32(), lambda i: DAY + datetime.timedelta(days=i % 9)),
    "stamp": (pa.timestamp("us"), lambda i: datetime.datetime(2000, 1, 1) + datetime.timedelta(seconds=i % 9)),
    "flag": (pa.bool_(), lambda i: i % 3 == 0),
    "double": (pa.float64(), lambda i: [0.0, -0.0, 1.5, math.nan, math.inf][i % 5]),
}
VALUES = {
    "i": (pa.int64(), lambda i: i * 31 % 101 - 50),
    "u": (pa.uint64(), lambda i: 2**64 - 1 - i % 7),
    "large": (pa.uint64(), lambda i: 2**53 + i % 7),
    "tiny": (pa.int8(), lambda i: i % 200 - 100),
    "d": (pa.decimal128(15, 2), lambda i: D(i * 37 % 1001) / 100),
    "s": (pa.string(), lambda i: f"v{i * 17 % 50}"),
    "t": (pa.date32(), lambda i: DAY + datetime.timedelta(days=i * 13 % 70)),
}
FUNCTIONS = ["sum(i)", "sum(large)", "sum(tiny)", "sum(d)", "avg(i)", "avg(d)", "min(i)", "max(u)", "min(s)", "max(s)", "min(d)", "max(t)", "count(i)", "count(s)", "count(*)"]


def table(nulls=True):
    def column(type_, value, seed):
        return pa.array([None if nulls and (i * seed) % 11 == 0 else value(i) for i in range(N)], type_)

    columns = {"row": pa.array(range(N)), "list": pa.array([[i] * (i % 3) for i in range(N)])}
    columns |= {f"k {name}": column(*of, 3) for name, of in KEYS.items()}
    columns |= {name: column(*of, 5) for name, of in VALUES.items()}
    return pa.Table.from_batches(pa.table(columns).to_batches(max_chunksize=100))


TABLE = table()
ROWS = TABLE.to_pylist()


def group_of(key):
    """All NULLs are one partition, and so are all NaNs and both zeros."""
    return "NaN" if isinstance(key, float) and math.isnan(key) else key


def expected(function, keys, rows=ROWS):
    name, column = function.rstrip(")").split("(")
    groups = {}
    for row in rows:
        groups.setdefault(tuple(group_of(row[k]) for k in keys), []).append(None if column != "*" and row[column] is None else row.get(column, 1))
    results = {}
    for key, values in groups.items():
        some = [v for v in values if v is not None]
        results[key] = len(some) if name == "count" else None if not some else {
            "sum": sum, "min": min, "max": max, "avg": lambda v: float(sum(map(D, v)) / len(v))}[name](some)
    return [results[tuple(group_of(row[k]) for k in keys)] for row in rows]


def same(actual, wanted):
    return all(a == pytest.approx(w, rel=1e-15) if isinstance(w, float) else a == w for a, w in zip(actual, wanted, strict=True))


def ask(sql, threads=1, rows=TABLE):
    """The columns of the answer in the order of `row`, and how many rows were sorted."""
    with make_runtime(cpu_threads=threads) as rt, qe.Session(rt) as session:
        session.register("t", rows)
        result = session.sql(sql).collect(profile=True)
        columns = pa.table(result).sort_by("row").to_pydict()
        return columns, sum(op["rows_in"] for op in result.profile.operators if op["name"] == "Sort")


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("key", KEYS)
def test_each_type_of_key(key, threads):
    windows = ", ".join(f'{f} OVER (PARTITION BY "k {key}") AS "{f}"' for f in FUNCTIONS)
    columns, sorted_ = ask(f"SELECT row, {windows} FROM t", threads)
    assert not sorted_
    for function in FUNCTIONS:
        assert same(columns[function], expected(function, [f"k {key}"])), function


@pytest.mark.parametrize("threads", [1, 4])
def test_dictionaries_of_the_application(threads):
    """The texts of such columns stay numbers of their entries on the way. They are keys here, are compared, and go on to the caller."""
    texts = ["", "b", "a text of more than twelve bytes", None, "a"]
    places = [[0, 1, 1, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 4][i * 7 % 15] for i in range(5 * N)]  # No two texts have as many rows.
    names, odds = [texts[place] for place in places], [place % 2 for place in places]
    rows = pa.Table.from_batches(pa.table({"row": range(5 * N), "odd": odds, "name": pa.array(names).dictionary_encode()}).to_batches(max_chunksize=500))
    with make_runtime(cpu_threads=threads) as rt, qe.Session(rt) as session:
        session.register("t", rows)
        both = session.sql("SELECT *, max(name) OVER (PARTITION BY odd) AS most, min(name) OVER (PARTITION BY odd) AS least, count(*) OVER (PARTITION BY name) AS n FROM t")
        number = session.sql("SELECT * FROM t").window(qe.count_rows().alias("n"), partition_by="name")
        ends = session.sql("SELECT * FROM t").window(qe.col("name").max().alias("most"), qe.col("name").min().alias("least"), partition_by="odd")
        wanted = {"name": names, "n": [N // 3 * (place + 1) for place in places], "most": ["b" if odd else "a text of more than twelve bytes" for odd in odds], "least": ["b" if odd else "" for odd in odds]}
        for query, asked in ((both, ["name", "most", "least", "n"]), (number, ["name", "n"]), (ends, ["name", "most", "least"])):
            result = query.collect(profile=True)
            assert not sum(op["rows_in"] for op in result.profile.operators if op["name"] == "Sort")
            columns = pa.table(result).sort_by("row").to_pydict()
            assert {name: columns[name] for name in asked} == {name: wanted[name] for name in asked}


@pytest.mark.parametrize("threads", [1, 4])
def test_narrow_decimals_of_a_file(tmp_path, threads):
    """A scan gives decimals in 4 or 8 bytes. If nothing comes after the window, the caller must not get them like that."""
    path = (tmp_path / "rows.parquet").as_posix()
    with make_runtime(cpu_threads=threads) as rt, qe.Session(rt) as session:
        session.register("t", TABLE)
        session.sql('SELECT row, "k price" AS price, d::DECIMAL(9, 2) AS small, d FROM t').write_parquet(path, row_group_rows=200, page_rows=200)
        query = session.scan_parquet(path).window(qe.col("small").sum().alias("s"), qe.col("d").max().alias("m"), partition_by="price")
        for table in (pa.table(query.collect()), pa.table(pa.RecordBatchReader.from_stream(query.stream()))):
            columns = table.sort_by("row").to_pydict()
            assert columns["price"] == [row["k price"] for row in ROWS] and columns["small"] == columns["d"] == [row["d"] for row in ROWS]
            assert same(columns["s"], expected("sum(d)", ["k price"])) and same(columns["m"], expected("max(d)", ["k price"]))


def test_sums_that_do_not_fit():
    """Some rows of a partition can add up to more than 64 bits hold. Only if the total does too, the query fails, and says where."""
    large = 9 * 10**18
    rows = pa.table({"row": range(6), "k": [1, 1, 1, 2, 2, 2], "i": [large, large, -large, 1, 2, 3]})
    columns, _ = ask("SELECT row, sum(i) OVER (PARTITION BY k) AS s FROM t", rows=rows)
    assert columns["s"] == [large] * 3 + [6] * 3
    with pytest.raises(ValueError, match="line 1, column 13: a sum of integers does not fit into 64 bits"):
        ask("SELECT row, sum(i) OVER (PARTITION BY k) AS s FROM t WHERE row <> 2", rows=rows)


def test_several_keys_and_all_columns():
    """The columns of the input pass through, also nested ones and the keys."""
    keys = ["k text", "k number"]
    columns, sorted_ = ask('SELECT *, sum(i) OVER (PARTITION BY "k text", "k number") AS total FROM t')
    assert not sorted_
    assert same(columns.pop("total"), expected("sum(i)", keys))
    for name, values in columns.items():
        assert [group_of(v) for v in values] == [group_of(row[name]) for row in ROWS], name


def test_a_share_of_the_total():
    columns, sorted_ = ask('SELECT row, d / sum(d) OVER (PARTITION BY "k flag") AS share FROM t WHERE i > 0 AND d > 0')
    rows = [row for row in ROWS if (row["i"] or 0) > 0 and (row["d"] or 0) > 0]
    totals = expected("sum(d)", ["k flag"], rows)
    assert not sorted_ and columns["row"] == [row["row"] for row in rows]
    assert columns["share"] == pytest.approx([float(row["d"]) / float(total) for row, total in zip(rows, totals, strict=True)])


WHOLE = {"sum(i)": 'OVER (PARTITION BY "k text")', "count(*)": 'OVER (PARTITION BY "k day")'}


@pytest.mark.parametrize("beside", [
    "",
    # Another partition, and one with an order, are windows of their own, and only the latter needs a sort.
    'row_number() OVER (PARTITION BY "k flag" ORDER BY row)',
    # The sort for this one serves sum(i) as well.
    'row_number() OVER (PARTITION BY "k text" ORDER BY row)',
    # These share the partition of sum(i) and depend on the order of the rows, or on more than a total. So the sort serves both.
    'sum("k double") OVER (PARTITION BY "k text")',
    'count(i) OVER (PARTITION BY "k text" ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)',
    'count(DISTINCT i) OVER (PARTITION BY "k text")'])
def test_several_windows(beside):
    windows = [f'{f} {over} AS "{f}"' for f, over in WHOLE.items()] + ([f"{beside} AS other"] if beside else [])
    numbers = None
    if "row_number" in beside:
        seen = {}
        numbers = [next(seen.setdefault(row[beside.split('"')[1]], itertools.count(1))) for row in ROWS]
    for order in itertools.permutations(windows):
        columns, sorted_ = ask(f"SELECT row, {', '.join(order)} FROM t", threads=2)
        assert same(columns["sum(i)"], expected("sum(i)", ["k text"])) and same(columns["count(*)"], expected("count(*)", ["k day"]))
        # The window by day never needs a sort.
        assert sorted_ == (N if beside else 0), beside
        assert numbers is None or columns["other"] == numbers


def test_no_rows_and_one_partition():
    assert ask("SELECT row, sum(i) OVER (PARTITION BY u) AS x FROM t WHERE row < 0")[0] == {"row": [], "x": []}
    columns, _ = ask("SELECT row, sum(i) OVER (PARTITION BY 1) AS x, count(*) OVER () AS n FROM t")
    assert columns["x"] == expected("sum(i)", []) and columns["n"] == [N] * N
