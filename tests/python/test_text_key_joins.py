"""Joins on keys that are not one or two integers, with enough rows for several threads to build the table."""
from decimal import Decimal

import pyarrow as pa
import pyarrow.compute
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 10_000  # The build side is divided from 8,192 rows on.


def keys(kind, rows, step, column):
    """Some rows share a key, some keys are only on one side, and one key has a quarter of the rows."""
    numbers = [1 if i % 4 == 0 else i * step % 7001 for i in range(rows)]
    if column:  # Rows with the same first key can differ in the others.
        numbers = [n + column if i % 10 == 9 else n for i, n in enumerate(numbers)]
    if kind == "text":
        return pa.array(["" if n == 1 else f"k{n}" for n in numbers])
    if kind == "text with null":
        return pa.array([None if n % 3 == 0 else "ä" * (n % 30) + str(n) for n in numbers], pa.large_string())
    if kind == "bytes":
        return pa.array([n.to_bytes(2, "big") * (1 + n % 9) for n in numbers])
    if kind == "decimal":
        return pa.array([Decimal(n) / 4 for n in numbers], pa.decimal128(30, 2))
    if kind == "float":
        return pa.array([float("nan") if n == 7 else -0.0 if n == 1 else n / 8 for n in numbers])
    return pa.array(numbers, pa.int64())


@pytest.fixture(scope="module", params=[
    ("text",), ("text with null",), ("bytes",), ("decimal",), ("float",), ("text", "number"),
    ("number", "number", "number"), ("text with null", "bytes"),
], ids="+".join)
def tables(request):
    def table(name, step):
        columns = {f"{name}{i}": keys(kind, ROWS, step, i) for i, kind in enumerate(request.param)}
        # Batches of different sizes: the rows of a key are in many of them.
        return pa.concat_tables([pa.table({**columns, f"{name}_row": range(ROWS)}).slice(start, 3000)
                                 for start in range(0, ROWS, 3000)])
    condition = " AND ".join(f"a{i} = b{i}" for i in range(len(request.param)))
    return table("a", 5), table("b", 3), condition


@pytest.mark.parametrize("spill", [False, True], ids=["memory", "spill"])
def test_same_rows_as_duckdb(tables, spill, tmp_path):
    duckdb = pytest.importorskip("duckdb")
    a, b, condition = tables
    few = f"{condition} AND a_row % 50 = b_row % 50"  # The key that many rows share gives too many pairs.
    queries = [
        *(f"SELECT a_row, b_row FROM a {how} JOIN b ON {few}" for how in ("", "LEFT", "RIGHT", "FULL")),
        *(f"SELECT a_row FROM a WHERE {no} EXISTS (SELECT 1 FROM b WHERE {condition})" for no in ("", "NOT")),
        f"SELECT count(*) AS n, sum(a_row) AS a_row, sum(b_row) AS b_row FROM a JOIN b ON {condition}",
    ]
    options = {"spill_directory": tmp_path} if spill else {}
    with duckdb.connect(config={"threads": 1}) as db, make_runtime(cpu_threads=4, **options) as runtime, \
            qe.Session(runtime) as session:
        for name, table in (("a", a), ("b", b)):
            db.register(name, table)
            session.register(name, table)
        for query in queries:
            actual = pa.table(session.sql(query).collect())
            order = [(name, "ascending") for name in actual.column_names]
            expected = db.sql(query).to_arrow_table().cast(actual.schema)
            assert actual.sort_by(order).equals(expected.sort_by(order)), query


def test_rows_of_a_key_keep_the_order_of_the_input(tables):
    a, b, condition = tables
    count = condition.count("=")
    few = a.filter(pa.compute.equal(pa.compute.bit_wise_and(a["a_row"], 509), 5))
    results = []
    for workers in (1, 4):
        with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
            joined = session.from_arrow(few).join(  # The right side is the one that a table is built for.
                session.from_arrow(b), left_on=[f"a{i}" for i in range(count)], right_on=[f"b{i}" for i in range(count)])
            results.append(pa.table(joined.select("a_row", "b_row").collect()))
    pairs = list(zip(*(column.to_pylist() for column in results[0].columns)))
    assert pairs == sorted(pairs) and len(pairs) > len(set(row for row, _ in pairs))
    assert results[1].equals(results[0])
