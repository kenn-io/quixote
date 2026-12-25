"""Decimals that a file holds as byte arrays, as PyArrow writes them, with the high byte first and as few bytes as the
precision needs."""
import os
import random
from decimal import Decimal, localcontext

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

# From 1 to 16 bytes. Up to 9 digits fit into 32 bits, and up to 18 into 64.
PRECISIONS = [1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 14, 15, 16, 18, 19, 21, 24, 28, 33, 38]
ROWS = 9000


def number(unscaled):
    with localcontext() as context:
        context.prec = 60
        return Decimal(unscaled).scaleb(-1)


def column(precision, few, nulls):
    """Numbers with one digit behind the point: the largest ones, those around each byte, and random ones."""
    most = 10**precision - 1
    edges = [0, 1, -1, most, -most]
    edges += [s * (1 << b) + d for b in (7, 8, 15, 16, 23, 24, 31, 32, 39, 40, 47, 48, 55, 56, 63, 64, 127) for s in (1, -1) for d in (-1, 0, 1)]
    edges = [e for e in edges if -most <= e <= most]
    r = random.Random(precision)
    pool = edges + [r.randint(-most, most) for _ in range(30)]
    values = [r.choice(pool) if few or i < len(pool) else r.randint(-most, most) for i in range(ROWS)]
    values = [None if nulls and r.random() < 0.2 else number(v) for v in values]
    return pa.array(values, pa.decimal128(precision, min(precision, 1)))


def write(path, precision, kind, nulls):
    table = pa.table({"id": pa.array(range(ROWS), pa.int32()), "x": column(precision, kind != "plain", nulls)})
    options = {"dictionary": {}, "plain": {"use_dictionary": False},
               # The dictionary is soon full, and plain pages follow in the same column.
               "both": {"dictionary_pagesize_limit": 100, "write_batch_size": 50}}[kind]
    pq.write_table(table, path, row_group_size=5000, data_page_size=4000, **options)
    meta = pq.ParquetFile(path).metadata.row_group(0).column(1)
    assert meta.physical_type == "FIXED_LEN_BYTE_ARRAY"
    return table


@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("kind", ["dictionary", "plain", "both"])
@pytest.mark.parametrize("precision", PRECISIONS)
def test_decimals_from_byte_arrays(tmp_path, precision, kind, nulls):
    path = tmp_path / "x.parquet"
    table = write(path, precision, kind, nulls)
    x = table["x"].combine_chunks()
    some = sorted(v for v in set(x.to_pylist()) if v is not None)
    low, high = some[len(some) // 4], some[3 * len(some) // 4]
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", str(path))
        run = lambda text: pa.table(session.sql(text).collect())  # noqa: E731
        # All rows, a few rows that a condition on another column picks, and a condition on the column itself.
        assert run("SELECT id, x FROM t ORDER BY id")["x"].combine_chunks().equals(x)
        picked = run("SELECT id, x FROM t WHERE id % 97 = 5 ORDER BY id")
        assert picked["x"].combine_chunks().equals(x.take(picked["id"].combine_chunks()))
        between = run(f"SELECT id, x FROM t WHERE x BETWEEN {low} AND {high} ORDER BY id")
        expected = table.filter(pc.and_(pc.greater_equal(table["x"], low), pc.less_equal(table["x"], high)))
        assert between["id"].to_pylist() == expected["id"].to_pylist()
        assert between["x"].to_pylist() == expected["x"].to_pylist()
        one = run(f"SELECT count(*) AS n FROM t WHERE x = {high}")["n"].to_pylist()
        assert one == [sum(v == high for v in x.to_pylist())]
        # Sums, groups and order.
        with localcontext() as context:
            context.prec = 60
            total = sum((v for v in x.to_pylist() if v is not None), Decimal(0))
        if abs(total) < 10**36:
            got = run("SELECT min(x) AS a, max(x) AS b, sum(x) AS s, count(x) AS n FROM t").to_pylist()
            assert got == [{"a": some[0], "b": some[-1], "s": total, "n": ROWS - x.null_count}]
        groups = run("SELECT x, count(*) AS n FROM t GROUP BY x")
        counts = {}
        for v in x.to_pylist():
            counts[v] = counts.get(v, 0) + 1
        assert dict(zip(groups["x"].to_pylist(), groups["n"].to_pylist())) == counts
        top = run("SELECT x FROM t WHERE x IS NOT NULL ORDER BY x DESC LIMIT 50")["x"].to_pylist()
        assert top == sorted((v for v in x.to_pylist() if v is not None), reverse=True)[:50]


def test_a_condition_that_no_entry_of_the_dictionary_meets(tmp_path):
    path = tmp_path / "x.parquet"
    x = pa.array([Decimal(i % 50) for i in range(20000)], pa.decimal128(15, 2))
    pq.write_table(pa.table({"x": x, "id": pa.array(range(20000))}), path)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", str(path))
        for condition, rows in [("x = 7.5", 0), ("x > 48.99", 400), ("x < -1", 0), ("x = 49 AND id < 100", 2)]:
            assert pa.table(session.sql(f"SELECT count(*) AS n FROM t WHERE {condition}").collect())["n"].to_pylist() == [rows]
