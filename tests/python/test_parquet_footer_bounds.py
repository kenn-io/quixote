# SPDX-License-Identifier: MIT
"""The smallest and largest values that the writer records for each column chunk and page."""
import datetime as dt
import decimal
import operator
import os
from decimal import Decimal

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

# In every type, the bytes of `low` sort after those of `high` if a writer or
# reader compares them without regard to the sign, the byte order or the width.
TYPES = {
    "bool": (pa.bool_(), False, True),
    "int8": (pa.int8(), -128, 127),
    "int32": (pa.int32(), -257, 256),
    "int64": (pa.int64(), -2**63, 2**40),
    "uint64": (pa.uint64(), 256, 2**63),
    "date32": (pa.date32(), dt.date(1969, 12, 30), dt.date(2026, 12, 23)),
    "timestamp": (pa.timestamp("us"), dt.datetime(1969, 1, 1), dt.datetime(2026, 12, 23, 1, 2, 3, 4)),
    "decimal9": (pa.decimal128(9, 2), Decimal("-1.29"), Decimal("2.56")),
    "decimal18": (pa.decimal128(18, 2), Decimal("-1.29"), Decimal("2.56")),
    "decimal38": (pa.decimal128(38, 2), Decimal("-1.29"), Decimal("9" * 36 + ".99")),
    "string": (pa.string(), "Zebra", "\u00e9t\u00e9"),
    "large_string": (pa.large_string(), "", "\U0010ffff"),
    "binary": (pa.binary(), b"\x7f\xff", b"\x80"),
    "large_binary": (pa.large_binary(), b"", b"\xff\x00"),
}


def write(table, path, **options):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.from_arrow(table).write_parquet(path, overwrite=True, **options)


def footer(path, column):
    """Null count, bounds as text and exactness for each row group, and the deprecated bounds."""
    with duckdb.connect(config={"threads": 1}) as db:
        return db.execute("""
            SELECT stats_null_count, stats_min_value, stats_max_value, min_is_exact, max_is_exact, stats_min, stats_max
            FROM parquet_metadata(?) WHERE path_in_schema = ? ORDER BY row_group_id
        """, [str(path), column]).fetchall()


@pytest.mark.parametrize("name", TYPES)
def test_every_type_has_bounds(tmp_path, name):
    dtype, low, high = TYPES[name]
    paths = [tmp_path / "bounds.parquet", tmp_path / "copy.parquet"]
    # The first page has no values, the extremes are in different pages, and the
    # last row group has only nulls.
    table = pa.table({"x": pa.array([None, None, high, high, low, low, None, None, None], dtype)})
    write(table, paths[0], row_group_rows=6, page_rows=2)
    # A scan hands decimals over in their narrower storage.
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.scan_parquet(paths[0]).write_parquet(paths[1], row_group_rows=6, page_rows=2)
    for path in paths:
        groups = [pq.read_metadata(path).row_group(i).column(0).statistics for i in range(2)]
        assert (groups[0].min, groups[0].max, groups[0].null_count) == (low, high, 2)
        assert not groups[1].has_min_max and groups[1].null_count == 3
        first, last = footer(path, "x")
        assert first[3:] == (True, True, None, None)
        assert last == (3, None, None, None, None, None, None)


@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()])
def test_float_bounds_are_not_exact(tmp_path, dtype):
    # The bounds leave out NaN and widen zero, so max() must not come from them.
    nan = float("nan")
    path = tmp_path / "floats.parquet"
    write(pa.table({"x": pa.array([nan, 1.5, 0.0, nan, nan, None], dtype)}), path, row_group_rows=3, page_rows=1)
    stats = pq.read_metadata(path).row_group(0).column(0).statistics
    assert (str(stats.min), str(stats.max)) == ("-0.0", "1.5")
    assert [group[3:5] for group in footer(path, "x")] == [(None, None)] * 2
    assert footer(path, "x")[1][:3] == (1, None, None)


@pytest.mark.parametrize(("low", "high", "cut_low", "cut_high"), [
    # 256 bytes are kept, one more is not.
    ("a" * 256, "b" * 256, "a" * 256, "b" * 256),
    ("a" * 257, "b" * 257, "a" * 256, "b" * 255 + "c"),
    # A cut never splits a character: two bytes for \u00e9 and four for the emoji.
    ("a" + "\u00e9" * 200, "b" + "\u00e9" * 200, "a" + "\u00e9" * 127, "b" + "\u00e9" * 126 + "\u00ea"),
    ("a" + "\U0001f600" * 80, "b" + "\U0001f600" * 80,
     "a" + "\U0001f600" * 63, "b" + "\U0001f600" * 62 + "\U0001f601"),
    # Nothing sorts after the last code point, so the character before it grows.
    ("a", "b" + "\U0010ffff" * 80, "a", "c"),
    (b"\x00" * 300, b"\x01" + b"\xff" * 300, b"\x00" * 256, b"\x02"),
    (b"", b"\xfe" * 300, b"", b"\xfe" * 255 + b"\xff"),
])
def test_long_values_are_cut(tmp_path, low, high, cut_low, cut_high):
    path = tmp_path / "long.parquet"
    write(pa.table({"x": [high, None, low]}), path)
    stats = pq.read_metadata(path).row_group(0).column(0).statistics
    assert (stats.min, stats.max) == (cut_low, cut_high)
    assert footer(path, "x")[0][3:5] == (cut_low == low, cut_high == high)


@pytest.mark.parametrize("top", ["\U0010ffff" * 80, b"\xff" * 300])
def test_column_without_an_upper_bound(tmp_path, top):
    # No short value sorts after `top`. A reader that merges the bounds of the
    # groups must not take the "b" of the second one for the largest value.
    a, b = ("a", "b") if isinstance(top, str) else (b"a", b"b")
    path = tmp_path / "open.parquet"
    table = pa.table({"x": [a, top, a, b, None, None], "y": [a, b, a, b, a, b]})
    write(table, path, row_group_rows=2, page_rows=2)
    assert [group[2:5] for group in footer(path, "x")] == [(None, True, None), (None, True, None), (None, None, None)]
    assert [group[3:5] for group in footer(path, "y")] == [(True, True)] * 3
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.filter(qe.col("x") > b).select("x").collect())["x"].to_pylist() == [top]
        assert pa.table(scan.select(qe.col("x").max().alias("m")).collect())["m"].to_pylist() == [top]


def test_page_bounds_of_long_values_are_cut(tmp_path):
    # One long value must not take the bounds from the other pages.
    path = tmp_path / "pages.parquet"
    values = ["a", "b", "c" * 300, "d" + "\u00e9" * 200, None, None, "e", "f" * 257, "g", "h"]
    write(pa.table({"x": values, "id": range(10)}), path, page_rows=2)
    with duckdb.connect(config={"threads": 1}) as db:
        pages = db.execute("SELECT min_value, max_value, null_count FROM parquet_page_index(?) WHERE column_id = 0 "
                           "ORDER BY first_row_index", [str(path)]).fetchall()
    assert pages == [("a", "b", 0), ("c" * 256, "d" + "\u00e9" * 126 + "\u00ea", 0), (None, None, 2),
                     ("e", "f" * 255 + "g", 0), ("g", "h", 0)]
    x = qe.col("x")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        for predicate, expected, pruned in ((x == "g", [8], 4), (x == values[2], [2], 4), (x == values[7], [7], 4),
                                            (x >= values[7], [7, 8, 9], 3), (x <= values[2], [0, 1, 2], 3)):
            result = scan.filter(predicate).select("id").collect(profile=True)
            assert pa.table(result)["id"].to_pylist() == expected
            profile, = (op for op in result.profile.operators if op["name"] == "ParquetScan")
            # Both columns have five pages, whose boundaries agree.
            assert (profile["pages_total"], profile["pages_pruned"]) == (10, 2 * pruned)


@pytest.mark.parametrize(("values", "order"), [
    (["a" * 300, "b" * 300, "c"], "ASCENDING"),
    (["c" * 300, "b" * 300, "a"], "DESCENDING"),
    # The values ascend. The first maximum is raised to "b" and the second one
    # stays below it, so the stored bounds have no order to search by.
    (["a" + "\x7f" * 256, "a\u0080"], "UNORDERED"),
])
def test_page_order_is_that_of_the_cut_bounds(tmp_path, values, order):
    path = tmp_path / "order.parquet"
    write(pa.table({"x": values}), path, page_rows=1)
    with duckdb.connect(config={"threads": 1}) as db:
        assert set(db.execute("SELECT boundary_order FROM parquet_page_index(?)", [str(path)]).fetchall()) == {(order,)}


def test_page_without_an_upper_bound(tmp_path):
    # The page index cannot leave out the bound of one page, so the chunk has
    # none, whatever the pages after it hold.
    path = tmp_path / "open.parquet"
    write(pa.table({"x": [b"\xff" * 300, b"c", b"a", b"b", b"a", b"b", b"c", b"d"]}), path, row_group_rows=4, page_rows=2)
    meta = pq.read_metadata(path)
    assert [meta.row_group(i).column(0).has_column_index for i in range(2)] == [False, True]
    assert all(meta.row_group(i).column(0).has_offset_index for i in range(2))
    assert [group[1:3] for group in footer(path, "x")] == [("a", None), ("a", None)]
    with make_runtime() as runtime, qe.Session(runtime) as session:
        found = session.scan_parquet(path).filter(qe.col("x") > b"c").collect()
        assert pa.table(found)["x"].to_pylist() == [b"\xff" * 300, b"d"]


@pytest.mark.parametrize("name", [name for name in TYPES if name != "bool"])
def test_scan_skips_our_groups_by_footer(tmp_path, name):
    dtype, low, high = TYPES[name]
    path = tmp_path / "skip.parquet"
    write(pa.table({"x": pa.array([low, low, high, high, None, None], dtype)}), path, row_group_rows=2, page_rows=2)
    literal = qe.lit_uint64 if name == "uint64" else qe.lit
    x = qe.col("x")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        for predicate, expected in ((x < literal(low), []), (x > literal(high), []), (x <= literal(low), [low, low]),
                                    ((x > literal(low)) & (x < literal(high)), []), (x > literal(low), [high, high])):
            result = scan.filter(predicate).collect(profile=True)
            assert pa.table(result)["x"].to_pylist() == expected
            profile, = (op for op in result.profile.operators if op["name"] == "ParquetScan")
            assert (profile["row_groups_total"], profile["row_groups_pruned"]) == (3, 2 if expected else 3)


@pytest.mark.parametrize("contexts", [1, 4])
@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64()])
def test_group_and_join_on_a_sorted_key(tmp_path, dtype, contexts):
    # Exact bounds of a sorted key let a grouping finish the keys inside a row
    # group early. Keys that continue in the next group must wait.
    keys = [k for k in range(-60, 60) for _ in range(k % 5 + 1)]
    values = [(i * 7919) % 101 - 50 for i in range(len(keys))]
    path = tmp_path / "sorted.parquet"
    table = pa.table({"k": pa.array(keys, dtype), "v": pa.array(values, pa.decimal128(12, 0))})
    write(table, path, row_group_rows=16, page_rows=4)
    sums = {}
    for key, value in zip(keys, values):
        sums[key] = sums.get(key, 0) + value
    build = pa.table({"id": pa.array(range(-5, 200, 7), dtype)})
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        grouped = scan.group_by("k").agg(qe.col("v").sum().alias("s")).filter(qe.col("s") > Decimal(20))
        actual = pa.table(grouped.collect(max_contexts=contexts))
        assert sorted(zip(*actual.to_pydict().values())) == sorted((k, s) for k, s in sums.items() if s > 20)
        joined = scan.join(session.from_arrow(build), left_on="k", right_on="id").select("k", "v")
        actual = pa.table(joined.collect(max_contexts=contexts))
        wanted = set(range(-5, 200, 7))
        assert sorted(zip(*actual.to_pydict().values())) == sorted((k, v) for k, v in zip(keys, values) if k in wanted)


def decimals(precision):
    top = 10**precision - 1
    units = [-top, 1 - top, -257, -256, -129, -128, -1, 0, 1, 127, 128, 255, 256, top - 1, top]
    return [Decimal(n).scaleb(-2, decimal.Context(prec=38)) for n in units]


# Neighbors of the points where a cut, a sign or a byte order goes wrong.
EDGES = {
    "int32": [-2**31, -257, -256, -129, -1, 0, 1, 127, 128, 255, 256, 2**31 - 1],
    "int64": [-2**63 + 1, -2**32, -257, -1, 0, 1, 255, 256, 2**32, 2**62],
    "date32": [dt.date(1, 1, 1), dt.date(1969, 12, 31), dt.date(1970, 1, 1), dt.date(1970, 9, 13), dt.date(9999, 12, 31)],
    "decimal9": decimals(9),
    "decimal18": decimals(18),
    "decimal38": decimals(38),
    "string": ["", "a" * 256, "a" * 257, "a" * 256 + "b", "a" * 255 + "b", "a" * 255 + "\u00e9", "a" * 255 + "\u00e9b",
               "a" * 254 + "\u00e9b", "b", "z" * 300, "z" * 299 + "{", "\u00e9" * 150, "\U0010ffff" * 64],
    "binary": [b"", b"\x00" * 256, b"\x00" * 257, b"\x7f" * 300, b"\x80", b"\x80" + b"\xff" * 300, b"\x81",
               b"\xff" * 256],
}
# One value without a short upper bound takes the maximum from every row group,
# so these must not share a column with the values above.
EDGES["string_open"] = ["", "a" * 257, "b", "\U0010ffff" * 64, "\U0010ffff" * 65]
EDGES["binary_open"] = [b"", b"a" * 257, b"b", b"\xff" * 256, b"\xff" * 257, b"\xff" * 300]


@pytest.mark.parametrize("name", EDGES)
def test_readers_find_every_row(tmp_path, name):
    dtype, edges = TYPES[name.removesuffix("_open")][0], EDGES[name]
    # Every value ends one row group and starts the next one. The struct holds
    # the same values, whose bounds are those of a nested column.
    values = [value for value in sorted(edges) for _ in range(3)]
    values[4] = values[9] = None
    column = pa.array(values, dtype)
    path = tmp_path / "edges.parquet"
    write(pa.table({"id": range(len(values)), "x": column, "s": pa.StructArray.from_arrays([column], ["x"])}),
          path, row_group_rows=2, page_rows=1)
    dataset, frame = ds.dataset(path), pl.scan_parquet(path)
    polars_type = frame.collect_schema()["x"]
    with duckdb.connect(config={"threads": 1}) as db, make_runtime() as runtime, qe.Session(runtime) as session:
        relation, scan = db.read_parquet(str(path)), session.scan_parquet(path)
        for compare in (operator.lt, operator.le, operator.eq, operator.ge, operator.gt):
            for edge in edges:
                expected = [i for i, value in enumerate(values) if value is not None and compare(value, edge)]
                found = {}
                for path in ("x", "s.x"):
                    predicate = compare(pc.field(*path.split(".")), pa.scalar(edge, dtype))
                    found["pyarrow", path] = dataset.to_table(["id"], predicate)["id"].to_pylist()
                    predicate = compare(duckdb.SQLExpression(path), duckdb.ConstantExpression(edge))
                    found["duckdb", path] = [i for i, in relation.filter(predicate).select("id").fetchall()]
                # Polars 2.0.0 cannot filter by a date or decimal in a struct, with or without bounds.
                found["polars", "x"] = frame.filter(compare(pl.col("x"), pl.lit(edge, polars_type))).collect()["id"].to_list()
                found["quixote", "x"] = pa.table(scan.filter(compare(qe.col("x"), qe.lit(edge))).collect())["id"].to_pylist()
                assert found == dict.fromkeys(found, expected), (compare.__name__, edge)
