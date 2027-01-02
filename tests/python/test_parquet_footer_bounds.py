# SPDX-License-Identifier: MIT
"""PyArrow, DuckDB and Polars leave out row groups and pages by the smallest and largest values that Quixote writes, and still find every row.
What these values are is in tests/native/parquet_write_limits_test.cc."""
import datetime as dt
import decimal
import itertools
import math
import operator
import os
import random
from decimal import Decimal

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


def decimals(precision):
    top = 10**precision - 1
    units = [-top, 1 - top, -257, -256, -129, -128, -1, 0, 1, 127, 128, 255, 256, top - 1, top]
    return [Decimal(n).scaleb(-2, decimal.Context(prec=38)) for n in units]


TYPES = {"int32": pa.int32(), "int64": pa.int64(), "date32": pa.date32(), "decimal9": pa.decimal128(9, 2), "decimal18": pa.decimal128(18, 2),
         "decimal38": pa.decimal128(38, 2), "string": pa.string(), "binary": pa.binary(), "string_open": pa.string(), "binary_open": pa.binary()}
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


def test_readers_find_every_row(tmp_path):
    with qe.Session() as session, duckdb.connect(config={"threads": 1}) as db:
        for name, edges in EDGES.items():
            # Every value ends one row group and starts the next one. The struct holds the same values, whose limits are those of a nested column.
            values = [value for value in sorted(edges) for _ in range(3)]
            values[4] = values[9] = None
            path, column = tmp_path / f"{name}.parquet", pa.array(values, TYPES[name])
            table = pa.table({"id": range(len(values)), "x": column, "s": pa.StructArray.from_arrays([column], ["x"])})
            session.from_arrow(table).write_parquet(path, row_group_rows=2, page_rows=1)
            dataset, frame, relation, scan = ds.dataset(path), pl.scan_parquet(path), db.read_parquet(str(path)), session.scan_parquet(path)
            kind = frame.collect_schema()["x"]
            for compare, edge in itertools.product((operator.lt, operator.le, operator.eq, operator.ge, operator.gt), edges):
                expected = [i for i, value in enumerate(values) if value is not None and compare(value, edge)]
                found = {}
                for place in ("x", "s.x"):
                    predicate = compare(pc.field(*place.split(".")), pa.scalar(edge, TYPES[name]))
                    found["pyarrow", place] = dataset.to_table(["id"], predicate)["id"].to_pylist()
                    predicate = compare(duckdb.SQLExpression(place), duckdb.ConstantExpression(edge))
                    found["duckdb", place] = [i for i, in relation.filter(predicate).select("id").fetchall()]
                # Polars 2.0.0 cannot filter by a date or decimal in a struct, with or without limits.
                found["polars", "x"] = frame.filter(compare(pl.col("x"), pl.lit(edge, kind))).collect()["id"].to_list()
                found["quixote", "x"] = pa.table(scan.filter(compare(qe.col("x"), qe.lit(edge))).collect())["id"].to_pylist()
                assert found == dict.fromkeys(found, expected), (name, compare.__name__, edge)


@pytest.mark.parametrize("kind", [pa.float32(), pa.float64()], ids=str)
def test_floating_point_limits(tmp_path, kind):
    """The limits say that they are values of the column if it has no NaN. Each reader answers as it does for the same rows in memory."""
    nan, inf, generator, rows = math.nan, math.inf, random.Random(1), 200
    groups = [[0.0, -0.0], [0.0, 2.5], [-2.5, -0.0], [1.5, nan], [nan], [None], [None, -0.0], [nan, None, 0.0], [-inf, -2.5], [2.5, inf]]
    few = [group[i % len(group)] for group in groups for i in range(rows)]
    # Different numbers between those of the row group, so that they are not worth a dictionary.
    many = [x if i % rows < 20 or x is None or not math.isfinite(x) else x * generator.random() for i, x in enumerate(few)]
    table = pa.table({"g": [i // rows for i in range(len(few))], "few": pa.array(few, kind), "many": pa.array(many, kind)})
    path = tmp_path / "t.parquet"
    with qe.Session() as session, duckdb.connect(config={"threads": 1}) as db:
        session.from_arrow(table).write_parquet(path, row_group_rows=rows, page_rows=50)
        file = pq.read_metadata(path)
        assert "RLE_DICTIONARY" in file.row_group(1).column(1).encodings and "RLE_DICTIONARY" not in file.row_group(1).column(2).encodings
        marked = db.execute("SELECT row_group_id FROM parquet_metadata(?) WHERE path_in_schema = 'few' AND min_is_exact AND max_is_exact", [str(path)])
        assert {g for g, in marked.fetchall()} == {g for g, group in enumerate(groups) if nan not in group and group != [None]}

        # NaN is the same as itself here, and so are two zeros. DuckDB takes an exact limit for the answer, and the format wants -0.0 for a
        # smallest zero and 0.0 for a largest one, whichever the column has. So it says min() = -0.0 here, as it does over files of PyArrow.
        def text(answers):
            return [str(x if x is None else x + 0.0) for x in answers]

        def ask(arrow, frame, relation, column):
            """The answers of the three readers, over the file or over the table."""
            for compare, edge in itertools.product((operator.lt, operator.le, operator.eq, operator.ge, operator.gt), (-inf, -2.5, -0.0, 0.0, 1.5, 2.5, inf, nan)):
                name = f"{compare.__name__} {edge}"
                yield f"pyarrow {name}", arrow.scanner(columns=["g"], filter=compare(pc.field(column), pa.scalar(edge, kind))).to_table()["g"].to_pylist()
                yield f"polars {name}", frame.filter(compare(pl.col(column), edge)).select("g").collect()["g"].to_list()
                condition = compare(duckdb.ColumnExpression(column), duckdb.ConstantExpression(edge))
                yield f"duckdb {name}", [g for g, in relation.filter(condition).select("g").order("g").fetchall()]
            for group in (None, *range(len(groups))):
                some = frame if group is None else frame.filter(pl.col("g") == group)
                yield f"polars {group}", text(some.select(pl.col(column).min().alias("low"), pl.col(column).max().alias("high")).collect().row(0))
                some = relation if group is None else relation.filter(f"g = {group}")
                yield f"duckdb {group}", text(some.aggregate(f"min({column}), max({column})").fetchall()[0])

        for column in ("few", "many"):
            stored = dict(ask(ds.dataset(path), pl.scan_parquet(path), db.read_parquet(str(path)), column))
            memory = dict(ask(ds.dataset(table), pl.from_arrow(table).lazy(), db.from_arrow(table), column))
            assert {name for name in stored if stored[name] != memory[name]} == set()
