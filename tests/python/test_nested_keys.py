# SPDX-License-Identifier: MIT
"""Lists and structs as keys of queries that Python builds, and what of their Arrow types stays. The answers of SQL are in tests/sql_templates/nested_keys.py."""
import math
import struct

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

PAIR = pa.struct([("a", pa.int32()), ("b", pa.string())])
T = pa.table({"id": range(6), "g": pa.array([0, 1, 0, 1, 0, 1], pa.int32()), "l": pa.array([[2], None, [1, None], [], [2], [1]], pa.list_(pa.int32())),
              "s": pa.array([{"a": 1, "b": "x"}, {"a": 1, "b": "x"}, None, {"a": None, "b": "y"}, {"a": 1, "b": "x"}, {"a": 0, "b": ""}], PAIR)})


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=2)))
        yield opened


def ids(query):
    return pa.table(query.collect())["id"].to_pylist()


def test_sorts_and_windows(session):
    table = session.sql("SELECT * FROM t")
    ordered = table.sort("l", "s", "id", descending=[True, False, False])
    assert list(ordered.schema.names) == T.schema.names
    assert ids(ordered) == [0, 4, 2, 5, 3, 1] and ids(ordered.select("id").limit(2)) == [0, 4]
    ranked = table.window(qe.row_number().alias("r"), partition_by="s", order_by=["l", "id"]).select("id", "r").sort("id")
    assert pa.table(ranked.collect())["r"].to_pylist() == [1, 3, 1, 1, 2, 1]


def test_groups(session):
    grouped = pa.table(session.from_arrow(T).group_by("l", "g").agg(qe.count_rows().alias("c")).collect())
    assert sorted(map(repr, grouped.to_pylist())) == sorted(repr({"l": key, "g": g, "c": c}) for key, g, c in (([2], 0, 2), (None, 1, 1), ([1, None], 0, 1), ([], 1, 1), ([1], 1, 1)))
    distinct = pa.table(session.from_arrow(T).select("s", "l").distinct().collect())
    assert distinct.schema.equals(T.select(["s", "l"]).schema) and distinct.num_rows == 5


def test_comparisons(session):
    # Which part may be null is no difference between two values.
    mixed = pa.table({"i": pa.array([[1], [2, 3], None], pa.list_(pa.int32())), "a": [{"x": 1}] * 3, "b": [{"y": 1}] * 3,
                      "r": pa.array([[1], [2], [9]], pa.list_(pa.field("item", pa.int32(), nullable=False)))})
    session.register("mixed", mixed)
    r, i = qe.col("r"), qe.col("i")
    query = session.sql("SELECT * FROM mixed").select((r <= i).alias("a"), (i < r).alias("b"), qe.greatest(i, r).alias("c"), qe.least(i, r).alias("d"))
    assert pa.table(query.collect()).to_pydict() == {"a": [True, True, None], "b": [False, False, None], "c": [[1], [2, 3], [9]], "d": [[1], [2], [9]]}
    for expression in ("a < b", "i < a", "i < 1", "i BETWEEN 1 AND 2", "1 BETWEEN i AND i", "greatest(i, 1)"):
        with pytest.raises((TypeError, ValueError)):
            session.sql(f"SELECT {expression} FROM mixed").collect()


def test_fields_without_nulls_stay_so(session):
    kind = pa.struct([pa.field("a", pa.int32(), nullable=False), pa.field("t", pa.large_string(), nullable=False)])
    session.register("required", pa.table({"g": [1, 1, 2], "v": pa.array([{"a": 2, "t": "x"}, {"a": 1, "t": "y"}, None], kind)}))
    for query, expected in (("SELECT g, min(v) AS v FROM required GROUP BY g ORDER BY g", [{"a": 1, "t": "y"}, None]),
                            ("SELECT v, count(*) AS c FROM required GROUP BY v ORDER BY v", [{"a": 1, "t": "y"}, {"a": 2, "t": "x"}, None])):
        result = pa.table(session.sql(query).collect())
        result.validate(full=True)
        values = result["v"].combine_chunks()
        assert values.type == kind and values.to_pylist() == expected
        assert values.field("a").null_count == values.field("t").null_count == 0
    # A field of a struct that is NULL is NULL, also where the field alone has no nulls.
    fields = pa.table(session.sql("SELECT (v).a AS a, (v).t AS t FROM required").collect())
    assert fields.to_pydict() == {"a": [2, 1, None], "t": ["x", "y", None]}
    table = session.sql("SELECT * FROM t")
    for query in (table.select(qe.col("l").max().alias("a"), qe.col("l").min()), table.group_by("g").agg(qe.col("l").max().alias("a"), qe.col("l").min())):
        got = pa.table(query.collect())
        assert got.column_names[-2:] == ["a", "min(l)"] and got["a"].type == got["min(l)"].type == pa.list_(pa.int32())


def test_every_nan_becomes_the_same_one(session):
    # A plain key and a list do the same, also for a value that is alone in its group.
    bits = struct.pack("<3Q", 0x7FF8000000000001, 0xFFF8000000000000, 0x7FF0000000000001)
    nan = pa.Array.from_buffers(pa.float64(), 3, [None, pa.py_buffer(bits)])
    session.register("nan", pa.table({"x": nan, "l": pa.ListArray.from_arrays(pa.array([0, 1, 2, 3], pa.int32()), nan)}))
    for query in ("SELECT DISTINCT x AS v FROM nan", "SELECT l[1] AS v FROM (SELECT DISTINCT l FROM nan)"):
        values = pa.table(session.sql(query).collect())["v"].to_pylist()
        assert [struct.pack("<d", v) for v in values] == [struct.pack("<d", math.nan)]


def test_no_name_finds_the_columns_of_the_keys(session):
    for name in ("_key_0", "_key_0_", "_key_1", ""):
        for key, other in (("l", qe.count_rows()), ("g", qe.col("l").count_distinct())):
            for aggregate in (qe.col(name).any_value(), qe.col(name).sum()):
                with pytest.raises(ValueError, match=f"unknown field: {name}$"):
                    session.from_arrow(T).group_by(key).agg(other.alias("c"), aggregate.alias("k"))
    # MIN of a list reads a column with this name.
    for name in ("_key_0", "_key_1"):
        for expression in (qe.col(name), qe.col(name).any_value()):
            with pytest.raises(ValueError, match=f"unknown field: {name}"):
                session.sql("SELECT * FROM t").select(qe.col("l").min().alias("a"), expression.alias("b"))
    with pytest.raises(ValueError, match="unknown field: _key_9"):
        session.from_arrow(T).select("id", "l").sort("l").select("_key_9")
    table = pa.table({"_key_0": [1, 1, 2], "l": [[1], [1], [2]], "_key_1": [[5], [6], [6]], "_key_0_": [7, 8, 9]})
    out = session.from_arrow(table).group_by("l", "_key_1").agg(
        qe.col("_key_0").sum().alias("a"), qe.col("_key_0_").sum().alias("b"), qe.col("_key_1").count_distinct().alias("c"))
    got = pa.table(out.collect())
    assert got.column_names == ["l", "_key_1", "a", "b", "c"]
    assert sorted(tuple(row.values()) for row in got.to_pylist()) == [([1], [5], 1, 7, 1), ([1], [6], 1, 8, 1), ([2], [6], 2, 9, 1)]


def test_a_limit_goes_to_the_sort_only_where_that_pays():
    assert "sort [_key_2 asc nulls last] -> limit 3 -> select [id]" in qe.Session(make_runtime()).sql("SELECT id FROM t ORDER BY l LIMIT 3", tables={"t": T.select(["id", "l"])}).explain()
    table = pa.table({"i": range(50), "k": [i * 7 % 50 for i in range(50)], "l": [[i * 7 % 50, i] for i in range(50)]})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        for key, limit, operators in (("l", 10, {"TopK"}), ("l", 2048, {"TopK"}), ("l", 2049, {"Sort", "Limit"}), ("k", 10, {"Sort", "Limit"})):
            result = session.sql(f"SELECT i FROM (SELECT i, {key} FROM t ORDER BY {key}) q LIMIT {limit}", tables={"t": table}).collect(profile=True)
            assert pa.table(result)["i"].to_pylist() == sorted(range(50), key=lambda i: i * 7 % 50)[:limit]
            assert {op["name"] for op in result.profile.operators} & {"Sort", "TopK", "Limit"} == operators, (key, limit)
