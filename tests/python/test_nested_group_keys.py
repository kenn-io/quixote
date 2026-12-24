# SPDX-License-Identifier: MIT
"""Lists, structs and maps as keys of GROUP BY, DISTINCT and set operations, compared with DuckDB."""

from decimal import Decimal
import math
import random
import struct

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

PAIR = pa.struct([("a", pa.int32()), ("b", pa.string())])
TYPES = {
    "l": pa.list_(pa.int32()),
    "t": pa.list_(pa.string()),
    "f": pa.list_(pa.float64()),
    "d": pa.list_(pa.decimal128(9, 2)),
    "deep": pa.list_(pa.list_(pa.bool_())),
    "s": pa.struct([("x", pa.int64()), ("p", PAIR), ("l", pa.list_(pa.int8()))]),
    "ps": pa.list_(PAIR),
    "m": pa.map_(pa.string(), pa.int32()),
}


def value(rng, t, nullable=True):
    if nullable and rng.random() < 0.15:
        return None
    if pa.types.is_struct(t):
        return {f.name: value(rng, f.type) for f in t}
    if pa.types.is_map(t):
        return [(key, value(rng, t.item_type)) for key in rng.choice([[], ["a"], ["a", "b"], ["b", "a"]])]
    if pa.types.is_list(t):
        return [value(rng, t.value_type) for _ in range(rng.choice([0, 1, 1, 2]))]
    if pa.types.is_floating(t):
        return rng.choice([0.0, -0.0, 1.5, -1.5, math.nan, math.inf])
    if pa.types.is_decimal(t):
        return rng.choice([Decimal("0.01"), Decimal("-0.01"), Decimal("1234567.89")])
    if pa.types.is_boolean(t):
        return rng.random() < 0.5
    if pa.types.is_integer(t):
        return rng.choice([-128, -1, 0, 1])
    return rng.choice(["", "a", "a\0", "\1", "é", "long enough to be no small string"])


def make(seed, rows):
    rng = random.Random(seed)
    columns = {name: pa.array([value(rng, t) for _ in range(rows)], t) for name, t in TYPES.items()}
    ids = {"id": pa.array(range(rows), pa.int64()), "g": pa.array([i % 3 for i in range(rows)], pa.int32())}
    return pa.table({**ids, **columns}).slice(3)


T, U = make(1, 400), make(2, 90)


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        opened.register("u", U)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        con.register("u", U)
        yield con


def same(value):
    """A value to compare: -0.0 is 0.0, and which of the two stands for a group is open."""
    if isinstance(value, float):
        return "nan" if math.isnan(value) else value + 0.0
    if isinstance(value, dict):
        return {k: same(v) for k, v in value.items()}
    return [same(v) for v in value] if isinstance(value, (list, tuple)) else value


def rows(table):
    return sorted(repr([same(v) for v in row.values()]) for row in table.to_pylist())


def compare(session, duck, query):
    result = pa.table(session.sql(query).collect())
    result.validate(full=True)
    expected = duck.sql(query).to_arrow_table()
    assert [f.type for f in result.schema] == [f.type for f in expected.schema]
    assert rows(result) == rows(expected)


@pytest.mark.parametrize("key", TYPES)
@pytest.mark.parametrize(
    "query",
    [
        "SELECT {k}, count(*) AS c, min(id) AS i FROM t GROUP BY {k}",
        "SELECT DISTINCT {k} FROM t",
        "SELECT g, count(DISTINCT {k}) AS c FROM t GROUP BY g",
        "SELECT count(DISTINCT {k}) AS c, count(*) AS n FROM t",
        "SELECT {k} FROM t UNION SELECT {k} FROM u",
        "SELECT {k} FROM t INTERSECT SELECT {k} FROM u",
        "SELECT {k} FROM t EXCEPT ALL SELECT {k} FROM u",
    ],
)
def test_every_type(session, duck, key, query):
    compare(session, duck, query.format(k=key))


@pytest.mark.parametrize(
    "query",
    [
        "SELECT l, g, s, count(*) AS c FROM t GROUP BY g, l, s",
        "SELECT DISTINCT g, l, t FROM t WHERE id % 2 = 0",
        "SELECT count(*) AS c FROM t GROUP BY l",
        "SELECT l, count(*) AS c FROM t GROUP BY l HAVING count(*) > 5",
        "SELECT len(l) AS n, max(c) AS c FROM (SELECT l, count(*) AS c FROM t GROUP BY l) GROUP BY n",
        "SELECT l[1] AS x, k FROM (SELECT l, count(*) AS k FROM t GROUP BY l) WHERE l[1] IS NOT NULL",
        "SELECT s.p AS p, count(*) AS c FROM t GROUP BY s.p",
        "SELECT s.p.b AS b, count(*) AS c FROM t GROUP BY s.p.b",
        "SELECT s.x AS x, s.p.b AS b, count(*) AS c FROM t GROUP BY s",
        "SELECT S.X + 1 AS x, count(*) AS c FROM t GROUP BY t.s HAVING s.x = 1 OR s.p.a IS NULL",
        "SELECT struct_pack(g := g, l := l) AS k, count(*) AS c FROM t GROUP BY k",
        "SELECT CASE WHEN g = 1 THEN l END AS k, count(*) AS c FROM t GROUP BY k",
        "SELECT len(k) AS n, c FROM (SELECT map_keys(m) AS k, count(*) AS c FROM t GROUP BY k)",
        "SELECT l, count(DISTINCT s) AS a, count(DISTINCT id) AS b, count(DISTINCT t) AS c FROM t GROUP BY l",
        "SELECT g, count(DISTINCT l) AS a, count(DISTINCT l) AS b, count(DISTINCT s) AS c FROM t GROUP BY g",
        "SELECT l, count(DISTINCT l) AS a, max(g) AS s FROM t GROUP BY l",
        "SELECT count(DISTINCT l) FILTER (WHERE g = 1) AS a, count(DISTINCT l) AS b FROM t",
        "SELECT l, list(id ORDER BY id) AS ids FROM t GROUP BY l",
        "SELECT l, string_agg(CAST(id AS VARCHAR), ',' ORDER BY id) AS ids FROM t GROUP BY ALL",
        "SELECT l, s, count(*) AS c FROM t GROUP BY GROUPING SETS ((l), (s), ())",
        "SELECT l, g, count(*) AS c FROM t GROUP BY ROLLUP (g, l)",
        "SELECT t.l, count(*) AS c FROM t JOIN u ON t.g = u.g GROUP BY t.l",
        "SELECT count(*) AS c FROM (SELECT l, s FROM t UNION SELECT l, s FROM u)",
        "SELECT * FROM (SELECT l FROM t INTERSECT SELECT l FROM u) UNION ALL SELECT l FROM u",
        "WITH RECURSIVE a AS (SELECT l FROM t UNION SELECT l FROM u), b AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM b WHERE n < 3)"
        " SELECT l FROM a CROSS JOIN b",
        "SELECT l, count(*) AS c FROM t WHERE false GROUP BY l",
        "SELECT DISTINCT CASE WHEN id < 0 THEN l END AS l, g FROM t",
    ],
)
def test_statements(session, duck, query):
    compare(session, duck, query)


def test_a_field_needs_its_struct_as_a_key(session):
    for query in ("SELECT s.x FROM t GROUP BY l", "SELECT s.x FROM t GROUP BY s.p", "SELECT l FROM t GROUP BY l HAVING s.x = 1"):
        with pytest.raises(ValueError, match="column 's.x' must appear in the GROUP BY clause"):
            session.sql(query)


def test_zero_and_nan_have_one_form(session):
    # A plain key and a list do the same, also for a value that is alone in its group.
    session.register("zero", pa.table({"x": [-0.0, 1.0], "l": [[-0.0], [1.0]]}))
    for query in ("SELECT DISTINCT x AS v FROM zero ORDER BY v", "SELECT l[1] AS v FROM (SELECT DISTINCT l FROM zero) ORDER BY v"):
        values = pa.table(session.sql(query).collect())["v"].to_pylist()
        assert [math.copysign(1, v) for v in values] == [1, 1] and values == [0.0, 1.0]
    bits = struct.pack("<3Q", 0x7FF8000000000001, 0xFFF8000000000000, 0x7FF0000000000001)
    nan = pa.Array.from_buffers(pa.float64(), 3, [None, pa.py_buffer(bits)])
    session.register("nan", pa.table({"x": nan, "l": pa.ListArray.from_arrays(pa.array([0, 1, 2, 3], pa.int32()), nan)}))
    for query in ("SELECT DISTINCT x AS v FROM nan", "SELECT l[1] AS v FROM (SELECT DISTINCT l FROM nan)"):
        values = pa.table(session.sql(query).collect())["v"].to_pylist()
        assert [struct.pack("<d", v) for v in values] == [struct.pack("<d", math.nan)]


def test_python_queries(session, duck):
    grouped = session.from_arrow(T).group_by("l", "g").agg(qe.count_rows().alias("c"))
    assert rows(pa.table(grouped.collect())) == rows(duck.sql("SELECT l, g, count(*) AS c FROM t GROUP BY l, g").to_arrow_table())
    distinct = pa.table(session.from_arrow(T).select("s", "m").distinct().collect())
    assert distinct.schema.equals(T.select(["s", "m"]).schema)
    assert rows(distinct) == rows(duck.sql("SELECT DISTINCT s, m FROM t").to_arrow_table())


def test_no_query_reads_the_key_columns(session):
    for name in ("_key_0", "_key_0_", "_key_1", ""):
        for key, other in (("l", qe.count_rows()), ("g", qe.col("l").count_distinct())):
            for aggregate in (qe.col(name).any_value(), qe.col(name).sum()):
                with pytest.raises(ValueError, match=f"unknown field: {name}$"):
                    session.from_arrow(T).group_by(key).agg(other.alias("c"), aggregate.alias("k"))


def test_a_column_may_have_the_name_of_a_key_column(session):
    table = pa.table({"_key_0": [1, 1, 2], "l": [[1], [1], [2]], "_key_1": [[5], [6], [6]], "_key_0_": [7, 8, 9]})
    out = session.from_arrow(table).group_by("l", "_key_1").agg(
        qe.col("_key_0").sum().alias("a"), qe.col("_key_0_").sum().alias("b"), qe.col("_key_1").count_distinct().alias("c")
    )
    got = pa.table(out.collect())
    assert got.column_names == ["l", "_key_1", "a", "b", "c"]
    assert sorted(map(tuple, (r.values() for r in got.to_pylist()))) == [
        ([1], [5], 1, 7, 1), ([1], [6], 1, 8, 1), ([2], [6], 2, 9, 1)]  # fmt: skip


def test_required_fields_have_no_nulls(session):
    required = pa.struct([pa.field("a", pa.int32(), nullable=False), pa.field("t", pa.string(), nullable=False)])
    session.register("required", pa.table({"v": pa.array([{"a": 1, "t": "x"}, None, {"a": 1, "t": "x"}], required)}))
    result = pa.table(session.sql("SELECT v, count(*) AS c FROM required GROUP BY v").collect())
    result.validate(full=True)
    out = result["v"].combine_chunks()
    assert out.type == required and out.null_count == 1 and len(out) == 2
    assert out.field("a").null_count == out.field("t").null_count == 0


def test_keys_can_spill(tmp_path):
    n = 200_000
    table = pa.table({"l": pa.array([[i % 50_000, 7, None] for i in range(n)], pa.list_(pa.int64())), "i": range(n)})
    with make_runtime(cpu_threads=4, io_threads=2, spill_directory=str(tmp_path)) as runtime:
        with qe.Session(runtime, query_memory_limit=24 << 20) as session:
            session.register("big", table)
            query = "SELECT count(*) AS n, sum(c) AS c, sum(l[1]) AS s FROM (SELECT l, count(*) AS c FROM big GROUP BY l)"
            result = pa.table(session.sql(query).collect())
            assert result.to_pylist() == [{"n": 50_000, "c": n, "s": 50_000 * 49_999 // 2}]
        assert runtime.stats()["total_spilled_bytes"] > 0
