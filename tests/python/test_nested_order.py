# SPDX-License-Identifier: MIT
"""Lists, structs and maps in ORDER BY, in the keys of windows, and in MIN and MAX, compared with DuckDB."""

import math

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime
from test_nested_group_keys import TYPES, make, same

T = make(11, 400)


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=50)))
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        yield con


def compare(session, duck, query):
    result = pa.table(session.sql(query).collect())
    result.validate(full=True)
    expected = duck.sql(query).to_arrow_table()
    assert [f.type for f in result.schema] == [f.type for f in expected.schema]
    # repr, because NaN is not equal to itself
    assert [repr([same(v) for v in r.values()]) for r in result.to_pylist()] == [
        repr([same(v) for v in r.values()]) for r in expected.to_pylist()]  # fmt: skip


@pytest.mark.parametrize("key", TYPES)
@pytest.mark.parametrize(
    "query",
    [
        "SELECT id, {k} FROM t ORDER BY {k}, id",
        "SELECT id FROM t ORDER BY g DESC, {k} DESC NULLS FIRST, id",
        "SELECT id FROM t ORDER BY {k} NULLS FIRST, id DESC LIMIT 20 OFFSET 7",
        "SELECT id, rank() OVER (ORDER BY {k}) AS r, dense_rank() OVER (ORDER BY {k} DESC) AS d FROM t ORDER BY id",
        "SELECT id, CAST(sum(id) OVER (PARTITION BY {k} ORDER BY id) AS BIGINT) AS s, count(*) OVER (PARTITION BY g, {k}) AS c FROM t ORDER BY id",
        "SELECT id, lag({k}) OVER (PARTITION BY g ORDER BY {k}, id) AS p FROM t ORDER BY id",
        "SELECT DISTINCT ON ({k}) id FROM t ORDER BY {k}, id",
        "SELECT min({k}) AS a, max({k}) AS b, count({k}) AS c FROM t",
        "SELECT id % 50 AS k, min({k}) AS a, max({k}) AS b, min(id) AS c FROM t GROUP BY k ORDER BY k",
        "SELECT id, min({k}) OVER (PARTITION BY g) AS a, max({k}) OVER (ORDER BY id) AS b FROM t ORDER BY id",
        "SELECT id, max({k}) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) AS a FROM t ORDER BY id",
    ],
)
def test_every_type(session, duck, key, query):
    compare(session, duck, query.format(k=key))


@pytest.mark.parametrize(
    "query",
    [
        "SELECT DISTINCT l FROM t ORDER BY l",
        "SELECT l, count(*) AS c FROM t GROUP BY l ORDER BY l DESC",
        "SELECT l, count(*) AS c FROM t GROUP BY l ORDER BY c DESC, l LIMIT 5",
        "SELECT l FROM t UNION SELECT l FROM t WHERE g = 1 ORDER BY l",
        "SELECT id, s FROM t ORDER BY s.p, s.l, id",
        "SELECT id FROM t ORDER BY CASE WHEN g = 1 THEN l END, id",
        "SELECT id, l AS k, l AS m FROM t ORDER BY k, m DESC, id",
        "SELECT * FROM (SELECT id, l FROM t ORDER BY l, id LIMIT 30) ORDER BY id",
        "SELECT id FROM t WHERE g = 0 ORDER BY l, t, s, id",
        "SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY g ORDER BY l, id) AS r FROM t) WHERE r <= 3 ORDER BY id",
        "SELECT id, first_value(id) OVER (PARTITION BY s ORDER BY l, id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS f FROM t ORDER BY id",
        "SELECT id, count(*) OVER (ORDER BY l RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS c FROM t ORDER BY id",
        "SELECT id FROM t ORDER BY l LIMIT 0",
        "SELECT min(l) AS a, max(s) AS b, min(l) AS c, max(id) AS d, any_value(g) IS NULL AS e FROM t",
        "SELECT min(l) FILTER (WHERE g = 1) AS a, max(l) FILTER (WHERE id < 0) AS b FROM t",
        "SELECT min(l) AS a, max(s) AS b FROM t WHERE false",
        "SELECT g, min(l) AS a FROM t WHERE l IS NULL GROUP BY g ORDER BY g",
        "SELECT l, max(s) AS a, min(l) AS b FROM t GROUP BY l ORDER BY l",
        "SELECT g, count(DISTINCT l) AS a, min(l) AS b, max(t) AS c FROM t GROUP BY g ORDER BY g",
        "SELECT g, string_agg(CAST(id AS VARCHAR), ',' ORDER BY id) AS a, max(l) AS b FROM t GROUP BY g ORDER BY g",
        "SELECT g, max(l) AS a FROM t GROUP BY g HAVING len(max(l)) >= 0 ORDER BY max(l), g",
        "SELECT len(max(t)) AS a, max(s.p) AS b, max(s).x AS c FROM t",
        "SELECT g, max(l) AS a FROM t GROUP BY GROUPING SETS ((g), ()) ORDER BY g",
        "SELECT id, max(l) OVER (PARTITION BY s ORDER BY t, id) AS a, min(l) OVER (PARTITION BY s ORDER BY t, id) AS b FROM t ORDER BY id",
        "SELECT id FROM t WHERE id IN (SELECT max(id) FROM t GROUP BY l) ORDER BY id",
        "SELECT o.id, (SELECT max(i.l) FROM t AS i WHERE i.g = o.g AND i.id < 90) AS a FROM t AS o WHERE o.id < 20 ORDER BY o.id",
    ],
)
def test_statements(session, duck, query):
    compare(session, duck, query)


def test_the_values_stay_as_they_are(session):
    # The keys take -0.0 for 0.0, but a sort returns its input.
    values = [[-0.0], [0.0, 1.0], [-0.0, 1.0], [1.0], [0.0]]
    session.register("zero", pa.table({"i": range(5), "l": values}))
    result = pa.table(session.sql("SELECT i, l FROM zero ORDER BY l, i").collect())
    assert result["i"].to_pylist() == [0, 4, 1, 2, 3]
    assert [math.copysign(1, row[0]) for row in result["l"].to_pylist()] == [-1, 1, 1, -1, 1]


def test_python_queries(session, duck):
    table = session.sql("SELECT * FROM t")
    want = duck.sql("SELECT id FROM t ORDER BY l DESC NULLS LAST, s NULLS LAST, id").to_arrow_table()["id"].to_pylist()
    ordered = table.sort("l", "s", "id", descending=[True, False, False])
    assert list(ordered.schema.names) == T.schema.names
    assert pa.table(ordered.collect())["id"].to_pylist() == want
    assert pa.table(ordered.select("id").limit(9).collect())["id"].to_pylist() == want[:9]
    ranked = table.window(qe.row_number().alias("r"), partition_by="m", order_by=["d", "id"]).select("id", "r").sort("id")
    query = "SELECT id, row_number() OVER (PARTITION BY m ORDER BY d, id) AS r FROM t ORDER BY id"
    assert pa.table(ranked.collect()).to_pylist() == duck.sql(query).to_arrow_table().to_pylist()


def test_the_least_value_keeps_its_type(session):
    kind = pa.struct([pa.field("a", pa.int32(), nullable=False), pa.field("t", pa.large_string(), nullable=False)])
    session.register("required", pa.table({"g": [1, 1, 2], "v": pa.array([{"a": 2, "t": "x"}, {"a": 1, "t": "y"}, None], kind)}))
    result = pa.table(session.sql("SELECT g, min(v) AS v FROM required GROUP BY g ORDER BY g").collect())
    result.validate(full=True)
    assert result.schema.field("v").type == kind and result["v"].to_pylist() == [{"a": 1, "t": "y"}, None]
    assert result["v"].combine_chunks().field("a").null_count == 0
    table = session.sql("SELECT * FROM t")
    for query in (table.select(qe.col("l").max().alias("a"), qe.col("l").min()), table.group_by("g").agg(qe.col("l").max().alias("a"), qe.col("l").min())):
        got = pa.table(query.collect())
        assert got.column_names[-2:] == ["a", "min(l)"] and got["a"].type == got["min(l)"].type == TYPES["l"]
        assert got["min(l)"].to_pylist() == [[]] * got.num_rows


def test_only_the_first_rows_are_kept(session):
    assert "sort [_key_2 asc nulls last] -> limit 3 -> select [id]" in session.sql("SELECT id FROM t ORDER BY l LIMIT 3").explain()


def test_no_name_finds_the_key(session):
    for name in ("_key_2", "_key_9"):
        with pytest.raises(ValueError, match="unknown"):
            session.sql(f"SELECT id FROM t ORDER BY l, {name}")
    # MIN of a list reads a column with this name.
    for name in ("_key_0", "_key_1"):
        for expression in (qe.col(name), qe.col(name).any_value()):
            with pytest.raises(ValueError, match=f"unknown field: {name}"):
                session.sql("SELECT * FROM t").select(qe.col("l").min().alias("a"), expression.alias("b"))
    with pytest.raises(ValueError, match="unknown field: _key_9"):
        session.from_arrow(T).select("id", "l").sort("l").select("_key_9")


def test_a_range_of_distances_needs_a_number(session):
    with pytest.raises((ValueError, TypeError), match="RANGE"):
        session.sql("SELECT count(*) OVER (ORDER BY l RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t").collect()


def test_a_sort_can_spill(tmp_path):
    n = 20_000
    table = pa.table({"l": pa.array([[(i * 7919) % n, i] for i in range(n)], pa.list_(pa.int64())), "i": range(n)})
    with make_runtime(cpu_threads=2, io_threads=2, spill_directory=str(tmp_path)) as runtime:
        with qe.Session(runtime, query_memory_limit=3 << 20) as session:
            session.register("big", table)
            rows, last = 0, -1
            with session.sql("SELECT l[1] AS f, i FROM big ORDER BY l").stream() as batches:
                for batch in batches:
                    values = pa.record_batch(batch)["f"].to_pylist()
                    assert values == list(range(last + 1, last + 1 + len(values)))
                    rows, last = rows + len(values), values[-1]
            assert rows == n
        assert runtime.stats()["total_spilled_bytes"] > 0


def test_a_grouping_with_min_can_spill(tmp_path):
    n = 20_000
    table = pa.table({"k": [i % 5_000 for i in range(n)], "l": pa.array([[i % 7, i] for i in range(n)], pa.list_(pa.int64()))})
    with make_runtime(cpu_threads=2, io_threads=2, spill_directory=str(tmp_path)) as runtime:
        with qe.Session(runtime, query_memory_limit=3 << 20) as session:
            session.register("big", table)
            got = pa.table(session.sql("SELECT k, min(l) AS a, max(l) AS b FROM big GROUP BY k").collect()).sort_by("k")
            want = [sorted([i % 7, i] for i in range(k, n, 5_000)) for k in range(5_000)]
            assert got["a"].to_pylist() == [v[0] for v in want] and got["b"].to_pylist() == [v[-1] for v in want]
        assert runtime.stats()["total_spilled_bytes"] > 0


def test_a_column_that_can_fail_is_computed_only_where_it_is_read(session):
    table = pa.table({"x": [15, 16, 17, 18, 19], "g": [1, 1, 1, 2, 2]})
    rows = "(SELECT x, g, 100 % (x - 17) AS r FROM u) q"  # An error for 17.
    for select, want in ((f"max(CASE WHEN x > 17 THEN r END) AS a, min(struct_pack(a := x)) AS b FROM {rows}", [{"a": 0, "b": {"a": 15}}]),
                         (f"sum(r) FILTER (WHERE x <> 17) AS a, max(struct_pack(a := g, b := x)) AS b FROM {rows}", [{"a": 0, "b": {"a": 2, "b": 19}}]),
                         (f"g, max(CASE WHEN x > 17 THEN r END) AS a, min(struct_pack(a := x)) AS b FROM {rows} GROUP BY g ORDER BY g", [{"g": 1, "a": None, "b": {"a": 15}}, {"g": 2, "a": 0, "b": {"a": 18}}]),
                         (f"struct_pack(g := g) AS k, max(CASE WHEN x > 17 THEN r END) AS a FROM {rows} GROUP BY 1 ORDER BY 1", [{"k": {"g": 1}, "a": None}, {"k": {"g": 2}, "a": 0}])):
        assert pa.table(session.sql(f"SELECT {select}", tables={"u": table}).collect()).to_pylist() == want, select
    with pytest.raises(ValueError, match="invalid modulo"):
        session.sql(f"SELECT max(r) AS a, min(struct_pack(a := x)) AS b FROM {rows}", tables={"u": table}).collect()


def test_a_limit_goes_to_the_sort_only_where_that_pays():
    table = pa.table({"i": range(50), "k": [i * 7 % 50 for i in range(50)], "l": [[i * 7 % 50, i] for i in range(50)]})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        for key, limit, operators in (("l", 10, {"TopK"}), ("l", 2048, {"TopK"}), ("l", 2049, {"Sort", "Limit"}), ("k", 10, {"Sort", "Limit"})):
            result = session.sql(f"SELECT i FROM (SELECT i, {key} FROM t ORDER BY {key}) q LIMIT {limit}").collect(profile=True)
            assert pa.table(result)["i"].to_pylist() == sorted(range(50), key=lambda i: i * 7 % 50)[:limit]
            assert {op["name"] for op in result.profile.operators} & {"Sort", "TopK", "Limit"} == operators, (key, limit)
