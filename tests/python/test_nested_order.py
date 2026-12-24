# SPDX-License-Identifier: MIT
"""Lists, structs and maps in ORDER BY and in the keys of windows, compared with DuckDB."""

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
        "SELECT id, sum(id) OVER (PARTITION BY {k} ORDER BY id) AS s, count(*) OVER (PARTITION BY g, {k}) AS c FROM t ORDER BY id",
        "SELECT id, lag({k}) OVER (PARTITION BY g ORDER BY {k}, id) AS p FROM t ORDER BY id",
        "SELECT DISTINCT ON ({k}) id FROM t ORDER BY {k}, id",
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
    table = session.from_arrow(T)
    want = duck.sql("SELECT id FROM t ORDER BY l DESC NULLS LAST, s NULLS LAST, id").to_arrow_table()["id"].to_pylist()
    ordered = table.sort("l", "s", "id", descending=[True, False, False])
    assert list(ordered.schema.names) == T.schema.names
    assert pa.table(ordered.collect())["id"].to_pylist() == want
    assert pa.table(ordered.select("id").limit(9).collect())["id"].to_pylist() == want[:9]
    ranked = table.window(qe.row_number().alias("r"), partition_by="m", order_by=["d", "id"]).select("id", "r").sort("id")
    query = "SELECT id, row_number() OVER (PARTITION BY m ORDER BY d, id) AS r FROM t ORDER BY id"
    assert pa.table(ranked.collect()).to_pylist() == duck.sql(query).to_arrow_table().to_pylist()


def test_only_the_first_rows_are_kept(session):
    assert "sort [_key_2 asc nulls last] -> limit 3 -> select [id]" in session.sql("SELECT id FROM t ORDER BY l LIMIT 3").explain()


def test_no_name_finds_the_key(session):
    for name in ("_key_2", "_key_9"):
        with pytest.raises(ValueError, match="unknown"):
            session.sql(f"SELECT id FROM t ORDER BY l, {name}")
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
