# SPDX-License-Identifier: MIT
"""<, <=, BETWEEN, GREATEST and LEAST of lists, structs and maps, compared with DuckDB."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime
from test_nested_group_keys import TYPES, make, same

T, U = make(21, 90), make(22, 60)


@pytest.fixture(scope="module", params=[1, 3])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=20)))
        opened.register("u", U)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        con.register("u", U)
        yield con


def rows(table):
    return [repr([same(v) for v in row.values()]) for row in table.to_pylist()]


@pytest.mark.parametrize("key", TYPES)
@pytest.mark.parametrize(
    "query",
    [
        "SELECT t.id, u.id AS o, t.{k} < u.{k} AS a, t.{k} <= u.{k} AS b, t.{k} > u.{k} AS c, t.{k} >= u.{k} AS d,"
        " t.{k} = u.{k} AS e FROM t, u ORDER BY 1, 2",
        "SELECT t.id, u.id AS o FROM t JOIN u ON t.g = u.g AND t.{k} < u.{k} ORDER BY 1, 2",
        "SELECT t.id FROM t WHERE NOT (t.{k} < t.{k}) AND t.{k} <= t.{k} ORDER BY 1",
        "SELECT t.id, u.id AS o, u.{k} BETWEEN t.{k} AND lag(t.{k}) OVER (ORDER BY t.id, u.id) AS a FROM t, u WHERE u.id < 20 ORDER BY 1, 2",
        "SELECT t.id, u.id AS o, greatest(t.{k}, u.{k}) AS a, least(t.{k}, u.{k}) AS b FROM t, u ORDER BY 1, 2",
    ],
)
def test_every_type(session, duck, key, query):
    query = query.format(k=key)
    result = pa.table(session.sql(query).collect())
    result.validate(full=True)
    assert rows(result) == rows(duck.sql(query).to_arrow_table())


def test_symmetric(session):
    result = pa.table(session.sql("SELECT l BETWEEN SYMMETRIC m AND k AS a, l BETWEEN m AND k AS b FROM"
                                  " (SELECT l, first_value(l) OVER (ORDER BY l DESC NULLS LAST) AS m,"
                                  " first_value(l) OVER (ORDER BY l) AS k FROM t WHERE l IS NOT NULL)").collect())  # fmt: skip
    assert result["a"].to_pylist() == [True] * result.num_rows and set(result["b"].to_pylist()) == {False}


def test_python(session):
    # Which part may be null is no difference between two values.
    session.register("mixed", pa.table({
        "i": pa.array([[1], [2, 3], None], pa.list_(pa.int32())), "a": pa.array([{"x": 1}] * 3), "b": pa.array([{"y": 1}] * 3),
        "r": pa.array([[1], [2], [9]], pa.list_(pa.field("item", pa.int32(), nullable=False)))}))  # fmt: skip
    r, i = qe.col("r"), qe.col("i")
    query = session.sql("SELECT * FROM mixed").select((r <= i).alias("a"), (i < r).alias("b"), qe.greatest(i, r).alias("c"), qe.least(i, r).alias("d"))
    assert pa.table(query.collect()).to_pylist() == [
        {"a": True, "b": False, "c": [1], "d": [1]}, {"a": True, "b": False, "c": [2, 3], "d": [2]}, {"a": None, "b": None, "c": [9], "d": [9]}]  # fmt: skip
    for expression in ("a < b", "i < a", "i < 1", "i BETWEEN 1 AND 2", "1 BETWEEN i AND i", "greatest(i, 1)"):
        with pytest.raises((TypeError, ValueError)):
            session.sql(f"SELECT {expression} FROM mixed").collect()


def test_list_values(session, duck):
    # Values that SQL writes, with parts that have no type of their own, among columns.
    for query in (
        "SELECT id FROM t WHERE l < [1, 0] ORDER BY id", "SELECT id, l > [NULL] AS a, l >= [] AS b FROM t ORDER BY id",
        "SELECT id, greatest(l, [0]) AS a, least(l, []) AS b FROM t ORDER BY id", "SELECT id FROM t WHERE l BETWEEN [] AND [0, 1] ORDER BY id",
        "SELECT id, coalesce(l, []) AS a FROM t ORDER BY a, id", "SELECT id FROM t ORDER BY [g, id % 7], id", "SELECT [g, NULL] AS k, count(*) AS c FROM t GROUP BY k ORDER BY k",
        "SELECT g, max({'a': id % 5, 'b': l}) AS a FROM t GROUP BY g ORDER BY g", "SELECT count(DISTINCT [g, 0]) AS a, min([g, id]) AS b FROM t",
        "SELECT id, rank() OVER (PARTITION BY [g] ORDER BY [id % 3]) AS a FROM t ORDER BY id", "SELECT [1, 2] < [1, 2.5] AS a, [] < [1] AS b, {'a': []} < {'a': [1]} AS c",
        "SELECT greatest({'x': 1}, {'y': 2}) AS a"):  # fmt: skip
        assert rows(pa.table(session.sql(query).collect())) == rows(duck.sql(query).to_arrow_table()), query


def test_an_error_in_a_part_stays_in_its_row(session):
    query = "SELECT id, CASE WHEN id < 5 THEN struct_pack(a := id) < struct_pack(a := 4) ELSE struct_pack(a := id % (g - g)) < struct_pack(a := id) END AS a FROM t"
    assert pa.table(session.sql(query + " WHERE id < 5 ORDER BY id").collect()).to_pylist() == [{"id": 3, "a": True}, {"id": 4, "a": False}]
    with pytest.raises(ValueError, match="zero"):
        session.sql(query).collect()
