# SPDX-License-Identifier: MIT
"""A table in memory that a query brings along says how many rows it has, so its joins get the order of a registered one."""

import polars
import pyarrow as pa
import pytest
from runtime_factory import make_runtime

import quixote as qe

QUERY = "SELECT count(*) AS n FROM small JOIN middle ON middle.s = small.id JOIN large ON large.m = middle.id"


def _tables():
    return {
        "large": pa.table({"m": [i % 3000 for i in range(60_000)]}),
        "middle": pa.table({"id": range(3000), "s": [i % 40 for i in range(3000)]}),
        "small": pa.table({"id": range(20)}),
    }


@pytest.mark.parametrize("make", [lambda table: table, polars.from_arrow], ids=["pyarrow", "polars"])
def test_joins_get_the_order_of_registered_tables(make):
    tables = _tables()
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as registered, qe.Session(runtime) as session:
        for name, table in tables.items():
            registered.register(name, table)
        want = registered.sql(QUERY)
        query = session.sql(QUERY, tables={name: make(table) for name, table in tables.items()})
        unknown = session.sql(QUERY, tables={name: table.to_reader() for name, table in tables.items()})
        assert query.explain().replace("scan", "table") == want.explain()
        # Without the numbers of rows the order is another one.
        assert unknown.explain().replace("stream", "table") != want.explain()
        for each in (query, want, unknown):
            assert pa.table(each.collect()).to_pylist() == [{"n": 30_000}]


@pytest.mark.parametrize("make", [lambda table: table, polars.from_arrow], ids=["pyarrow", "polars"])
@pytest.mark.parametrize(
    ("condition", "rows"),
    [("true", 3), ("false", 0), ("NULL", 0), ("1 = 2", 0), ("(SELECT count(*) > 2 FROM t)", 3), ("(SELECT max(v) > 9 FROM t)", 0)],
)
def test_conditions_that_need_no_column(make, condition, rows):
    table = make(pa.table({"k": pa.array(["a", "b", "a"]).dictionary_encode(), "v": [1, 2, 3]}))
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:

        def answer(query):
            return session.sql(query, tables={"t": table}).to_arrow().to_pylist()

        assert answer(f"SELECT count(*) AS n FROM t WHERE {condition}") == [{"n": rows}]
        assert answer(f"SELECT 7 AS x FROM t WHERE {condition}") == [{"x": 7}] * rows
        assert answer(f"SELECT k, count(*) AS n FROM t WHERE {condition} GROUP BY k ORDER BY k") == ([{"k": "a", "n": 2}, {"k": "b", "n": 1}] if rows else [])
        assert answer(f"SELECT k, 7 AS x FROM t WHERE {condition} LIMIT 0") == []
        assert answer(f"SELECT count(*) AS n FROM t WHERE {condition} LIMIT 0") == []


@pytest.mark.parametrize("condition", ["x.k < 90", "x.k < 60", "x.k < 10", "x.k <> 5"])
def test_a_condition_on_groups_is_tested_where_it_is_for_registered_tables(condition):
    # A copy of it for each row pays only if it drops many of them.
    rows = pa.table({"k": [i * 7919 % 100 for i in range(50_000)], "g": [i % 3 for i in range(50_000)]})
    keys = pa.table({"k": range(100)})
    query = f"SELECT count(*) AS c, sum(n) AS n FROM (SELECT k, g, count(*) AS n FROM f GROUP BY k, g) x JOIN d ON x.k = d.k WHERE {condition}"

    def filters(result):
        return [(op["rows_in"], op["rows_out"]) for op in result.profile.operators if op["name"] == "Filter"]

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as registered, qe.Session(runtime) as session:
        registered.register("f", rows)
        registered.register("d", keys)
        want = registered.sql(query).collect(profile=True)
        got = session.sql(query, tables={"f": rows, "d": keys}).collect(profile=True)
        assert filters(got) == filters(want) != []
        assert pa.table(got).equals(pa.table(want))
