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
        assert query.explain().replace("stream", "table") == want.explain()
        # Without the numbers of rows the order is another one.
        assert unknown.explain().replace("stream", "table") != want.explain()
        for each in (query, want, unknown):
            assert pa.table(each.collect()).to_pylist() == [{"n": 30_000}]
