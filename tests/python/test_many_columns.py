# SPDX-License-Identifier: MIT
"""Selects find columns by name, also when there are many and in any order."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module", params=[3, 40])
def table(request):
    names = [f"c{i}" for i in range(request.param)]
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({name: [i] for i, name in enumerate(names)}))
        yield names, session.sql("SELECT * FROM t")


def row(query):
    return [(name, column[0].as_py()) for name, column in zip(query.schema.names, query.collect().to_arrow().columns, strict=True)]


def test_columns_in_any_order(table):
    names, rows = table
    values = {name: i for i, name in enumerate(names)}
    last = names[-1]
    for order in (names, names[::-1], [last, names[0]], names[1:], [names[1]]):
        assert row(rows.select(*(qe.col(n) for n in order))) == [(n, values[n]) for n in order]
    # One column twice, and others around an expression.
    mixed = rows.select(qe.col(last).alias("a"), qe.col(last), (qe.col("c1") + 1).alias("b"), qe.col("c0").alias("c1"), qe.col("c2").alias("d"))
    assert row(mixed) == [("a", values[last]), (last, values[last]), ("b", 2), ("c1", 0), ("d", 2)]


def test_names_that_are_wrong(table):
    names, rows = table
    columns = [qe.col(n) for n in names]
    for wrong in ([*columns, qe.col("no")], [qe.col("no"), *columns], [qe.col("no").alias("c")]):
        with pytest.raises(ValueError, match="unknown field: no"):
            rows.select(*wrong)
    with pytest.raises(ValueError, match="duplicate output field: c1$"):
        rows.select(*columns, qe.col("c1"), qe.col("c0"))
