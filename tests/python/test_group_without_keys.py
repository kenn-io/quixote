# SPDX-License-Identifier: MIT
"""Without keys, all rows are one group: one row, also for an empty input."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TABLE = pa.table({
    "i": pa.array([3, 1, None, 1, 7], pa.int64()),
    "f": pa.array([1.5, 2.5, None, 0.5, 4.0]),
    "s": pa.array(["b", None, "a", "b", "c"]),
    "l": pa.array([[1], [], None, [1], [2, None]], pa.list_(pa.int64())),
})
INPUTS = {
    "all": lambda q: (q, "t"),
    "filtered": lambda q: (q.filter(qe.col("i") > 1), "(FROM t WHERE i > 1)"),
    "computed": lambda q: (q.select((qe.col("i") * 2).alias("i"), "f", "s", "l"), "(SELECT i * 2 AS i, f, s, l FROM t)"),
    "sorted": lambda q: (q.sort("f").limit(2), "(FROM t ORDER BY f LIMIT 2)"),
    "grouped": lambda q: (q.group_by("s").agg(qe.col("i").sum().alias("i"), qe.col("f").max().alias("f"), qe.col("l").max().alias("l")),
                          "(SELECT s, sum(i) AS i, max(f) AS f, max(l) AS l FROM t GROUP BY s)"),
    "no rows": lambda q: (q.limit(0), "(FROM t LIMIT 0)"),
    "no row left": lambda q: (q.filter(qe.col("i") > 99), "(FROM t WHERE i > 99)"),
}
i, f, s, l = map(qe.col, "ifsl")
AGGREGATES = {
    "count(*)": [qe.count_rows()],
    "count(i)": [i.count()],
    "sum(i), avg(f)": [i.sum(), f.avg()],
    "min(s), max(l)": [s.min(), l.max()],
    "stddev(f), median(f)": [f.stddev(), f.median()],
    "any_value(1)": [qe.lit(1).any_value()],
    "count(DISTINCT i)": [i.count_distinct()],
    "count(DISTINCT s), count(DISTINCT l), count(*), sum(i)": [s.count_distinct(), l.count_distinct(), qe.count_rows(), i.sum()],
}


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", TABLE)
        yield session


@pytest.mark.parametrize("rows", INPUTS)
def test_one_group_of_all_rows(session, rows):
    query, source = INPUTS[rows](session.sql("FROM t"))
    for sql, aggregates in AGGREGATES.items():
        values = [value.alias(f"c{n}") for n, value in enumerate(aggregates)]
        want = pa.table(session.sql(f"SELECT {sql} FROM {source}").collect())
        assert want.num_rows == 1
        for grouped in (query.group_by().agg(*values), query.group_by([], values), query.select(*values)):
            got = pa.table(grouped.collect())
            got.validate(full=True)
            assert got.schema.types == want.schema.types
            assert [list(row.values()) for row in got.to_pylist()] == [list(row.values()) for row in want.to_pylist()], sql


def test_values_in_order(session):
    query = session.sql("FROM t")
    for rows, first, listed in ((query, 1, [3, 1, None, 1, 7]), (query.limit(0), None, None)):
        got = pa.table(rows.group_by().agg(i.first(order_by="i").alias("first"), i.list_agg().alias("listed")).collect())
        assert got.to_pylist() == [{"first": first, "listed": listed}]


@pytest.mark.parametrize("values, message", [
    ([], "needs a key or an aggregate"),
    ([i], "must be reductions"),
    ([qe.count_rows(), i], "must be reductions"),
    ([i, i.count_distinct()], "must be reductions"),
    ([qe.lit(1)], "must be reductions"),
])
def test_only_aggregates(session, values, message):
    query = session.sql("FROM t")
    with pytest.raises(ValueError, match=message):
        query.group_by().agg(*values)
    with pytest.raises(ValueError, match=message):
        query.group_by([], values)


def test_a_column_beside_a_distinct_count(session):
    query = session.sql("FROM t")
    with pytest.raises(ValueError, match="cannot mix reductions and row expressions"):
        query.select(i, i.count_distinct())
    with pytest.raises(ValueError, match="must be reductions"):
        query.group_by("s").agg(i, i.count_distinct())
