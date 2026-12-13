"""Join choices for selective groups and the results of pruning join inputs."""
import os
from decimal import Decimal

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize(("predicate", "build_rows"), [
    ("count(*) > 4", 1),
    ("5 <= count(units)", 1),
    ("count(*) = 5", 1),
    ("count(distinct units) >= 5", 1),
    ("count(*) > 4 OR count(*) = 1", 2),
])
def test_join_builds_on_groups_requiring_many_rows(predicate, build_rows):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("sales", pa.table({
            "shop": [1, 1, 1, 1, 1, 2, 2, 3, 4, 5, 6, 7, 8, None],
            "units": [2, 1, 3, 4, 5, None, 3, 1, 2, 3, 4, 5, 6, 7],
        }))
        session.register("shops", pa.table({"id": [1, 2], "name": ["west", "east"]}), primary_key=["id"])
        result = session.sql(f"""
            SELECT name, total FROM shops JOIN (
                SELECT shop, sum(units) AS total FROM sales GROUP BY shop HAVING {predicate}
            ) AS totals ON shop = id
        """).collect(profile=True)
        assert pa.table(result).to_pydict() == {"name": ["west"], "total": [15]}
        join, = (op for op in result.profile.operators if op["name"] == "HashJoin")
        assert join["build_rows"] == build_rows


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize(("predicate", "statistics", "build_rows"), [
    ("sum(price) > 5.00", True, 1),
    ("5.001 <= sum(price)", True, 1),
    ("sum(price) = 12.5", True, 1),
    ("sum(price) > 5.00", False, 2),
    ("sum(price) < 20", True, 2),
])
def test_join_cost_uses_maximum_contribution_to_sum(tmp_path, predicate, statistics, build_rows):
    import pyarrow.parquet as pq

    path = tmp_path / "items.parquet"
    items = pa.table({
        "ref": [1, 1, 1, 1, 1, 2, 2, 3, 4, 5, 6, 7, 8, None],
        "price": pa.array([Decimal("2.50")] * 13 + [None], pa.decimal128(9, 2)),
    })
    pq.write_table(items, path, row_group_size=3, store_decimal_as_integer=True,
                   write_statistics=statistics)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("items", path)
        session.register("catalog", pa.table({"id": [1, 1], "label": ["a", "b"]}))
        result = session.sql(f"""
            SELECT label, total FROM catalog JOIN (
                SELECT ref, sum(price) AS total FROM items GROUP BY ref HAVING {predicate}
            ) AS totals ON id = ref ORDER BY label
        """).collect(profile=True)
        assert pa.table(result).to_pydict() == {
            "label": ["a", "b"], "total": [Decimal("12.50"), Decimal("12.50")],
        }
        join, = (op for op in result.profile.operators if op["name"] == "HashJoin")
        assert join["build_rows"] == build_rows


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_sparse_foreign_keys_in_a_star(tmp_path):
    import pyarrow.parquet as pq

    lines = pa.table({
        "invoice": [1, 1, 1, 101, 101, 101, 101, None],
        "sku": [1, 1, 1, 1, 1, 2, 2, 2],
    })
    path = tmp_path / "lines.parquet"
    pq.write_table(lines, path)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("lines", path)
        session.register("products", pa.table({"code": [1, 2], "active": [0, 1]}), primary_key=["code"])
        session.register("invoices", pa.table({"num": [1, 101], "label": ["a", "b"]}), primary_key=["num"])
        result = session.sql("""
            SELECT label, count(*) AS n FROM lines
            JOIN invoices ON invoice = num JOIN products ON code = sku
            WHERE active = 1 GROUP BY label
        """).collect()
        assert pa.table(result).to_pydict() == {"label": ["b"], "n": [2]}


@pytest.mark.parametrize(("how", "expected"), [
    ("inner", [(1, 1), (1, 1)]),
    ("left", [(1, 1), (1, 1), (2, None), (None, None)]),
    ("full", [(1, 1), (1, 1), (2, None), (None, None), (None, 3)]),
    ("semi", [(1,)]),
    ("anti", [(2,), (None,)]),
    ("right_semi", [(1,), (1,)]),
    ("right_anti", [(3,)]),
])
def test_projected_key_aliases_with_residual(how, expected):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        orders = session.from_arrow(pa.table({"ref": [1, 2, None], "price": [7, 1, 2]}))
        offers = session.from_arrow(pa.table({"code": [1, 1, 3], "bid": [1, 4, 8]}))
        left = orders.select("ref", "price", qe.col("ref").alias("a"))
        right = offers.select("code", "bid", qe.col("code").alias("b"))
        query = left.join(right, left_on="a", right_on="b", how=how, filter=qe.col("price") > qe.col("bid"))
        fields = ["ref", "code"]
        if how in ("semi", "anti"):
            fields = ["ref"]
        if how in ("right_semi", "right_anti"):
            fields = ["code"]
        rows = pa.table(query.select(*fields).collect())
        assert list(zip(*(rows[name].to_pylist() for name in fields))) == expected


@pytest.mark.parametrize("empty", [False, True])
def test_filtered_groups_in_cycle_and_uncorrelated_subquery(empty):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        events = pa.table({"site": [1, 1, 1, 2, 3, None], "value": [1, 2, 3, 7, None, 7]})
        session.register("events", events.slice(0, 0) if empty else events)
        session.register("sites", pa.table({"id": [1, 2, 3], "region": [10, 20, 30]}), primary_key=["id"])
        session.register("routes", pa.table({"dest": [1, 1, 1, 2, 3], "zone": [10, 10, 20, 20, 30]}))
        session.register("zones", pa.table({"code": [10, 20, 30], "name": ["aa", "ab", "bc"]}))
        rows = session.sql("""
            SELECT name, total FROM sites
            JOIN routes ON id = dest
            JOIN zones ON zone = code AND code = region
            JOIN (SELECT site, sum(value) AS total FROM events GROUP BY site
                  HAVING (count(*) >= 3 AND sum(value) BETWEEN 5 AND 8) OR max(value) = 7) AS g
              ON site = id
            WHERE name LIKE 'a%' AND id IN (SELECT site FROM events WHERE value IN (1, 7))
            ORDER BY name
        """).collect()
        assert pa.table(rows).to_pydict() == {
            "name": [] if empty else ["aa", "aa", "ab"],
            "total": [] if empty else [6, 6, 7],
        }


def test_selective_group_does_not_hide_unused_projection_error():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("events", pa.table({"site": [1, 1, 1, 2], "value": ["4", "5", "3", "bad"]}))
        session.register("sites", pa.table({"id": [1, 3]}))
        query = session.sql("""
            SELECT id FROM sites JOIN (
                SELECT site, sum(cast(value AS integer)) AS unused
                FROM events GROUP BY site HAVING count(*) >= 3
            ) AS totals ON id = site
        """)
        with pytest.raises(ValueError, match="invalid cast"):
            query.collect()
