"""Authoritative metadata for all 22 TPC-H queries."""
from dataclasses import dataclass

TPCH_TABLES: tuple[str, ...] = (
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier",
)

# The primary keys the TPC-H specification defines (clause 1.4.2). The SQL
# benchmark declares them to Quixote, which does not check them.
TPCH_PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "customer": ("c_custkey",),
    "lineitem": ("l_orderkey", "l_linenumber"),
    "nation": ("n_nationkey",),
    "orders": ("o_orderkey",),
    "part": ("p_partkey",),
    "partsupp": ("ps_partkey", "ps_suppkey"),
    "region": ("r_regionkey",),
    "supplier": ("s_suppkey",),
}


@dataclass(frozen=True)
class QuerySpec:
    query_id: int
    tables: tuple[str, ...]
    order_by: tuple[tuple[str, bool], ...]  # (column_name, descending)
    limit: int | None = None
    float_columns: tuple[str, ...] = ()


TPCH_SPECS: dict[int, QuerySpec] = {
    1: QuerySpec(
        query_id=1,
        tables=("lineitem",),
        order_by=(("l_returnflag", False), ("l_linestatus", False)),
        float_columns=("avg_qty", "avg_price", "avg_disc"),
    ),
    2: QuerySpec(
        query_id=2,
        tables=("part", "supplier", "partsupp", "nation", "region"),
        order_by=(("s_acctbal", True), ("n_name", False), ("s_name", False), ("p_partkey", False)),
        limit=100,
    ),
    3: QuerySpec(
        query_id=3,
        tables=("customer", "orders", "lineitem"),
        order_by=(("revenue", True), ("o_orderdate", False)),
        limit=10,
    ),
    4: QuerySpec(
        query_id=4,
        tables=("orders", "lineitem"),
        order_by=(("o_orderpriority", False),),
    ),
    5: QuerySpec(
        query_id=5,
        tables=("customer", "orders", "lineitem", "supplier", "nation", "region"),
        order_by=(("revenue", True),),
    ),
    6: QuerySpec(
        query_id=6,
        tables=("lineitem",),
        order_by=(),
    ),
    7: QuerySpec(
        query_id=7,
        tables=("supplier", "lineitem", "orders", "customer", "nation"),
        order_by=(("supp_nation", False), ("cust_nation", False), ("l_year", False)),
    ),
    8: QuerySpec(
        query_id=8,
        tables=("part", "supplier", "lineitem", "orders", "customer", "nation", "region"),
        order_by=(("o_year", False),),
        float_columns=("mkt_share",),
    ),
    9: QuerySpec(
        query_id=9,
        tables=("part", "supplier", "lineitem", "partsupp", "orders", "nation"),
        order_by=(("nation", False), ("o_year", True)),
    ),
    10: QuerySpec(
        query_id=10,
        tables=("customer", "orders", "lineitem", "nation"),
        order_by=(("revenue", True),),
        limit=20,
    ),
    11: QuerySpec(
        query_id=11,
        tables=("partsupp", "supplier", "nation"),
        order_by=(("value", True),),
    ),
    12: QuerySpec(
        query_id=12,
        tables=("orders", "lineitem"),
        order_by=(("l_shipmode", False),),
    ),
    13: QuerySpec(
        query_id=13,
        tables=("customer", "orders"),
        order_by=(("custdist", True), ("c_count", True)),
    ),
    14: QuerySpec(
        query_id=14,
        tables=("lineitem", "part"),
        order_by=(),
        float_columns=("promo_revenue",),
    ),
    15: QuerySpec(
        query_id=15,
        tables=("supplier", "lineitem"),
        order_by=(("s_suppkey", False),),
    ),
    16: QuerySpec(
        query_id=16,
        tables=("partsupp", "part", "supplier"),
        order_by=(("supplier_cnt", True), ("p_brand", False), ("p_type", False), ("p_size", False)),
    ),
    17: QuerySpec(
        query_id=17,
        tables=("lineitem", "part"),
        order_by=(),
        float_columns=("avg_yearly",),
    ),
    18: QuerySpec(
        query_id=18,
        tables=("customer", "orders", "lineitem"),
        order_by=(("o_totalprice", True), ("o_orderdate", False)),
        limit=100,
    ),
    19: QuerySpec(
        query_id=19,
        tables=("lineitem", "part"),
        order_by=(),
    ),
    20: QuerySpec(
        query_id=20,
        tables=("supplier", "nation", "partsupp", "part", "lineitem"),
        order_by=(("s_name", False),),
    ),
    21: QuerySpec(
        query_id=21,
        tables=("supplier", "lineitem", "orders", "nation"),
        order_by=(("numwait", True), ("s_name", False)),
        limit=100,
    ),
    22: QuerySpec(
        query_id=22,
        tables=("customer", "orders"),
        order_by=(("cntrycode", False),),
    ),
}
