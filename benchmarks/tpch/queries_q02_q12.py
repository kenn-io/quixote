"""TPC-H join and aggregate plans for Q02–Q12 (Q06 lives in queries.py)."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import quixote as qe
from quixote import col


def _tables(session: qe.Session, tables_dir: Path):
    def scan(table: str, *columns: str) -> qe.Query:
        return session.scan_parquet(tables_dir / f"{table}.parquet", columns=list(columns))

    return scan


def _region_nations(scan, name: str) -> qe.Query:
    region = scan("region", "r_regionkey", "r_name").filter(col("r_name") == name)
    nation = scan("nation", "n_nationkey", "n_regionkey", "n_name")
    return nation.join(region, left_on="n_regionkey", right_on="r_regionkey").select(
        "n_nationkey", "n_name"
    )


def _volume() -> qe.Expr:
    return col("l_extendedprice") * (Decimal("1") - col("l_discount"))


def _during(column: str, start: date, end: date) -> qe.Expr:
    return (col(column) >= start) & (col(column) < end)


def q02(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    parts = (
        scan("part", "p_partkey", "p_mfgr", "p_size", "p_type")
        .filter(
            (col("p_size") == qe.lit(15).cast(qe.Type.int32)) & col("p_type").ends_with("BRASS")
        )
        .select("p_partkey", "p_mfgr")
    )
    details = ("s_acctbal", "s_name", "s_address", "s_phone", "s_comment")
    suppliers = scan("supplier", "s_suppkey", "s_nationkey", *details).join(
        _region_nations(scan, "EUROPE"), left_on="s_nationkey", right_on="n_nationkey"
    )
    offers = (
        scan("partsupp", "ps_partkey", "ps_suppkey", "ps_supplycost")
        .join(parts, left_on="ps_partkey", right_on="p_partkey")
        .join(suppliers, left_on="ps_suppkey", right_on="s_suppkey")
    )
    minimum = offers.group_by("p_partkey").agg(col("ps_supplycost").min().alias("min_cost"))
    return (
        offers.join(
            minimum,
            left_on=["p_partkey", "ps_supplycost"],
            right_on=["p_partkey", "min_cost"],
            how="semi",
        )
        .select(
            "s_acctbal",
            "s_name",
            "n_name",
            "p_partkey",
            "p_mfgr",
            "s_address",
            "s_phone",
            "s_comment",
        )
        .sort(qe.SortKey("s_acctbal", descending=True), "n_name", "s_name", "p_partkey")
        .limit(100)
    )


def q03(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    cutoff = date(1995, 3, 15)
    customers = (
        scan("customer", "c_custkey", "c_mktsegment")
        .filter(col("c_mktsegment") == "BUILDING")
        .select("c_custkey")
    )
    orders = (
        scan("orders", "o_orderkey", "o_orderdate", "o_custkey", "o_shippriority")
        .filter(col("o_orderdate") < cutoff)
        .join(customers, left_on="o_custkey", right_on="c_custkey", how="semi")
    )
    lines = scan("lineitem", "l_orderkey", "l_shipdate", "l_extendedprice", "l_discount")
    return (
        lines.filter(col("l_shipdate") > cutoff)
        .join(orders, left_on="l_orderkey", right_on="o_orderkey")
        .group_by("l_orderkey", "o_orderdate", "o_shippriority")
        .agg(_volume().sum().alias("revenue"))
        .select("l_orderkey", "revenue", "o_orderdate", "o_shippriority")
        .sort(qe.SortKey("revenue", descending=True), "o_orderdate")
        .limit(10)
    )


def q04(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    orders = (
        scan("orders", "o_orderkey", "o_orderpriority", "o_orderdate")
        .filter(_during("o_orderdate", date(1993, 7, 1), date(1993, 10, 1)))
        .select("o_orderkey", "o_orderpriority")
    )
    late = (
        scan("lineitem", "l_orderkey", "l_commitdate", "l_receiptdate")
        .filter(col("l_commitdate") < col("l_receiptdate"))
        .select("l_orderkey")
    )
    return (
        late.join(orders, left_on="l_orderkey", right_on="o_orderkey")
        .group_by("o_orderpriority", "o_orderkey")
        .agg()
        .group_by("o_orderpriority")
        .agg(qe.count_rows().alias("order_count"))
        .sort("o_orderpriority")
    )


def q05(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    nations = _region_nations(scan, "ASIA")
    customers = scan("customer", "c_custkey", "c_nationkey").join(
        nations, left_on="c_nationkey", right_on="n_nationkey", how="semi"
    )
    orders = (
        scan("orders", "o_orderkey", "o_custkey", "o_orderdate")
        .filter(_during("o_orderdate", date(1994, 1, 1), date(1995, 1, 1)))
        .join(customers, left_on="o_custkey", right_on="c_custkey")
        .select("o_orderkey", "c_nationkey")
    )
    suppliers = scan("supplier", "s_suppkey", "s_nationkey").join(
        nations, left_on="s_nationkey", right_on="n_nationkey", how="semi"
    )
    return (
        scan("lineitem", "l_orderkey", "l_suppkey", "l_extendedprice", "l_discount")
        .join(orders, left_on="l_orderkey", right_on="o_orderkey")
        .join(
            suppliers,
            left_on=["l_suppkey", "c_nationkey"],
            right_on=["s_suppkey", "s_nationkey"],
        )
        .group_by("c_nationkey")
        .agg(_volume().sum().alias("revenue"))
        .join(nations, left_on="c_nationkey", right_on="n_nationkey")
        .group_by("n_name")
        .agg(col("revenue").sum().alias("revenue"))
        .sort(qe.SortKey("revenue", descending=True))
    )


def q07(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    nations = scan("nation", "n_nationkey", "n_name").filter(
        col("n_name").is_in(["FRANCE", "GERMANY"])
    )
    nations = nations.select("n_nationkey", (col("n_name") == "FRANCE").alias("in_france"))
    suppliers = (
        scan("supplier", "s_suppkey", "s_nationkey")
        .join(nations, left_on="s_nationkey", right_on="n_nationkey")
        .select("s_suppkey", col("in_france").alias("supplier_in_france"))
    )
    customers = (
        scan("customer", "c_custkey", "c_nationkey")
        .join(nations, left_on="c_nationkey", right_on="n_nationkey")
        .select("c_custkey", col("in_france").alias("customer_in_france"))
    )
    orders = (
        scan("orders", "o_orderkey", "o_custkey")
        .join(customers, left_on="o_custkey", right_on="c_custkey")
        .select("o_orderkey", "customer_in_france")
    )
    return (
        scan("lineitem", "l_shipdate", "l_orderkey", "l_suppkey", "l_extendedprice", "l_discount")
        .filter(_during("l_shipdate", date(1995, 1, 1), date(1997, 1, 1)))
        .join(suppliers, left_on="l_suppkey", right_on="s_suppkey")
        .join(orders, left_on="l_orderkey", right_on="o_orderkey")
        .filter(col("supplier_in_france") != col("customer_in_france"))
        .group_by("supplier_in_france", col("l_shipdate").year().alias("l_year"))
        .agg(_volume().sum().alias("revenue"))
        .select(
            qe.if_else(col("supplier_in_france"), "FRANCE", "GERMANY").alias("supp_nation"),
            qe.if_else(col("supplier_in_france"), "GERMANY", "FRANCE").alias("cust_nation"),
            "l_year",
            "revenue",
        )
        .sort("supp_nation", "cust_nation", "l_year")
    )


def q08(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    parts = (
        scan("part", "p_partkey", "p_type")
        .filter(col("p_type") == "ECONOMY ANODIZED STEEL")
        .select("p_partkey")
    )
    customers = (
        scan("customer", "c_custkey", "c_nationkey")
        .join(
            _region_nations(scan, "AMERICA"),
            left_on="c_nationkey",
            right_on="n_nationkey",
        )
        .select("c_custkey")
    )
    orders = (
        scan("orders", "o_orderkey", "o_orderdate", "o_custkey")
        .filter(_during("o_orderdate", date(1995, 1, 1), date(1997, 1, 1)))
        .join(customers, left_on="o_custkey", right_on="c_custkey")
        .select("o_orderkey", "o_orderdate")
    )
    suppliers = (
        scan("supplier", "s_suppkey", "s_nationkey")
        .join(
            scan("nation", "n_nationkey", "n_name"), left_on="s_nationkey", right_on="n_nationkey"
        )
        .select("s_suppkey", (col("n_name") == "BRAZIL").alias("in_brazil"))
    )
    items = (
        scan("lineitem", "l_partkey", "l_orderkey", "l_suppkey", "l_extendedprice", "l_discount")
        .join(parts, left_on="l_partkey", right_on="p_partkey")
        .select("l_orderkey", "l_suppkey", _volume().alias("volume"))
    )
    return (
        orders.join(items, left_on="o_orderkey", right_on="l_orderkey")
        .join(suppliers, left_on="l_suppkey", right_on="s_suppkey")
        .group_by(col("o_orderdate").year().alias("o_year"))
        .agg(
            qe.if_else(col("in_brazil"), col("volume"), 0).sum().alias("brazil"),
            col("volume").sum().alias("total"),
        )
        .select("o_year", (col("brazil") / col("total")).alias("mkt_share"))
        .sort("o_year")
    )


def q09(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    parts = (
        scan("part", "p_partkey", "p_name")
        .filter(col("p_name").contains("green"))
        .select("p_partkey")
    )
    suppliers = scan("supplier", "s_suppkey", "s_nationkey")
    costs = (
        scan("partsupp", "ps_partkey", "ps_suppkey", "ps_supplycost")
        .join(parts, left_on="ps_partkey", right_on="p_partkey", how="semi")
        .join(suppliers, left_on="ps_suppkey", right_on="s_suppkey")
        .select("ps_partkey", "ps_suppkey", "ps_supplycost", "s_nationkey")
    )
    profit = (
        scan(
            "lineitem",
            "l_partkey",
            "l_suppkey",
            "l_orderkey",
            "l_quantity",
            "l_extendedprice",
            "l_discount",
        )
        .join(costs, left_on=["l_partkey", "l_suppkey"], right_on=["ps_partkey", "ps_suppkey"])
        .select(
            "l_orderkey",
            "s_nationkey",
            (_volume() - col("ps_supplycost") * col("l_quantity")).alias("amount"),
        )
    )
    by_nation_key = (
        scan("orders", "o_orderkey", "o_orderdate")
        .join(profit, left_on="o_orderkey", right_on="l_orderkey")
        .group_by("s_nationkey", col("o_orderdate").year().alias("o_year"))
        .agg(col("amount").sum().alias("profit"))
    )
    return (
        by_nation_key.join(
            scan("nation", "n_nationkey", "n_name"), left_on="s_nationkey", right_on="n_nationkey"
        )
        .group_by(col("n_name").alias("nation"), "o_year")
        .agg(col("profit").sum().alias("sum_profit"))
        .sort("nation", qe.SortKey("o_year", descending=True))
    )


def q10(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    orders = (
        scan("orders", "o_orderkey", "o_custkey", "o_orderdate")
        .filter(_during("o_orderdate", date(1993, 10, 1), date(1994, 1, 1)))
        .select("o_orderkey", "o_custkey")
    )
    revenue = (
        scan("lineitem", "l_returnflag", "l_orderkey", "l_extendedprice", "l_discount")
        .filter(col("l_returnflag") == "R")
        .join(orders, left_on="l_orderkey", right_on="o_orderkey")
        .group_by("o_custkey")
        .agg(_volume().sum().alias("revenue"))
    )
    nations = scan("nation", "n_nationkey", "n_name")
    ranked = (
        scan("customer", "c_custkey", "c_nationkey")
        .join(revenue, left_on="c_custkey", right_on="o_custkey")
        .join(nations, left_on="c_nationkey", right_on="n_nationkey")
        .group_by("c_custkey")
        .agg(qe.count_rows().alias("dimension_rows"), col("revenue").max().alias("revenue"))
    )
    # Each singleton produces one result with its original revenue. Keep the top
    # twenty and every repeated key, whose full customer groups still need a sum.
    leaders = (
        ranked.filter(col("dimension_rows") == 1)
        .sort(qe.SortKey("revenue", descending=True)).limit(20)
        .select(col("c_custkey").alias("leader"))
    )
    possible = (
        ranked.join(leaders, left_on="c_custkey", right_on="leader", how="left")
        .filter((col("dimension_rows") > 1) | ~col("leader").is_null())
        .select("c_custkey", "revenue")
    )
    details = ("c_name", "c_acctbal", "c_address", "c_phone", "c_comment")
    customers = scan("customer", "c_custkey", "c_nationkey", *details)
    return (
        customers.join(possible, on="c_custkey")
        .join(nations, left_on="c_nationkey", right_on="n_nationkey")
        .group_by(
            "c_custkey", "c_name", "c_address", "c_phone", "c_comment", "n_name",
            (col("c_acctbal") * Decimal("100")).cast(qe.Type.int64).alias("balance_cents"),
        )
        .agg(col("c_acctbal").min().alias("c_acctbal"), col("revenue").sum().alias("revenue"))
        .select("c_custkey", "c_name", "revenue", "c_acctbal", "n_name", "c_address", "c_phone", "c_comment")
        .sort(qe.SortKey("revenue", descending=True)).limit(20)
    )


def q11(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    germany = scan("nation", "n_nationkey", "n_name").filter(col("n_name") == "GERMANY")
    suppliers = (
        scan("supplier", "s_suppkey", "s_nationkey")
        .join(germany, left_on="s_nationkey", right_on="n_nationkey", how="semi")
        .select("s_suppkey")
    )
    stock = (
        scan("partsupp", "ps_partkey", "ps_suppkey", "ps_availqty", "ps_supplycost")
        .join(suppliers, left_on="ps_suppkey", right_on="s_suppkey", how="semi")
        .select(
            "ps_partkey",
            (col("ps_supplycost") * col("ps_availqty").cast(qe.Type.decimal128(19, 0))).alias(
                "stock"
            ),
        )
    )
    total = stock.select(col("stock").sum().alias("total")).select(
        (col("total") * Decimal("0.0001")).alias("threshold")
    )
    return (
        stock.group_by("ps_partkey")
        .agg(col("stock").sum().alias("value"))
        .join(total, how="cross")
        .filter(col("value") > col("threshold"))
        .select("ps_partkey", "value")
        .sort(qe.SortKey("value", descending=True))
    )


def q12(session: qe.Session, tables_dir: Path) -> qe.Query:
    scan = _tables(session, tables_dir)
    lines = (
        scan("lineitem", "l_orderkey", "l_shipmode", "l_shipdate", "l_receiptdate", "l_commitdate")
        .filter(col("l_shipmode").is_in(["MAIL", "SHIP"]))
        .filter(_during("l_receiptdate", date(1994, 1, 1), date(1995, 1, 1)))
        .filter(
            (col("l_commitdate") < col("l_receiptdate")) & (col("l_shipdate") < col("l_commitdate"))
        )
        .select("l_orderkey", "l_shipmode")
    )
    high = col("o_orderpriority").is_in(["1-URGENT", "2-HIGH"])
    return (
        scan("orders", "o_orderkey", "o_orderpriority")
        .join(lines, left_on="o_orderkey", right_on="l_orderkey")
        .group_by("l_shipmode")
        .agg(
            qe.if_else(high, 1, 0).sum().alias("high_line_count"),
            qe.if_else(~high, 1, 0).sum().alias("low_line_count"),
        )
        # DuckDB writes the two HUGEINT sums as DOUBLE in the golden Parquet.
        .select(
            "l_shipmode",
            col("high_line_count").cast(qe.Type.float64).alias("high_line_count"),
            col("low_line_count").cast(qe.Type.float64).alias("low_line_count"),
        )
        .sort("l_shipmode")
    )
