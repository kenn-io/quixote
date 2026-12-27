"""TPC-H Q13–Q22 as lazy Quixote plans over the benchmark Parquet tables."""
from datetime import date
from decimal import Decimal
from pathlib import Path

import quixote as qe
from quixote import col


def _scan(session: qe.Session, tables: Path, table: str, *columns: str) -> qe.Query:
    return session.scan_parquet(tables / f"{table}.parquet", columns=list(columns))


def _revenue() -> qe.Expr:
    return col("l_extendedprice") * (Decimal("1") - col("l_discount"))


def _shipped(start: date, end: date) -> qe.Expr:
    return (col("l_shipdate") >= start) & (col("l_shipdate") < end)


def q13(session: qe.Session, tables: Path) -> qe.Query:
    customers = _scan(session, tables, "customer", "c_custkey")
    orders = (_scan(session, tables, "orders", "o_custkey", "o_orderkey", "o_comment")
              .filter(~col("o_comment").like("%special%requests%"))
              .group_by("o_custkey").agg(col("o_orderkey").count().alias("orders")))
    return (customers.join(orders, left_on="c_custkey", right_on="o_custkey", how="left")
            .select(qe.if_else(col("orders").is_null(), 0, col("orders")).alias("c_count"))
            .group_by("c_count").agg(qe.count_rows().alias("custdist"))
            .sort(qe.SortKey("custdist", descending=True), qe.SortKey("c_count", descending=True)))


def q14(session: qe.Session, tables: Path) -> qe.Query:
    lines = (_scan(session, tables, "lineitem", "l_partkey", "l_shipdate", "l_extendedprice", "l_discount")
             .filter(_shipped(date(1995, 9, 1), date(1995, 10, 1))))
    parts = _scan(session, tables, "part", "p_partkey", "p_type")
    percent = (Decimal("100.00") * col("promo")).cast(qe.Type.float64) / col("total").cast(qe.Type.float64)
    return (lines.join(parts, left_on="l_partkey", right_on="p_partkey")
            .select(qe.if_else(col("p_type").starts_with("PROMO"), _revenue(), 0).sum().alias("promo"),
                    _revenue().sum().alias("total"))
            .select(percent.alias("promo_revenue")))


def q15(session: qe.Session, tables: Path) -> qe.Query:
    revenue = (_scan(session, tables, "lineitem", "l_suppkey", "l_shipdate", "l_extendedprice", "l_discount")
               .filter(_shipped(date(1996, 1, 1), date(1996, 4, 1)))
               .group_by("l_suppkey").agg(_revenue().sum().alias("total_revenue")))
    maximum = revenue.select(col("total_revenue").max().alias("maximum"))
    leaders = revenue.join(maximum, left_on="total_revenue", right_on="maximum", how="semi")
    suppliers = _scan(session, tables, "supplier", "s_suppkey", "s_name", "s_address", "s_phone")
    return (suppliers.join(leaders, left_on="s_suppkey", right_on="l_suppkey")
            .select("s_suppkey", "s_name", "s_address", "s_phone", "total_revenue").sort("s_suppkey"))


def q16(session: qe.Session, tables: Path) -> qe.Query:
    keys = ("p_brand", "p_type", "p_size")
    parts = (_scan(session, tables, "part", "p_partkey", *keys)
             .filter((col("p_brand") != "Brand#45") & ~col("p_type").starts_with("MEDIUM POLISHED"))
             .filter(col("p_size").is_in([49, 14, 23, 45, 19, 3, 36, 9])))
    complaints = (_scan(session, tables, "supplier", "s_suppkey", "s_comment")
                  .filter(col("s_comment").like("%Customer%Complaints%")).select("s_suppkey"))
    return (_scan(session, tables, "partsupp", "ps_partkey", "ps_suppkey")
            .join(parts, left_on="ps_partkey", right_on="p_partkey")
            .join(complaints, left_on="ps_suppkey", right_on="s_suppkey", how="anti")
            .group_by(*keys, "ps_suppkey").agg()
            .group_by(*keys).agg(qe.count_rows().alias("supplier_cnt"))
            .sort(qe.SortKey("supplier_cnt", descending=True), *keys))


def q17(session: qe.Session, tables: Path) -> qe.Query:
    parts = (_scan(session, tables, "part", "p_partkey", "p_brand", "p_container")
             .filter((col("p_brand") == "Brand#23") & (col("p_container") == "MED BOX"))
             .select("p_partkey"))
    thresholds = (_scan(session, tables, "lineitem", "l_partkey", "l_quantity")
                  .join(parts, left_on="l_partkey", right_on="p_partkey", how="semi")
                  .group_by("l_partkey").agg(col("l_quantity").avg().alias("avg_qty")))
    lines = _scan(session, tables, "lineitem", "l_partkey", "l_quantity", "l_extendedprice")
    return (lines.join(thresholds, on="l_partkey")
            .filter(col("l_quantity").cast(qe.Type.float64) < 0.2 * col("avg_qty"))
            .select(col("l_extendedprice").sum().alias("total"))
            .select((col("total").cast(qe.Type.float64) / 7.0).alias("avg_yearly")))


def q18(session: qe.Session, tables: Path) -> qe.Query:
    total = "sum(l_quantity)"
    # Each order belongs to one customer. Keep its quantity through both joins.
    large_orders = (_scan(session, tables, "lineitem", "l_orderkey", "l_quantity")
                    .group_by("l_orderkey").agg(col("l_quantity").sum().alias(total))
                    .filter(col(total) > Decimal("300")))
    orders = _scan(session, tables, "orders", "o_orderkey", "o_custkey", "o_orderdate", "o_totalprice")
    customers = _scan(session, tables, "customer", "c_custkey", "c_name")
    qualifying = orders.join(large_orders, left_on="o_orderkey", right_on="l_orderkey")
    return (customers.join(qualifying, left_on="c_custkey", right_on="o_custkey")
            .select("c_name", "c_custkey", "o_orderkey", "o_orderdate", "o_totalprice", total)
            .sort(qe.SortKey("o_totalprice", descending=True), "o_orderdate").limit(100))


def q19(session: qe.Session, tables: Path) -> qe.Query:
    brand, container = col("p_brand"), col("p_container")
    size = col("p_size").cast(qe.Type.int64)
    small = (brand == "Brand#12") & (size <= 5) & container.is_in(["SM CASE", "SM BOX", "SM PACK", "SM PKG"])
    medium = (brand == "Brand#23") & (size <= 10) & container.is_in(["MED BAG", "MED BOX", "MED PKG", "MED PACK"])
    large = (brand == "Brand#34") & (size <= 15) & container.is_in(["LG CASE", "LG BOX", "LG PACK", "LG PKG"])
    parts = (_scan(session, tables, "part", "p_partkey", "p_brand", "p_container", "p_size")
             .filter((size >= 1) & (small | medium | large)).select("p_partkey", "p_brand"))
    qty = col("l_quantity")
    return (_scan(session, tables, "lineitem", "l_partkey", "l_quantity", "l_extendedprice", "l_discount",
                  "l_shipmode", "l_shipinstruct")
            .filter(col("l_shipmode").is_in(["AIR", "AIR REG"]) & (col("l_shipinstruct") == "DELIVER IN PERSON"))
            .join(parts, left_on="l_partkey", right_on="p_partkey")
            .filter(((brand == "Brand#12") & (qty >= Decimal("1")) & (qty <= Decimal("11")))
                    | ((brand == "Brand#23") & (qty >= Decimal("10")) & (qty <= Decimal("20")))
                    | ((brand == "Brand#34") & (qty >= Decimal("20")) & (qty <= Decimal("30"))))
            .select(_revenue().sum().alias("revenue")))


def _suppliers(session: qe.Session, tables: Path, nation: str, *columns: str) -> qe.Query:
    country = (_scan(session, tables, "nation", "n_nationkey", "n_name")
               .filter(col("n_name") == nation).select("n_nationkey"))
    return (_scan(session, tables, "supplier", "s_nationkey", "s_suppkey", *columns)
            .join(country, left_on="s_nationkey", right_on="n_nationkey", how="semi")
            .select("s_suppkey", *columns))


def q20(session: qe.Session, tables: Path) -> qe.Query:
    forest = (_scan(session, tables, "part", "p_partkey", "p_name")
              .filter(col("p_name").starts_with("forest")).select("p_partkey"))
    supply = (_scan(session, tables, "partsupp", "ps_partkey", "ps_suppkey", "ps_availqty")
              .join(forest, left_on="ps_partkey", right_on="p_partkey", how="semi")
              .join(_suppliers(session, tables, "CANADA", "s_name", "s_address"),
                    left_on="ps_suppkey", right_on="s_suppkey"))
    shipped = (_scan(session, tables, "lineitem", "l_partkey", "l_suppkey", "l_shipdate", "l_quantity")
               .filter(_shipped(date(1994, 1, 1), date(1995, 1, 1)))
               .join(forest, left_on="l_partkey", right_on="p_partkey", how="semi")
               .group_by("l_partkey", "l_suppkey").agg(col("l_quantity").sum().alias("qty")))
    available = col("ps_availqty").cast(qe.Type.decimal128(20, 0))
    return (shipped.join(supply, left_on=["l_partkey", "l_suppkey"], right_on=["ps_partkey", "ps_suppkey"])
            .filter(available > Decimal("0.5") * col("qty"))
            .group_by("ps_suppkey", "s_name", "s_address").agg()
            .select("s_name", "s_address").sort("s_name"))


def q21(session: qe.Session, tables: Path) -> qe.Query:
    country = (_scan(session, tables, "nation", "n_nationkey", "n_name")
               .filter(col("n_name") == "SAUDI ARABIA").select("n_nationkey"))
    suppliers = (_scan(session, tables, "supplier", "s_suppkey", "s_nationkey", "s_name")
                 .join(country, left_on="s_nationkey", right_on="n_nationkey")
                 .select("s_suppkey", "s_name"))
    orders = (_scan(session, tables, "orders", "o_orderkey", "o_orderstatus")
              .filter(col("o_orderstatus") == "F").select("o_orderkey"))
    lines = _scan(session, tables, "lineitem", "l_orderkey", "l_suppkey", "l_receiptdate", "l_commitdate")
    late = col("l_receiptdate") > col("l_commitdate")
    late_lines = (lines.filter(late).join(suppliers, left_on="l_suppkey", right_on="s_suppkey", how="semi")
                  .select("l_orderkey", "l_suppkey"))
    candidates = (orders.join(late_lines, left_on="o_orderkey", right_on="l_orderkey")
                  .select("l_orderkey", "l_suppkey"))
    # If two candidate suppliers are late, each is a late witness against the other.
    # One different late supplier therefore disqualifies every candidate on the order.
    eligible = (lines.join(candidates, on="l_orderkey", suffix="_candidate")
                .filter(col("l_suppkey") != col("l_suppkey_candidate"))
                .group_by("l_orderkey").agg(qe.if_else(late, 1, 0).max().alias("other_late"))
                .filter(col("other_late") == 0).select("l_orderkey"))
    return (candidates.join(eligible, on="l_orderkey", how="semi")
            .join(suppliers, left_on="l_suppkey", right_on="s_suppkey")
            .group_by("s_name").agg(qe.count_rows().alias("numwait"))
            .sort(qe.SortKey("numwait", descending=True), "s_name").limit(100))


def q22(session: qe.Session, tables: Path) -> qe.Query:
    customers = (_scan(session, tables, "customer", "c_custkey", "c_phone", "c_acctbal")
                 .select("c_custkey", col("c_phone").substr(1, 2).alias("cntrycode"), "c_acctbal")
                 .filter(col("cntrycode").is_in(["13", "31", "23", "29", "30", "18", "17"])))
    balance = col("c_acctbal")
    average = customers.filter(balance > Decimal("0")).select(balance.avg().alias("avg_balance"))
    ordered = _scan(session, tables, "orders", "o_custkey").group_by("o_custkey").agg()
    return (customers.join(average, how="cross").filter(balance.cast(qe.Type.float64) > col("avg_balance"))
            .join(ordered, left_on="c_custkey", right_on="o_custkey", how="anti")
            .group_by("cntrycode").agg(qe.count_rows().alias("numcust"), balance.sum().alias("totacctbal"))
            .sort("cntrycode"))
