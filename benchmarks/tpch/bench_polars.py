# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "polars==2.2.0",
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark Polars on Quixote's generated TPC-H Parquet datasets.

Usage:
  POLARS_MAX_THREADS=8 uv run --no-project benchmarks/tpch/bench_polars.py \\
    --data-dir build/tpch-data/sf1.0 --threads 8 --runs 5 --out polars-sf1.json

Executes hand-written Polars LazyFrame plans for TPC-H Q01-Q22 on the same
Parquet files, materializes each result as an Arrow table via `.to_arrow()`,
and checks every answer against the dataset's golden output.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable
from datetime import date
from decimal import Decimal
import os
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import first_run

def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--queries", help="Comma-separated query numbers, e.g. 1,6")
    parser.add_argument(
        "--engine",
        choices=("auto", "streaming", "in-memory"),
        default="auto",
        help="Polars collect engine (default: auto)",
    )
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    return parser.parse_args(argv)


def _configure_threads(threads: int) -> None:
    # Polars reads POLARS_MAX_THREADS once when the module is imported.
    os.environ["POLARS_MAX_THREADS"] = str(threads)


def _build_queries(pl, tables_dir: Path) -> dict[int, Callable[[], object]]:
    DEC4 = pl.Decimal(38, 4)
    DEC6 = pl.Decimal(38, 6)
    DEC2 = pl.Decimal(38, 2)

    def scan(name: str):
        return pl.scan_parquet(tables_dir / f"{name}.parquet")

    def volume():
        # Preserve exact scale-4 decimal multiplication matching SQL/DuckDB golden outputs.
        return pl.col("l_extendedprice").cast(DEC4) * (1 - pl.col("l_discount")).cast(DEC4)

    def sql_sum(expr, dtype=DEC4):
        # Polars returns 0 for sum() over zero rows; SQL ungrouped SUM returns NULL.
        return (
            pl.when(expr.count() > 0)
            .then(expr.sum().cast(dtype))
            .otherwise(pl.lit(None, dtype=dtype))
        )

    def q01():
        p = pl.col("l_extendedprice")
        d = pl.col("l_discount")
        t = pl.col("l_tax")
        return (
            scan("lineitem")
            .filter(pl.col("l_shipdate") <= date(1998, 9, 2))
            .with_columns((p.cast(DEC4) * (1 - d).cast(DEC4)).alias("_dp"))
            .group_by("l_returnflag", "l_linestatus")
            .agg(
                pl.col("l_quantity").sum().alias("sum_qty"),
                p.sum().alias("sum_base_price"),
                pl.col("_dp").sum().alias("sum_disc_price"),
                (pl.col("_dp").cast(DEC6) * (1 + t).cast(DEC6)).sum().alias("sum_charge"),
                pl.col("l_quantity").mean().alias("avg_qty"),
                p.mean().alias("avg_price"),
                d.mean().alias("avg_disc"),
                pl.len().cast(pl.Int64).alias("count_order"),
            )
            .sort("l_returnflag", "l_linestatus")
        )

    def q02():
        europe_nations = (
            scan("nation")
            .join(
                scan("region").filter(pl.col("r_name") == "EUROPE"),
                left_on="n_regionkey",
                right_on="r_regionkey",
            )
            .select("n_nationkey", "n_name")
        )
        suppliers = scan("supplier").join(
            europe_nations, left_on="s_nationkey", right_on="n_nationkey"
        )
        parts = (
            scan("part")
            .filter((pl.col("p_size") == 15) & pl.col("p_type").str.ends_with("BRASS"))
            .select("p_partkey", "p_mfgr")
        )
        offers = (
            scan("partsupp")
            .join(parts, left_on="ps_partkey", right_on="p_partkey")
            .join(suppliers, left_on="ps_suppkey", right_on="s_suppkey")
        )
        min_cost = offers.group_by("ps_partkey").agg(
            pl.col("ps_supplycost").min().alias("min_supplycost")
        )
        return (
            offers.join(
                min_cost,
                left_on=["ps_partkey", "ps_supplycost"],
                right_on=["ps_partkey", "min_supplycost"],
                how="semi",
            )
            .select(
                "s_acctbal",
                "s_name",
                "n_name",
                pl.col("ps_partkey").alias("p_partkey"),
                "p_mfgr",
                "s_address",
                "s_phone",
                "s_comment",
            )
            .sort(
                ["s_acctbal", "n_name", "s_name", "p_partkey"],
                descending=[True, False, False, False],
            )
            .head(100)
        )

    def q03():
        cutoff = date(1995, 3, 15)
        customers = (
            scan("customer")
            .filter(pl.col("c_mktsegment") == "BUILDING")
            .select("c_custkey")
        )
        orders = (
            scan("orders")
            .filter(pl.col("o_orderdate") < cutoff)
            .join(customers, left_on="o_custkey", right_on="c_custkey", how="semi")
            .select("o_orderkey", "o_orderdate", "o_shippriority")
        )
        return (
            scan("lineitem")
            .filter(pl.col("l_shipdate") > cutoff)
            .join(orders, left_on="l_orderkey", right_on="o_orderkey")
            .group_by("l_orderkey", "o_orderdate", "o_shippriority")
            .agg(volume().sum().alias("revenue"))
            .select("l_orderkey", "revenue", "o_orderdate", "o_shippriority")
            .sort(["revenue", "o_orderdate"], descending=[True, False])
            .head(10)
        )

    def q04():
        orders = (
            scan("orders")
            .filter(
                (pl.col("o_orderdate") >= date(1993, 7, 1))
                & (pl.col("o_orderdate") < date(1993, 10, 1))
            )
            .select("o_orderkey", "o_orderpriority")
        )
        late = (
            scan("lineitem")
            .filter(pl.col("l_commitdate") < pl.col("l_receiptdate"))
            .select("l_orderkey")
        )
        return (
            orders.join(late, left_on="o_orderkey", right_on="l_orderkey", how="semi")
            .group_by("o_orderpriority")
            .agg(pl.len().cast(pl.Int64).alias("order_count"))
            .sort("o_orderpriority")
        )

    def q05():
        asia = (
            scan("nation")
            .join(
                scan("region").filter(pl.col("r_name") == "ASIA"),
                left_on="n_regionkey",
                right_on="r_regionkey",
            )
            .select("n_nationkey", "n_name")
        )
        customers = scan("customer").join(
            asia, left_on="c_nationkey", right_on="n_nationkey", how="semi"
        ).select("c_custkey", "c_nationkey")
        orders = (
            scan("orders")
            .filter(
                (pl.col("o_orderdate") >= date(1994, 1, 1))
                & (pl.col("o_orderdate") < date(1995, 1, 1))
            )
            .join(customers, left_on="o_custkey", right_on="c_custkey")
            .select("o_orderkey", "c_nationkey")
        )
        suppliers = scan("supplier").join(
            asia, left_on="s_nationkey", right_on="n_nationkey", how="semi"
        ).select("s_suppkey", "s_nationkey")
        return (
            scan("lineitem")
            .join(orders, left_on="l_orderkey", right_on="o_orderkey")
            .join(
                suppliers,
                left_on=["l_suppkey", "c_nationkey"],
                right_on=["s_suppkey", "s_nationkey"],
            )
            .group_by("c_nationkey")
            .agg(volume().sum().alias("revenue"))
            .join(asia, left_on="c_nationkey", right_on="n_nationkey")
            .group_by("n_name")
            .agg(pl.col("revenue").sum().alias("revenue"))
            .sort("revenue", descending=True)
        )

    def q06():
        return (
            scan("lineitem")
            .filter(
                (pl.col("l_shipdate") >= date(1994, 1, 1))
                & (pl.col("l_shipdate") < date(1995, 1, 1))
                & (pl.col("l_discount") >= Decimal("0.05"))
                & (pl.col("l_discount") <= Decimal("0.07"))
                & (pl.col("l_quantity") < Decimal("24"))
            )
            .select(
                sql_sum(
                    pl.col("l_extendedprice").cast(DEC4)
                    * pl.col("l_discount").cast(DEC4),
                    DEC4,
                ).alias("revenue")
            )
        )

    def q07():
        nations = (
            scan("nation")
            .filter(pl.col("n_name").is_in(["FRANCE", "GERMANY"]))
            .select("n_nationkey", "n_name")
        )
        suppliers = (
            scan("supplier")
            .join(nations, left_on="s_nationkey", right_on="n_nationkey")
            .select("s_suppkey", pl.col("n_name").alias("supp_nation"))
        )
        customers = (
            scan("customer")
            .join(nations, left_on="c_nationkey", right_on="n_nationkey")
            .select("c_custkey", pl.col("n_name").alias("cust_nation"))
        )
        orders = (
            scan("orders")
            .join(customers, left_on="o_custkey", right_on="c_custkey")
            .select("o_orderkey", "cust_nation")
        )
        return (
            scan("lineitem")
            .filter(
                (pl.col("l_shipdate") >= date(1995, 1, 1))
                & (pl.col("l_shipdate") < date(1997, 1, 1))
            )
            .join(suppliers, left_on="l_suppkey", right_on="s_suppkey")
            .join(orders, left_on="l_orderkey", right_on="o_orderkey")
            .filter(pl.col("supp_nation") != pl.col("cust_nation"))
            .with_columns(
                pl.col("l_shipdate").dt.year().cast(pl.Int64).alias("l_year"),
                volume().alias("volume"),
            )
            .group_by("supp_nation", "cust_nation", "l_year")
            .agg(pl.col("volume").sum().alias("revenue"))
            .sort("supp_nation", "cust_nation", "l_year")
        )

    def q08():
        america = (
            scan("nation")
            .join(
                scan("region").filter(pl.col("r_name") == "AMERICA"),
                left_on="n_regionkey",
                right_on="r_regionkey",
            )
            .select("n_nationkey")
        )
        customers = (
            scan("customer")
            .join(america, left_on="c_nationkey", right_on="n_nationkey", how="semi")
            .select("c_custkey")
        )
        orders = (
            scan("orders")
            .filter(
                (pl.col("o_orderdate") >= date(1995, 1, 1))
                & (pl.col("o_orderdate") < date(1997, 1, 1))
            )
            .join(customers, left_on="o_custkey", right_on="c_custkey", how="semi")
            .select("o_orderkey", "o_orderdate")
        )
        parts = (
            scan("part")
            .filter(pl.col("p_type") == "ECONOMY ANODIZED STEEL")
            .select("p_partkey")
        )
        suppliers = (
            scan("supplier")
            .join(scan("nation").select("n_nationkey", "n_name"), left_on="s_nationkey", right_on="n_nationkey")
            .select("s_suppkey", (pl.col("n_name") == "BRAZIL").alias("in_brazil"))
        )
        items = (
            scan("lineitem")
            .join(parts, left_on="l_partkey", right_on="p_partkey", how="semi")
            .select("l_orderkey", "l_suppkey", volume().alias("volume"))
        )
        return (
            orders.join(items, left_on="o_orderkey", right_on="l_orderkey")
            .join(suppliers, left_on="l_suppkey", right_on="s_suppkey")
            .group_by(pl.col("o_orderdate").dt.year().cast(pl.Int64).alias("o_year"))
            .agg(
                pl.when(pl.col("in_brazil"))
                .then(pl.col("volume"))
                .otherwise(pl.lit(Decimal("0")).cast(DEC4))
                .sum()
                .cast(pl.Float64)
                .alias("brazil"),
                pl.col("volume").sum().cast(pl.Float64).alias("total"),
            )
            .select("o_year", (pl.col("brazil") / pl.col("total")).alias("mkt_share"))
            .sort("o_year")
        )

    def q09():
        parts = (
            scan("part")
            .filter(pl.col("p_name").str.contains("green", literal=True))
            .select("p_partkey")
        )
        suppliers = scan("supplier").select("s_suppkey", "s_nationkey")
        costs = (
            scan("partsupp")
            .join(parts, left_on="ps_partkey", right_on="p_partkey", how="semi")
            .join(suppliers, left_on="ps_suppkey", right_on="s_suppkey")
            .select("ps_partkey", "ps_suppkey", "ps_supplycost", "s_nationkey")
        )
        profit = (
            scan("lineitem")
            .join(
                costs,
                left_on=["l_partkey", "l_suppkey"],
                right_on=["ps_partkey", "ps_suppkey"],
            )
            .select(
                "l_orderkey",
                "s_nationkey",
                (
                    volume()
                    - pl.col("ps_supplycost").cast(DEC4) * pl.col("l_quantity").cast(DEC4)
                ).alias("amount"),
            )
        )
        by_nation = (
            scan("orders")
            .select("o_orderkey", "o_orderdate")
            .join(profit, left_on="o_orderkey", right_on="l_orderkey")
            .group_by("s_nationkey", pl.col("o_orderdate").dt.year().cast(pl.Int64).alias("o_year"))
            .agg(pl.col("amount").sum().alias("sum_profit"))
        )
        return (
            by_nation.join(
                scan("nation").select("n_nationkey", "n_name"),
                left_on="s_nationkey",
                right_on="n_nationkey",
            )
            .select(pl.col("n_name").alias("nation"), "o_year", "sum_profit")
            .sort(["nation", "o_year"], descending=[False, True])
        )

    def q10():
        orders = (
            scan("orders")
            .filter(
                (pl.col("o_orderdate") >= date(1993, 10, 1))
                & (pl.col("o_orderdate") < date(1994, 1, 1))
            )
            .select("o_orderkey", "o_custkey")
        )
        revenue = (
            scan("lineitem")
            .filter(pl.col("l_returnflag") == "R")
            .join(orders, left_on="l_orderkey", right_on="o_orderkey")
            .group_by("o_custkey")
            .agg(volume().sum().alias("revenue"))
            .sort("revenue", descending=True)
            .head(20)
        )
        return (
            revenue.join(scan("customer"), left_on="o_custkey", right_on="c_custkey")
            .join(scan("nation").select("n_nationkey", "n_name"), left_on="c_nationkey", right_on="n_nationkey")
            .select(
                pl.col("o_custkey").alias("c_custkey"),
                "c_name",
                "revenue",
                "c_acctbal",
                "n_name",
                "c_address",
                "c_phone",
                "c_comment",
            )
            .sort("revenue", descending=True)
        )

    def q11():
        germany = (
            scan("nation")
            .filter(pl.col("n_name") == "GERMANY")
            .select("n_nationkey")
        )
        suppliers = (
            scan("supplier")
            .join(germany, left_on="s_nationkey", right_on="n_nationkey", how="semi")
            .select("s_suppkey")
        )
        stock = (
            scan("partsupp")
            .join(suppliers, left_on="ps_suppkey", right_on="s_suppkey", how="semi")
            .select(
                "ps_partkey",
                (
                    pl.col("ps_supplycost").cast(DEC2)
                    * pl.col("ps_availqty").cast(DEC2)
                ).alias("stock"),
            )
        )
        threshold = stock.select(
            (pl.col("stock").sum().cast(DEC6) * pl.lit(Decimal("0.0001")).cast(DEC6)).alias("threshold")
        )
        return (
            stock.group_by("ps_partkey")
            .agg(pl.col("stock").sum().alias("value"))
            .join(threshold, how="cross")
            .filter(pl.col("value").cast(DEC6) > pl.col("threshold"))
            .select("ps_partkey", "value")
            .sort("value", descending=True)
        )

    def q12():
        lines = (
            scan("lineitem")
            .filter(
                pl.col("l_shipmode").is_in(["MAIL", "SHIP"])
                & (pl.col("l_receiptdate") >= date(1994, 1, 1))
                & (pl.col("l_receiptdate") < date(1995, 1, 1))
                & (pl.col("l_commitdate") < pl.col("l_receiptdate"))
                & (pl.col("l_shipdate") < pl.col("l_commitdate"))
            )
            .select("l_orderkey", "l_shipmode")
        )
        high = pl.col("o_orderpriority").is_in(["1-URGENT", "2-HIGH"])
        return (
            scan("orders")
            .select("o_orderkey", "o_orderpriority")
            .join(lines, left_on="o_orderkey", right_on="l_orderkey")
            .group_by("l_shipmode")
            .agg(
                high.sum().cast(pl.Float64).alias("high_line_count"),
                (~high).sum().cast(pl.Float64).alias("low_line_count"),
            )
            .sort("l_shipmode")
        )

    def q13():
        orders = (
            scan("orders")
            .filter(~pl.col("o_comment").str.contains("special.*requests"))
            .group_by("o_custkey")
            .agg(pl.len().cast(pl.Int64).alias("c_count"))
        )
        return (
            scan("customer")
            .select("c_custkey")
            .join(orders, left_on="c_custkey", right_on="o_custkey", how="left")
            .select(pl.col("c_count").fill_null(0))
            .group_by("c_count")
            .agg(pl.len().cast(pl.Int64).alias("custdist"))
            .sort(["custdist", "c_count"], descending=[True, True])
        )

    def q14():
        lines = (
            scan("lineitem")
            .filter(
                (pl.col("l_shipdate") >= date(1995, 9, 1))
                & (pl.col("l_shipdate") < date(1995, 10, 1))
            )
            .select("l_partkey", volume().alias("rev"))
        )
        parts = scan("part").select("p_partkey", "p_type")
        promo = sql_sum(
            pl.when(pl.col("p_type").str.starts_with("PROMO"))
            .then(pl.col("rev"))
            .otherwise(pl.lit(Decimal("0")).cast(DEC4)),
            DEC4,
        )
        total = sql_sum(pl.col("rev"), DEC4)
        return lines.join(parts, left_on="l_partkey", right_on="p_partkey").select(
            (100.0 * promo.cast(pl.Float64) / total.cast(pl.Float64)).alias("promo_revenue")
        )

    def q15():
        revenue = (
            scan("lineitem")
            .filter(
                (pl.col("l_shipdate") >= date(1996, 1, 1))
                & (pl.col("l_shipdate") < date(1996, 4, 1))
            )
            .group_by("l_suppkey")
            .agg(volume().sum().alias("total_revenue"))
        )
        maximum = revenue.select(pl.col("total_revenue").max().alias("max_rev"))
        leaders = revenue.join(
            maximum, left_on="total_revenue", right_on="max_rev", how="semi"
        )
        return (
            scan("supplier")
            .select("s_suppkey", "s_name", "s_address", "s_phone")
            .join(leaders, left_on="s_suppkey", right_on="l_suppkey")
            .sort("s_suppkey")
        )

    def q16():
        parts = (
            scan("part")
            .filter(
                (pl.col("p_brand") != "Brand#45")
                & (~pl.col("p_type").str.starts_with("MEDIUM POLISHED"))
                & pl.col("p_size").is_in([49, 14, 23, 45, 19, 3, 36, 9])
            )
            .select("p_partkey", "p_brand", "p_type", "p_size")
        )
        complaints = (
            scan("supplier")
            .filter(pl.col("s_comment").str.contains("Customer.*Complaints"))
            .select("s_suppkey")
        )
        return (
            scan("partsupp")
            .select("ps_partkey", "ps_suppkey")
            .join(parts, left_on="ps_partkey", right_on="p_partkey")
            .join(complaints, left_on="ps_suppkey", right_on="s_suppkey", how="anti")
            .group_by("p_brand", "p_type", "p_size")
            .agg(pl.col("ps_suppkey").n_unique().cast(pl.Int64).alias("supplier_cnt"))
            .sort(
                ["supplier_cnt", "p_brand", "p_type", "p_size"],
                descending=[True, False, False, False],
            )
        )

    def q17():
        parts = (
            scan("part")
            .filter((pl.col("p_brand") == "Brand#23") & (pl.col("p_container") == "MED BOX"))
            .select("p_partkey")
        )
        filtered = (
            scan("lineitem")
            .select("l_partkey", "l_quantity", "l_extendedprice")
            .join(parts, left_on="l_partkey", right_on="p_partkey", how="semi")
        )
        thresholds = filtered.group_by("l_partkey").agg(
            (0.2 * pl.col("l_quantity").mean()).alias("avg_qty")
        )
        return (
            filtered.join(thresholds, on="l_partkey")
            .filter(pl.col("l_quantity").cast(pl.Float64) < pl.col("avg_qty"))
            .select(
                (sql_sum(pl.col("l_extendedprice"), DEC2).cast(pl.Float64) / 7.0).alias(
                    "avg_yearly"
                )
            )
        )

    def q18():
        large_orders = (
            scan("lineitem")
            .group_by("l_orderkey")
            .agg(pl.col("l_quantity").sum().alias("sum(l_quantity)"))
            .filter(pl.col("sum(l_quantity)") > Decimal("300"))
        )
        return (
            scan("orders")
            .select("o_orderkey", "o_custkey", "o_orderdate", "o_totalprice")
            .join(large_orders, left_on="o_orderkey", right_on="l_orderkey")
            .join(scan("customer").select("c_custkey", "c_name"), left_on="o_custkey", right_on="c_custkey")
            .select(
                "c_name",
                pl.col("o_custkey").alias("c_custkey"),
                "o_orderkey",
                "o_orderdate",
                "o_totalprice",
                "sum(l_quantity)",
            )
            .sort(["o_totalprice", "o_orderdate"], descending=[True, False])
            .head(100)
        )

    def q19():
        brand = pl.col("p_brand")
        container = pl.col("p_container")
        size = pl.col("p_size")
        small = (brand == "Brand#12") & (size <= 5) & container.is_in(["SM CASE", "SM BOX", "SM PACK", "SM PKG"])
        medium = (brand == "Brand#23") & (size <= 10) & container.is_in(["MED BAG", "MED BOX", "MED PKG", "MED PACK"])
        large = (brand == "Brand#34") & (size <= 15) & container.is_in(["LG CASE", "LG BOX", "LG PACK", "LG PKG"])
        parts = (
            scan("part")
            .filter((size >= 1) & (small | medium | large))
            .select("p_partkey", "p_brand")
        )
        qty = pl.col("l_quantity")
        return (
            scan("lineitem")
            .filter(
                pl.col("l_shipmode").is_in(["AIR", "AIR REG"])
                & (pl.col("l_shipinstruct") == "DELIVER IN PERSON")
            )
            .join(parts, left_on="l_partkey", right_on="p_partkey")
            .filter(
                ((brand == "Brand#12") & (qty >= Decimal("1")) & (qty <= Decimal("11")))
                | ((brand == "Brand#23") & (qty >= Decimal("10")) & (qty <= Decimal("20")))
                | ((brand == "Brand#34") & (qty >= Decimal("20")) & (qty <= Decimal("30")))
            )
            .select(sql_sum(volume(), DEC4).alias("revenue"))
        )

    def q20():
        canada = scan("nation").filter(pl.col("n_name") == "CANADA").select("n_nationkey")
        suppliers = (
            scan("supplier")
            .join(canada, left_on="s_nationkey", right_on="n_nationkey", how="semi")
            .select("s_suppkey", "s_name", "s_address")
        )
        forest = (
            scan("part")
            .filter(pl.col("p_name").str.starts_with("forest"))
            .select("p_partkey")
        )
        supply = (
            scan("partsupp")
            .join(forest, left_on="ps_partkey", right_on="p_partkey", how="semi")
            .join(suppliers, left_on="ps_suppkey", right_on="s_suppkey")
            .select("ps_partkey", "ps_suppkey", "ps_availqty", "s_name", "s_address")
        )
        shipped = (
            scan("lineitem")
            .filter(
                (pl.col("l_shipdate") >= date(1994, 1, 1))
                & (pl.col("l_shipdate") < date(1995, 1, 1))
            )
            .join(forest, left_on="l_partkey", right_on="p_partkey", how="semi")
            .group_by("l_partkey", "l_suppkey")
            .agg(pl.col("l_quantity").sum().alias("qty"))
        )
        return (
            shipped.join(
                supply,
                left_on=["l_partkey", "l_suppkey"],
                right_on=["ps_partkey", "ps_suppkey"],
            )
            .filter(
                pl.col("ps_availqty").cast(DEC4)
                > (pl.lit(Decimal("0.5")).cast(DEC4) * pl.col("qty").cast(DEC4))
            )
            .select("l_suppkey", "s_name", "s_address")
            .unique(subset=["l_suppkey"])
            .select("s_name", "s_address")
            .sort("s_name")
        )

    def q21():
        saudi = scan("nation").filter(pl.col("n_name") == "SAUDI ARABIA").select("n_nationkey")
        suppliers = (
            scan("supplier")
            .join(saudi, left_on="s_nationkey", right_on="n_nationkey", how="semi")
            .select("s_suppkey", "s_name")
        )
        orders = (
            scan("orders")
            .filter(pl.col("o_orderstatus") == "F")
            .select("o_orderkey")
        )
        lines = scan("lineitem").select(
            "l_orderkey", "l_suppkey", "l_receiptdate", "l_commitdate"
        )
        late = pl.col("l_receiptdate") > pl.col("l_commitdate")
        late_lines = (
            lines.filter(late)
            .join(suppliers, left_on="l_suppkey", right_on="s_suppkey", how="semi")
            .select("l_orderkey", "l_suppkey")
        )
        candidates = (
            orders.join(late_lines, left_on="o_orderkey", right_on="l_orderkey")
            .select(pl.col("o_orderkey").alias("l_orderkey"), "l_suppkey")
        )
        eligible = (
            lines.join(candidates, on="l_orderkey", suffix="_candidate")
            .filter(pl.col("l_suppkey") != pl.col("l_suppkey_candidate"))
            .group_by("l_orderkey")
            .agg(late.any().alias("other_late"))
            .filter(~pl.col("other_late"))
            .select("l_orderkey")
        )
        return (
            candidates.join(eligible, on="l_orderkey", how="semi")
            .join(suppliers, left_on="l_suppkey", right_on="s_suppkey")
            .group_by("s_name")
            .agg(pl.len().cast(pl.Int64).alias("numwait"))
            .sort(["numwait", "s_name"], descending=[True, False])
            .head(100)
        )

    def q22():
        customers = (
            scan("customer")
            .select(
                "c_custkey",
                pl.col("c_phone").str.slice(0, 2).alias("cntrycode"),
                "c_acctbal",
            )
            .filter(pl.col("cntrycode").is_in(["13", "31", "23", "29", "30", "18", "17"]))
        )
        avg_bal = (
            customers.filter(pl.col("c_acctbal") > Decimal("0"))
            .select(pl.col("c_acctbal").mean().alias("avg_balance"))
        )
        ordered = scan("orders").select("o_custkey")
        return (
            customers.join(avg_bal, how="cross")
            .filter(pl.col("c_acctbal").cast(pl.Float64) > pl.col("avg_balance"))
            .join(ordered, left_on="c_custkey", right_on="o_custkey", how="anti")
            .group_by("cntrycode")
            .agg(
                pl.len().cast(pl.Int64).alias("numcust"),
                pl.col("c_acctbal").sum().alias("totacctbal"),
            )
            .sort("cntrycode")
        )

    return {
        1: q01, 2: q02, 3: q03, 4: q04, 5: q05, 6: q06, 7: q07, 8: q08,
        9: q09, 10: q10, 11: q11, 12: q12, 13: q13, 14: q14, 15: q15, 16: q16,
        17: q17, 18: q18, 19: q19, 20: q20, 21: q21, 22: q22,
    }


def main() -> None:
    args = _parse_args()
    _configure_threads(args.threads)

    import polars as pl
    import pyarrow as pa

    from benchmarks.tpch import harness

    data_dir = args.data_dir.resolve()
    tables_dir = data_dir / "tables"
    builders = _build_queries(pl, tables_dir)

    def execute(qid: int) -> pa.Table:
        return builders[qid]().collect(engine=args.engine).to_arrow()

    records = harness.time_queries(
        data_dir,
        execute,  # A lazy scan opens its file when the query runs, so there is nothing to register.
        first_run=args.first_run,
        runs=args.runs,
        queries=harness.parse_queries(args.queries),
        normalize=harness.normalize_sql_result,
    )
    report = harness.build_report(
        engine="polars",
        version=pl.__version__,
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        first_run=args.first_run,
        settings={
            "collect_engine": args.engine,
            "polars_max_threads": os.environ.get("POLARS_MAX_THREADS"),
            "thread_pool_size": pl.thread_pool_size(),
        },
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
