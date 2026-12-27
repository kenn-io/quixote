"""Count eligible suppliers per part brand, type and size in TPC-H Q16."""
import argparse
from pathlib import Path

import pyarrow as pa
import quixote as qe


def q16(session: qe.Session, tables: Path) -> qe.Query:
    keys = ("p_brand", "p_type", "p_size")
    parts = (session.scan_parquet(tables / "part.parquet", columns=["p_partkey", *keys])
             .filter(qe.col("p_brand") != "Brand#45")
             .filter(~qe.col("p_type").starts_with("MEDIUM POLISHED"))
             .filter(qe.col("p_size").is_in([49, 14, 23, 45, 19, 3, 36, 9])))
    complaints = (session.scan_parquet(tables / "supplier.parquet", columns=["s_suppkey", "s_comment"])
                  .filter(qe.col("s_comment").like("%Customer%Complaints%")).select("s_suppkey"))
    return (session.scan_parquet(tables / "partsupp.parquet", columns=["ps_partkey", "ps_suppkey"])
            .join(parts, left_on="ps_partkey", right_on="p_partkey")
            .join(complaints, left_on="ps_suppkey", right_on="s_suppkey", how="anti")
            .group_by(*keys).agg(qe.col("ps_suppkey").count_distinct().alias("supplier_cnt"))
            .sort(qe.SortKey("supplier_cnt", descending=True), *keys))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tables", type=Path)
    args = parser.parse_args()
    with qe.Runtime() as runtime, qe.Session(runtime) as session:
        print(pa.table(q16(session, args.tables).collect()))
