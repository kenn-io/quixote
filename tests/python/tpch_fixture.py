"""Hand-authored Q6 boundaries; the two contributing rows sum to 19.0000."""
import datetime as dt
from decimal import Decimal

import pyarrow as pa
import quixote as qe


def q6_input():
    def values(items):
        return pa.array([None if x is None else Decimal(x) for x in items], type=pa.decimal128(15, 2))

    return pa.table({
        "l_shipdate": pa.array([dt.date(1994, 1, 1), dt.date(1994, 12, 31), dt.date(1993, 12, 31),
            dt.date(1995, 1, 1)] + [dt.date(1994, 1, 1)] * 6 + [None], type=pa.date32()),
        "l_quantity": values(["23", "1", "1", "1", "1", "1", "24", None, "1", "1", "1"]),
        "l_extendedprice": values(["100", "200", "900", "900", "900", "900", "900", "900", None, "900", "900"]),
        "l_discount": values(["0.05", "0.07", "0.06", "0.06", "0.04", "0.08", "0.06", "0.06", "0.06", None, "0.06"]),
    })


def q6_filtered(query):
    return query.filter(qe.col("l_shipdate") >= dt.date(1994, 1, 1)).filter(
        qe.col("l_shipdate") < dt.date(1995, 1, 1)).filter(
        qe.col("l_discount") >= Decimal("0.05")).filter(qe.col("l_discount") <= Decimal("0.07")).filter(
        qe.col("l_quantity") < Decimal("24"))


def q6_full_input():
    data = q6_input()
    rows = data.num_rows
    return pa.table({
        "l_orderkey": pa.array(range(rows), type=pa.int64()),
        "l_partkey": pa.array([1] * rows, type=pa.int64()),
        "l_suppkey": pa.array([1] * rows, type=pa.int64()),
        "l_linenumber": pa.array([1] * rows, type=pa.int64()),
        "l_quantity": data.column("l_quantity"),
        "l_extendedprice": data.column("l_extendedprice"),
        "l_discount": data.column("l_discount"),
        "l_tax": pa.array([Decimal("0.00")] * rows, type=pa.decimal128(15, 2)),
        "l_returnflag": ["R"] * rows, "l_linestatus": ["O"] * rows,
        "l_shipdate": data.column("l_shipdate"),
        "l_commitdate": pa.array([dt.date(1994, 1, 1)] * rows, type=pa.date32()),
        "l_receiptdate": pa.array([dt.date(1994, 1, 2)] * rows, type=pa.date32()),
        "l_shipinstruct": ["NONE"] * rows, "l_shipmode": ["AIR"] * rows,
        "l_comment": ["synthetic Q6 boundary fixture"] * rows,
    })


if __name__ == "__main__":
    import sys
    import pyarrow.parquet as pq
    pq.write_table(q6_full_input(), sys.argv[1], compression="zstd", use_dictionary=True,
                   data_page_version="2.0", row_group_size=2)
