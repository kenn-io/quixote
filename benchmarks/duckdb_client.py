"""The one way in which our scripts run a DuckDB query that they time."""
from __future__ import annotations

import warnings

import duckdb
import pyarrow as pa

# DuckDB warns that this call copies the result's rows once more than con.sql() does.
# For the largest result here (27,840 rows, TPC-H Q16) we could not measure the copy:
# both calls took 2 ms for 20,000 rows. For a million rows it took 11 ms.
warnings.filterwarnings("ignore", message="Arrow output on a DB-API result")


def fetch(con: duckdb.DuckDBPyConnection, sql: str) -> pa.Table:
    """Run one statement and return its result.

    `con.sql(sql).to_arrow_table()` looks equivalent, but plans the statement twice and
    reads the footer of every single-file table twice.
    """
    return con.execute(sql).to_arrow_table()
