"""Checked decimal products on dense batches and masked rows."""
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_PARQUET"),
    reason="requires the optional Parquet component",
)


@pytest.mark.parametrize("nullable", [False, True])
def test_sum_decimal_products(tmp_path, nullable):
    # Four narrow products sum to zero. The next block needs more than
    # 64 bits per product and the final row is a scalar tail.
    big = 10**17
    table = pa.table({
        "a": pa.array([7, -7, 2, -2, big, -big, big, 5, None if nullable else 3], pa.decimal128(18, 0)),
        "b": pa.array([-2, -2, 3, 3, big, big, big, -1, 4], pa.decimal128(18, 0)),
    })
    path = tmp_path / "products.parquet"
    pq.write_table(table, path, store_decimal_as_integer=True)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        out = pa.table(session.sql("SELECT SUM(a * b), SUM(a * (1 - b)) FROM t").collect())
        assert out[0][0].as_py() == Decimal(big * big - 5 + (0 if nullable else 12))
        assert out[1][0].as_py() == Decimal(big - big * big + 10 - (0 if nullable else 9))


def test_decimal_product_errors_and_case(tmp_path):
    path = tmp_path / "products.parquet"
    pq.write_table(pa.table({
        "a": pa.array([90, 1, None], pa.decimal128(9, 0)),
        "b": pa.array([0, 1, 2], pa.decimal128(9, 1)),
    }), path, store_decimal_as_integer=True)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        expr = f"a * ({12 * 10**35}.0 - b)"
        sql = f"SELECT SUM(CASE WHEN a < 2 THEN {expr} ELSE 0 END) FROM t"
        assert pa.table(session.sql(sql).collect())[0][0].as_py() == Decimal(12 * 10**35 - 1)
        with pytest.raises(ValueError, match="decimal arithmetic overflow"):
            session.sql(f"SELECT SUM({expr}) FROM t").collect()
