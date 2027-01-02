"""A quoted literal takes the type of the numbers, dates and so on that stand beside it."""
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "i": pa.array([1, 2, None], pa.int32()), "big": pa.array([2**60, 5, None]), "u": pa.array([200, 7, None], pa.uint8()),
    "f": [1.5, 2.0, None], "m": pa.array([Decimal("1.50"), Decimal("2.25"), None], pa.decimal128(9, 2)), "s": ["1", "x", None],
    "d": pa.array([date(2024, 1, 1), None, date(2024, 3, 1)]), "ts": pa.array([datetime(2024, 1, 1, 5), None, None], pa.timestamp("us")),
    "b": [True, None, False],
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


def test_sql_quoted_literal_is_a_constant_of_the_column_type(session):
    # So a filter uses statistics and the like as with a number.
    plans = [session.sql(f"SELECT count(*) FROM t WHERE i {condition}").explain() for condition in ("= 1", "= '1'")]
    assert plans[0] == plans[1]
