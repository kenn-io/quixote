"""What the planner expects of a join if the tables have different ranges of keys, seen by the sides that the joins keep
in a hash table."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")

DAYS, YEAR = 2000, 100


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    folder = tmp_path_factory.mktemp("estimates")
    int32, int64 = pa.int32(), pa.int64()
    tables = {
        "days": {"day": (range(DAYS), int64), "year": ([day // YEAR for day in range(DAYS)], int64)},
        # Sales of two years out of twenty.
        "sales": {"day": ([1000 + i * 7 % 200 for i in range(2000)], int64), "customer": ([i % 150 for i in range(2000)], int64)},
        "customers": {"customer": (range(150), int64)},
        "old_sales": {"day": ([-1 - i % 50 for i in range(200)], int64), "customer": ([i % 150 for i in range(200)], int64)},
        "narrow_sales": {"day": ([1000 + i * 7 % 200 for i in range(2000)], int32)},
        "visits": {"day": ([1000 + i * 31 % 200 for i in range(500)], int64)},
        "parts": {"part": ([i * 13 % 1200 for i in range(1200)], int64), "price": ([i * 7 % 100 for i in range(1200)], int64)},
        "orders": {"shop": ([i * 7 % 200 for i in range(500)], int64), "part": ([1000 + i * 73 % 200 for i in range(500)], int64)},
        "makers": {"part": (range(1000, 9000), int64), "maker": ([part // 100 for part in range(1000, 9000)], int64)},
    }
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        for name, columns in tables.items():
            pq.write_table(pa.table({k: pa.array(v, kind) for k, (v, kind) in columns.items()}), folder / f"{name}.parquet")
            s.register(name, folder / f"{name}.parquet")
        yield s


def joins(session, query):
    result = session.sql(query).collect(profile=True)
    return pa.table(result)["n"].to_pylist(), sorted(op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin")


@pytest.mark.parametrize("tables", [
    "sales, days, customers WHERE sales.day = days.day AND sales.customer = customers.customer AND days.year = 10",
    "sales JOIN days ON sales.day = days.day JOIN customers ON sales.customer = customers.customer WHERE days.year = 10",
])
def test_a_calendar_longer_than_the_sales_does_not_hide_how_many_rows_a_year_has(session, tables):
    # The year has 1,000 sales. Spread over all twenty years it would have 100, fewer than there are customers.
    assert joins(session, f"SELECT count(*) AS n FROM {tables}") == ([1000], [YEAR, 150])


def test_keys_without_a_common_range_join_to_nothing(session):
    assert joins(session, """SELECT count(*) AS n FROM old_sales, days, customers
        WHERE old_sales.day = days.day AND old_sales.customer = customers.customer""")[0] == [0]


def test_keys_of_different_types_keep_the_usual_order(session):
    # 253 visits lie in the year, and 1,000 sales.
    assert joins(session, """SELECT count(*) AS n FROM narrow_sales, days, visits
        WHERE narrow_sales.day = days.day AND visits.day = days.day AND days.year = 10""") == ([2530], [YEAR, 253])


def test_a_key_without_a_known_range_keeps_the_usual_order(session):
    # Ten of the cheap parts are left after the join with the orders, and the maker has a hundred.
    assert joins(session, """SELECT count(*) AS n FROM parts, (SELECT shop, min(part) AS part FROM orders GROUP BY shop) AS first, makers
        WHERE first.part = parts.part AND makers.part = first.part AND parts.price < 10 AND makers.maker = 11""") == ([10], [10, 100])
