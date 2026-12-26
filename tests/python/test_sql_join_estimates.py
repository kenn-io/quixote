"""What the planner expects of a join, seen by the side that it keeps in a hash table."""
import decimal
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
    tables = {
        "days": {"day": range(DAYS), "year": [day // YEAR for day in range(DAYS)]},
        # Sales of five years out of twenty.
        "sales": {"day": [900 + i * 7 % 500 for i in range(DAYS)], "customer": [i % 150 for i in range(DAYS)]},
        "web_sales": {"day": [900 + i * 7 % 500 for i in range(1000)], "customer": [i % 150 for i in range(1000)]},
        "shop_sales": {"day": [1000 + i * 7 % 500 for i in range(1000)], "customer": [i % 150 for i in range(1000)]},
        "customers": {"customer": range(150)},
        "old_sales": {"day": [-1 - i % 50 for i in range(200)], "customer": [i % 150 for i in range(200)]},
        "hundred": {"k": range(100)},
        "many": {"k": range(10000)},
        # A tenth of the keys of each is in the next one.
        "first": {"k": range(DAYS)},
        "second": {"k": range(1800, 1800 + DAYS), "j": [i * 37 % DAYS for i in range(DAYS)]},
        "third": {"j": range(1800, 1800 + DAYS), "town": [i % 40 for i in range(DAYS)]},
        "towns": {"town": range(40)},
        "visits": {"k": [i % 100 for i in range(DAYS)], "customer": [i * 7 % 150 for i in range(DAYS)]},
    }
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        for name, columns in tables.items():
            pq.write_table(pa.table({k: pa.array(v, pa.int64()) for k, v in columns.items()}), folder / f"{name}.parquet")
            s.register(name, folder / f"{name}.parquet")
        for name in ("hundred", "many", "visits"):  # The same with keys of 32 bits.
            narrow = pa.table({k: pa.array(v, pa.int32() if k == "k" else pa.int64()) for k, v in tables[name].items()})
            pq.write_table(narrow, folder / f"{name}32.parquet")
            s.register(f"{name}32", folder / f"{name}32.parquet")
        # From 0.10 to 100.00, as many below one as between one and ten.
        prices = pa.array([decimal.Decimal(f"{0.1 * 1000 ** (i / 199):.2f}") for i in range(200)], pa.decimal128(7, 2))
        pq.write_table(pa.table({"item": pa.array(range(200), pa.int64()), "price": prices}), folder / "items.parquet")
        pq.write_table(pa.table({"item": pa.array([i % 200 for i in range(2000)]), "week": pa.array([(i % 200 * 7 + i // 200) % 100 for i in range(2000)])}), folder / "orders.parquet")
        pq.write_table(pa.table({"week": pa.array(range(100), pa.int64()), "place": pa.array(range(100), pa.int64())}), folder / "weeks.parquet")
        for name in ("items", "orders", "weeks"):
            s.register(name, folder / f"{name}.parquet")
        yield s


def test_a_calendar_longer_than_the_sales_does_not_hide_how_many_rows_a_year_has(session):
    # The year has 400 sales. Spread over all twenty years it would have 100, fewer than there are customers.
    result = session.sql("""SELECT count(*) AS n FROM sales, days, customers
        WHERE sales.day = days.day AND sales.customer = customers.customer AND days.year = 10""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [400]
    assert sorted(op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin") == [YEAR, 150]


def test_sales_of_two_tables_have_the_years_of_both(session):
    # Again the year has 400 sales, of 2,000. Each table has five years, and four of them are the same.
    result = session.sql("""SELECT count(*) AS n FROM (SELECT * FROM web_sales UNION ALL SELECT * FROM shop_sales) AS sales, days, customers
        WHERE sales.day = days.day AND sales.customer = customers.customer AND days.year = 10""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [400]
    assert sorted(op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin") == [YEAR, 150]


def test_keys_without_a_common_range_join_to_nothing(session):
    result = session.sql("""SELECT count(*) AS n FROM old_sales, days, customers
        WHERE old_sales.day = days.day AND old_sales.customer = customers.customer""").collect()
    assert pa.table(result)["n"].to_pylist() == [0]


@pytest.mark.parametrize("shared", [
    "SELECT DISTINCT hundred.k AS k FROM hundred JOIN many ON hundred.k = many.k",
    "SELECT DISTINCT many.k AS k FROM hundred JOIN many ON hundred.k = many.k",
    "SELECT DISTINCT k FROM hundred JOIN many USING (k)",
    "SELECT DISTINCT k FROM many JOIN hundred USING (k)",
    "SELECT DISTINCT k FROM many WHERE k IN (SELECT k FROM hundred)",
    "SELECT DISTINCT k FROM many SEMI JOIN hundred USING (k)",
])
def test_a_joined_key_has_the_range_of_both_tables(session, shared):
    # After the join, both keys have the hundred values that all visits have too. So there are more visits than customers.
    result = session.sql(f"""SELECT count(*) AS n FROM ({shared}) AS shared, visits, customers
        WHERE shared.k = visits.k AND visits.customer = customers.customer""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [DAYS]
    assert sorted(op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin") == [100, 100, 150]


# More than twelve tables are planned one after the other.
@pytest.mark.parametrize("copies", [1, 10])
@pytest.mark.parametrize("hundred, many, visits", [
    ("hundred", "many", "visits32"), ("hundred", "many32", "visits32"), ("hundred", "many32", "visits"), ("hundred32", "many", "visits"),
])
def test_the_range_of_a_key_goes_through_joins_of_different_widths(session, hundred, many, visits, copies):
    names = [f"c{i}" for i in range(copies)]
    result = session.sql(f"""SELECT count(*) AS n FROM {hundred} AS h, {many} AS m, {visits} AS v, {', '.join(f'customers AS {c}' for c in names)}
        WHERE h.k = m.k AND m.k = v.k AND {' AND '.join(f'v.customer = {c}.customer' for c in names)}""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [DAYS]
    # The 2,000 visits never go into a hash table.
    assert sorted(op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin") == [100, 100] + [150] * copies


@pytest.mark.parametrize("copies", [1, 11])
def test_a_condition_that_stands_twice_counts_once(session, copies):
    names = [f"c{i}" for i in range(copies)]
    result = session.sql(f"""SELECT count(*) AS n FROM many AS m, visits32 AS v, {', '.join(f'customers AS {c}' for c in names)}
        WHERE m.k = v.k AND v.k = m.k AND {' AND '.join(f'v.customer = {c}.customer' for c in names)}""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [DAYS]
    # The visits are in a hash table once, to look for their hundred keys in the other table.
    assert sorted(op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin") == [150] * copies + [DAYS]


def test_an_outer_join_leaves_the_range_of_its_partners(session):
    result = session.sql("""SELECT count(*) AS n FROM (SELECT many.k AS k, visits.customer AS customer FROM visits LEFT JOIN many ON visits.k = many.k) AS seen,
        hundred, customers WHERE seen.k = hundred.k AND seen.customer = customers.customer""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [DAYS]
    assert sorted(op["build_rows"] for op in result.profile.operators if op["detail"] == "inner") == [100, 150]


@pytest.mark.parametrize("found", [
    "first JOIN second USING (k)", "second SEMI JOIN first USING (k)", "first RIGHT SEMI JOIN second USING (k)",
])
def test_joins_without_a_filter_are_not_taken_for_filtered_ones(session, found):
    result = session.sql(f"""SELECT count(*) AS n FROM (SELECT j FROM {found}) AS found, third, towns
        WHERE found.j = third.j AND third.town = towns.town""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [18]
    # A tenth of a tenth of the rows is left, fewer than there are towns. So these rows go into the hash table.
    assert [op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin"][-1:] == [18]


def test_low_prices_are_not_as_rare_as_their_range_is_small(session):
    # Prices from 1 to 2 are a hundredth of the range, but a tenth of the items. Two weeks have a fiftieth of the
    # orders, so they are joined first.
    result = session.sql("""SELECT count(*) AS n FROM orders, items, weeks WHERE orders.item = items.item AND orders.week = weeks.week
        AND items.price BETWEEN 1.00 AND 2.00 AND weeks.place < 2""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [4]
    assert [op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin"] == [2, 20]
