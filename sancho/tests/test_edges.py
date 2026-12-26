"""Results that are written out by hand, for programs at the edges of the language. Both backends must give them."""
import datetime as dt
import itertools
import math
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
import sancho
from sancho import RunError, SanchoError, Unsupported

from .every_function import turned

ONE = "input t\n  key id : int\n"
SERIES = "input t\n  series sym : text\n  time ts : instant\n  price : float\n  size : int\n"
UTC = dt.timezone.utc


def ids(count: int) -> pa.Array:
    return pa.array(range(count), pa.int64())


def at(*seconds: int) -> pa.Array:
    return pa.array([dt.datetime(2026, 1, 5, 12, tzinfo=UTC) + dt.timedelta(seconds=s) for s in seconds], pa.timestamp("ns", "UTC"))


def trades() -> pa.Table:
    return pa.table({"sym": ["A", "A", "A", "B", "B"], "ts": at(1, 2, 3, 4, 5), "price": [10.0, 30.0, 20.0, 5.0, 5.0], "size": [1, 2, 3, 4, 5]})


@pytest.fixture(params=["interpreter", "quixote"])
def run(request):
    def result(program: str, tables, *columns: str):
        tables = tables if isinstance(tables, dict) else {"t": tables}
        rows = sancho.run(program, tables, list(sancho.check(program).names)[-1], reference=request.param == "interpreter")
        lists = [rows[name].to_pylist() for name in columns or ["x"]]
        return lists if columns else lists[0]
    return result


def test_an_int_and_a_float_compare_by_what_they_are(run):
    data = pa.table({"id": ids(5), "n": [2**53 + 1, 2**53, 2**63 - 1, -2**63, 3], "f": [2.0**53, 2.0**53, 2.0**63, -2.0**63, math.nan]})
    program = ONE + "  n : int\n  f : float\ntable a: each row of t\n  same_value = n == f\n  less = n < f\n  member = n in (f, 7)\n  least_or_same = n <= f"
    assert run(program, data, "same_value", "less", "member", "least_or_same") == [
        [False, True, False, True, False], [False, False, True, False, True], [False, True, False, True, False], [False, True, True, True, True]]
    # Also where they decide which rows go together.
    assert run(ONE + "  n : int\n  f : float\ntable a: each row of t\n  x = count(t as o where o.f == n)", data) == [0, 2, 0, 1, 0]
    assert run(ONE + "  n : int\n  f : float\ntable a: each pair of t as a, t as b where a.n == b.f\n  x = a.id", data) == [1, 1, 3]


def test_sessions_follow_the_time_and_not_how_their_source_is_sorted(run):
    data = pa.table({"sym": ["A"] * 4, "ts": at(0, 10, 60, 5), "price": [1.0, 3.0, 2.0, 9.0], "size": [1, 1, 1, 1]})
    program = SERIES + "table m: each row of t\n  keep all\n  sort by price down\nhindsight table a: each group of m by sym split when ts - prior(ts) > 30 s\n"
    assert run(program + "  n = count()\n  x = first(price)\n  y = last(price)", data, "n", "x", "y") == [[3, 1], [1.0, 2.0], [3.0, 2.0]]
    # Without `split when` the members keep the order of their source.
    assert run(program.replace(" split when ts - prior(ts) > 30 s", "") + "  x = first(price)\n  y = last(price)", data, "x", "y") == [[9.0], [1.0]]


def test_two_copies_of_a_table_are_two_tables(run):
    program = ("input t\n  key id : int\n  v : int\ninput u\n  key id : int\n  v : int\ntable copy(T): each row of T\n  keep all\n"
               "table both(A, B): each row of A\n  x = A[id].v * 1000 + B[id].v\n  y = count(A as o where o.v > v) * 10 + count(B as o where o.v > v)\ntable a = both(copy(t), copy(u))")
    assert run(program, {"t": pa.table({"id": ids(2), "v": [1, 2]}), "u": pa.table({"id": ids(2), "v": [7, 2]})}, "x", "y") == [[1007, 2002], [12, 1]]


def test_a_part_of_a_text_with_numbers_of_any_size(run):
    first, size = [-2**40, 2, 2, 0, -2**63, 1, 2**63 - 1, 3], [2**40 + 6, 2**63 - 1, 2, 2**63 - 1, 2**63 - 1, -2**63, 2**63 - 1, 0]
    data = pa.table({"id": ids(8), "i": first, "n": size})
    assert run(ONE + '  i : int\n  n : int\ntable a: each row of t\n  x = substring("hello", i, n)', data) == ["hello", "ello", "el", "hello", "", "", "", ""]


def test_a_day_without_a_value_can_lie_outside_of_the_years_of_zones(run):
    """It takes no part in a mean that decays, before the other rows or after them."""
    days = [dt.date(1950, 1, 1), dt.date(2026, 1, 1), dt.date(2026, 1, 2), dt.date(2230, 1, 1)]
    data = pa.table({"day": pa.array(days, pa.date32()), "v": pa.array([None, 1, 4, None], pa.int64())})
    program = 'input t\n  time day : date in "UTC"\n  v : int?\n'
    assert run(program + "table a: each row of t\n  x = decayed_mean(history of v, half_life: 24 h)", data) == [None, 1.0, 3.0, 3.0]
    assert run(program + "table a: one group of t\n  x = decayed_mean(v, half_life: 24 h)", data) == [3.0]
    # The last day of those years ends in the next one here.
    west = pa.table({"day": pa.array([dt.date(2199, 12, 31), dt.date(2230, 1, 1)], pa.date32()), "v": pa.array([1, None], pa.int64())})
    assert run(program.replace("UTC", "Etc/GMT+5") + "table a: each row of t\n  x = decayed_mean(history of v, half_life: 24 h)", west) == [1.0, 1.0]


def test_a_join_that_moves_rows(monkeypatch):
    """A join that goes to disk gives its rows in another order. The first try of each program finds that out."""
    monkeypatch.setattr("sancho.compile.join_rows", turned)
    monkeypatch.setattr("sancho.compile.Compiler.written", lambda self, counts=itertools.cycle([0, 4096]): next(counts))
    head = "input t\n  id : int\n  k : int\ninput u\n  key k : int\n  w : int\n"
    data = {"t": pa.table({"id": ids(4), "k": [2, 1, 2, 3]}), "u": pa.table({"k": [1, 2], "w": [10, 20]})}

    def run(program, column="x"):
        return sancho.run(head + program, data, session=qe.Session())[column].to_pylist()
    assert run("table a: each row of t\n  x = id\n  w = u[k].w") == [0, 1, 2, 3]
    assert run("table a: each row of t where exists(u as o where o.k == k)\n  x = id") == [0, 1, 2]
    assert run("table m: each row of t where exists(u as o where o.k == k)\n  keep id, k\ntable a: one group of m\n  x = first(id) * 10 + last(id)") == [2]
    assert run("table m: each row of t\n  series s = 0\n  order o = 0\n  keep k\n  w = u[k].w\nhindsight table a: each row of u\n  let r = m of 0 last 2 rows\n  x = first(r.k) * 10 + last(r.k)") == [23, 23]


def test_a_missing_value_behind_a_dictionary(run):
    """It is in the values that the column points to, and not in the column."""
    data = pa.table({"id": ids(3), "c": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0]), pa.array(["a", None]))})
    assert run(ONE + "  c : text?\ntable a: each row of t\n  x = c", data) == ["a", None, "a"]
    with pytest.raises(RunError, match="t.c has missing values"):
        run(ONE + "  c : text\ntable a: each row of t\n  x = c", data)


def test_a_sum_that_goes_beyond_all_floats_on_the_way():
    data = {"t": pa.table({"id": ids(3), "f": [1e308, 1e308, -1e308]})}
    assert sancho.run(ONE + "  f : float\ntable a: one group of t\n  x = sum(f)", data, reference=True)["x"].to_pylist() == [1e308]


def test_the_share_of_a_group_in_all_rows(run):
    program = SERIES + "hindsight table a: each group of t by sym\n  n = count()\n  share = n / sum(n within all)\n  both = sum(n + size)\n  some = sum(size where n > 2)"
    assert run(program, trades(), "sym", "share", "both", "some") == [["A", "B"], [0.6, 0.4], [15, 13], [6, 0]]


def test_a_conversion_does_not_lose_digits(run):
    program = ONE + "  d : decimal(6, 2)\ntable a: each row of t\n  x = decimal(d, 5, 1)"
    assert run(program, pa.table({"id": ids(2), "d": pa.array([Decimal("1.20"), Decimal("-3.50")], pa.decimal128(6, 2))})) == [Decimal("1.2"), Decimal("-3.5")]
    with pytest.raises(RunError):
        run(program, pa.table({"id": ids(1), "d": pa.array([Decimal("1.25")], pa.decimal128(6, 2))}))
    many = run(ONE + "  f : float\ntable a: each row of t\n  x = decimal(f, 37, 30)", pa.table({"id": ids(3), "f": [0.1, -0.75, 1e-30]}))
    assert many == [Decimal("0.100000000000000005551115123126"), Decimal("-0.75"), Decimal("0.000000000000000000000000000001")]
    # A float is rounded by its exact value: 1.005 is a little less, and 0.125 is exact.
    floats = pa.table({"id": ids(4), "f": [1.239, 1.005, 0.125, -2.675]})
    assert run(ONE + "  f : float\ntable a: each row of t\n  x = decimal(f, 6, 2)", floats) == [Decimal("1.24"), Decimal("1.00"), Decimal("0.13"), Decimal("-2.67")]


def test_long_decimals_keep_their_digits(run):
    number = "1234567890123456789012345678901.5"
    program = ONE + f"  d : decimal(38, 4)\ntable a: each row of t\n  minus = -{number}\n  size = abs(-{number})\n  other = -d\n  rest = mod(d, 7)"
    data = pa.table({"id": ids(1), "d": pa.array([Decimal("1234567890123456789012345678901.5432")], pa.decimal128(38, 4))})
    assert run(program, data, "minus", "size", "other", "rest") == [
        [Decimal("-" + number)], [Decimal(number)], [Decimal("-1234567890123456789012345678901.5432")], [Decimal(1234567890123456789012345678901 % 7) + Decimal("0.5432")]]


@pytest.mark.parametrize("expression", ["n + 1", "n * 2", "-(-n - 1) + 1", "0 - (0 - n) + k", "abs(-n - 1)"])
def test_a_whole_number_that_does_not_fit_is_an_error(run, expression):
    with pytest.raises(RunError):
        run(ONE + f"  n : int\n  k : int\ntable a: each row of t\n  x = {expression}", pa.table({"id": ids(1), "n": [2**63 - 1], "k": [1]}))


def test_ranks_along_a_series(run):
    program = SERIES + "table a: each row of t\n  r = rank(history of price)\n  p = place(history of price)\n  d = rank(last up to 2 rows of price down)\n  full = rank(last 2 rows of price)"
    assert run(program, trades(), "r", "p", "d", "full") == [[1, 2, 2, 1, 1], [1, 2, 2, 1, 2], [1, 1, 2, 1, 1], [None, 2, 1, None, 1]]


def test_keep_only_does_not_change_what_the_lines_see(run):
    assert run(SERIES + "table a: each row of t\n  x = prior(price)\n  keep only x", trades()) == [None, 10.0, 30.0, None, 5.0]
    assert run(SERIES + "table a: each row of t\n  x = sum(last 2 s of size)\n  keep only x", trades()) == [1, 3, 5, 4, 9]
    assert run(SERIES + "table a: each row of t\n  key size\n  x = 7\n  keep only x", trades()) == [7] * 5
    # A group table is sorted by its keys, seen or not.
    assert run(SERIES + "table a: each group of t by k = 0 - size\n  x = first(size)\n  keep only x", trades()) == [5, 4, 3, 2, 1]


def test_the_first_sort_column_decides(run):
    assert run(SERIES + "table a: each row of t\n  x = size\n  sort by ts down", trades()) == [5, 4, 3, 2, 1]
    assert run(SERIES + "table a: each row of t\n  x = size\n  sort by ts down\n  keep only x", trades()) == [5, 4, 3, 2, 1]


def test_an_order_that_can_be_missing(run):
    data = {"t": pa.table({"id": ids(3), "n": pa.array([1, None, -2**63], pa.int64()), "v": [1, 2, 3]}), "u": pa.table({"id": ids(1)})}
    program = "input t\n  key id : int\n  order n : int?\n  v : int\ninput u\n  key id : int\ntable a: each row of u\n  l = last(t as r).v\n  f = first(t as r).v\n  cut = last(t as r through 9).v"
    assert run(program, data, "l", "f", "cut") == [[2], [3], [1]]


def test_dates_from_the_first_year_to_the_last(run):
    days = [dt.date(9999, 12, 31), dt.date(1, 1, 1), dt.date(9999, 11, 30)]
    data = {"t": pa.table({"id": ids(3), "day": days, "v": [1, 2, 3]}), "u": pa.table({"id": ids(1)})}
    program = "input t\n  key id : int\n  order day : date\n  v : int\ninput u\n  key id : int\n"
    assert run(program + "table a: each row of u\n  l = last(t as r).v\n  f = first(t as r).v", data, "l", "f") == [[1], [2]]
    assert run(program + "table a: each row of t where v == 3\n  x = day + 1 month", data) == [dt.date(9999, 12, 30)]
    with pytest.raises(RunError):
        run(program + "table a: each row of t\n  x = day + 1 month", data)


def test_time_zones_have_an_end(run):
    program = 'input t\n  key id : int\n  ts : instant\ntable a: each row of t\n  x = date(ts, "America/New_York")'
    late = lambda year: pa.table({"id": ids(1), "ts": pa.array([dt.datetime(year, 7, 1, 2, tzinfo=UTC)], pa.timestamp("us", "UTC"))})
    assert run(program, late(2199)) == [dt.date(2199, 6, 30)]
    for year in (1950, 2200):
        with pytest.raises(RunError):
            run(program, late(year))


def test_a_function_keeps_its_constants(run):
    program = ONE + "  k : int\n  c : int\nlet two = 2\nlet c = 2\nfunction double(x) = x * two\nfunction twice(x) = x * c\ntable a: each row of t\n  let two = 3\n  d = double(k)\n  t = twice(k)"
    assert run(program, pa.table({"id": ids(1), "k": [10], "c": [100]}), "d", "t") == [[20], [20]]


def test_a_path_of_definitions_ends_where_a_link_is_missing(run):
    inputs = ("input nation\n  key id : int\n  name : text\ninput customer\n  key id : int\n  nation_id : int\n  define nation = nation[nation_id]\n"
              "input orders\n  key id : int\n  customer_id : int\n  define buyer = customer[customer_id]\n"
              "input items\n  key id : int\n  order_id : int\n  price : int\n  define order = orders[order_id]\n  measure revenue = sum(price)\n")
    data = {"nation": pa.table({"id": [1, 2], "name": ["Chile", "Peru"]}), "customer": pa.table({"id": [1, 2, 3], "nation_id": [1, 2, 9]}),
            "orders": pa.table({"id": [1, 2, 3, 4], "customer_id": [1, 2, 3, 9]}), "items": pa.table({"id": ids(6), "order_id": [1, 1, 2, 3, 4, 9], "price": [1, 2, 4, 8, 16, 32]})}
    for name in ("order.buyer.nation.name", "nation[customer[orders[order_id].customer_id].nation_id].name"):
        # No nation, no customer and no order all end in the group without a name.
        assert run(inputs + f"table a: each group of items by name = {name}\n  keep revenue", data, "name", "revenue") == [["Chile", "Peru", None], [3, 4, 56]]


def test_an_argument_keeps_the_constants_of_its_file():
    files = {"library": "let n = 5\ntable plus(T, value): each row of T\n  x = value + n"}
    program = 'use plus from "library"\ninput t\n  key id : int\nlet n = 100\ntable a = plus(t, id + n)'
    from sancho.check import check
    from sancho.compile import Compiler
    from sancho.reference import Reference
    checked, data = check(program, None, files.__getitem__), {"t": pa.table({"id": ids(1)})}
    assert [backend(checked, data).run("a")["x"].to_pylist() for backend in (Reference, Compiler)] == [[105], [105]]


def test_an_error_counts_only_where_someone_asks(run):
    data = {"t": pa.table({"id": ids(2)}), "u": pa.table({"id": ids(3), "k": [1, 1, 2]})}
    program = ONE + "input u\n  key id : int\n  k : int\ntable a: each row of t\n  "
    assert run(program + "x = 5 if id >= 0 else single(u as r where r.k == 1).id", data) == [5, 5]
    assert run(program + "x = 1 if id > 5 and single(u as r where r.k == 1) is present else 0", data) == [0, 0]
    assert run(program + "x = single(u as r where r.k == 2).id", data) == [2, 2]
    with pytest.raises(RunError, match="two rows"):
        run(program + "x = single(u as r where r.k == 1).id", data)


def test_a_decayed_mean_goes_by_time(run):
    # Two series in one group: the ages count from the latest time, 5 s, and not from the last row in the order of the source.
    data = pa.table({"sym": ["B", "A", "A"], "ts": at(1, 3, 5), "price": [8.0, 4.0, 2.0], "size": [1, 1, 1]})
    want = (8 / 4 + 4 / 2 + 2) / (1 / 4 + 1 / 2 + 1)
    assert run(SERIES + "table a: each group of t by size\n  x = decayed_mean(price, half_life: 2 s)", data) == [pytest.approx(want)]


def test_large_and_missing_floats(run):
    floats = pa.table({"id": ids(3), "f": [math.nan, 709.79, -1e9]})
    assert repr(run(ONE + "  f : float\ntable a: each row of t\n  x = exp(f)", floats)) == "[nan, inf, 0.0]"


def test_a_slice_of_text_is_missing_if_its_place_is(run):
    data = pa.table({"id": ids(3), "t": ["hello"] * 3, "n": pa.array([2, None, -1], pa.int64())})
    program = ONE + "  t : text\n  n : int?\ntable a: each row of t\n  l = left(t, n)\n  r = right(t, n)\n  s = substring(t, 2, n)\n  f = substring(t, n, 3)"
    assert run(program, data, "l", "r", "s", "f") == [["he", None, ""], ["lo", None, ""], ["el", None, ""], ["ell", None, "h"]]


def test_a_day_is_over_at_its_end(run):
    # From the end of the 7th to that of the 8th March 2026 there are only 23 hours in New York.
    days = pa.table({"id": ids(3), "day": [dt.date(2026, 3, 6), dt.date(2026, 3, 7), dt.date(2026, 3, 8)], "x": [0.0, 0.0, 10.0]})
    program = 'input t\n  key id : int\n  time day : date in "America/New_York"\n  x : float\n'
    want = 10 / (1 + 0.5 ** (23 / 24) + 0.5 ** (47 / 24))
    assert run(program + "table a: each row of t\n  x = decayed_mean(history of x, half_life: 24 h)", days)[2] == pytest.approx(want)
    assert run(program + "table a: one group of t\n  x = decayed_mean(x, half_life: 24 h)", days) == [pytest.approx(want)]


def test_single_counts_where_rows_are_chosen(run):
    data = {"t": pa.table({"id": ids(2)}), "u": pa.table({"id": ids(3), "k": [1, 1, 0]})}
    program = ONE + "input u\n  key id : int\n  k : int\ntable a: each row of t where single(u as r where r.k == {0}) is present\n  x = id"
    assert run(program.format("0"), data) == [0, 1]
    with pytest.raises(RunError, match="two rows"):
        run(program.format("1"), data)


def test_a_rolling_correlation_does_not_look_ahead(run):
    program = SERIES.replace("size : int", "size : float") + "table a: each row of t\n  x = corr(history of price, size)\n  y = corr(last up to 2 rows of price, size)"
    data = pa.table({"sym": ["A"] * 4, "ts": at(1, 2, 3, 4), "price": [1.0, 2.0, 3.0, 1e150], "size": [1.0, 2.0, 1.0, 3.0]})
    x, y = run(program, data, "x", "y")
    assert x[:3] == [None, pytest.approx(1), pytest.approx(0, abs=1e-12)] and y[:3] == [None, pytest.approx(1), pytest.approx(-1)]
    # Sides that differ a million times in size.
    small = pa.table({"sym": ["A"] * 3, "ts": at(1, 2, 3), "price": [1e9, 3e9, 2e9], "size": [1e-9, 3e-9, 2e-9]})
    assert run(program, small, "x")[0] == [None, pytest.approx(1, abs=1e-11), pytest.approx(1, abs=1e-11)]


def test_points_over_centuries(run):
    ends = {"a": dt.datetime(1700, 1, 1, tzinfo=UTC), "b": dt.datetime(2200, 1, 1, tzinfo=UTC)}
    data = pa.table({"id": ids(1), **{name: pa.array([time], pa.timestamp("us", "UTC")) for name, time in ends.items()}})
    program = "input t\n  key id : int\n  a : instant\n  b : instant\ntable g: each row of t, at from a through b every 876000 h\n  x = 1"
    assert run(program, data) == [1] * 6  # 500 years in steps of 36,500 days


def test_sums_that_do_not_fit(run):
    data = pa.table({"sym": ["A"] * 3, "ts": at(1, 2, 3), "price": [1.0, 2.0, 3.0], "size": [2**63 - 1, 1, -1]})
    group = SERIES + "table a: each group of t by sym\n  x = "
    assert run(group + "sum(size)", data) == [2**63 - 1]  # Only the result has to fit.
    with pytest.raises(RunError):
        run(group + "sum(size where price < 3)", data)
    line = SERIES + "table a: each row of t\n  x = "
    assert run(line + "0 if price == 2 else sum(history of size)", data) == [2**63 - 1, 0, 2**63 - 1]
    with pytest.raises(RunError):
        run(line + "sum(history of size)", data)


def test_decimals_from_text_and_from_large_floats(run):
    program = ONE + "  n : text\ntable a: each row of t\n  x = decimal(n, 4, 1)"
    assert run(program, pa.table({"id": ids(5), "n": ["1.2", "1.200", "12e-1", "x", "-3"]})) == [Decimal("1.2")] * 3 + [None, Decimal("-3.0")]
    for text in ("1.25", "125e-2", "12345"):
        with pytest.raises(RunError):
            run(program, pa.table({"id": ids(1), "n": [text]}))
    assert run(ONE + "  f : float\ntable a: each row of t\n  x = decimal(f, 38, 0)", pa.table({"id": ids(2), "f": [2e37, 2.5]})) == [Decimal(int(2e37)), Decimal(3)]


def test_an_int_beside_a_decimal_without_room_for_it(run):
    data = pa.table({"id": ids(2), "d": pa.array([Decimal("0.5"), Decimal("0.1")], pa.decimal128(38, 38))})
    assert run(ONE + "  d : decimal(38, 38)\ntable a: each row of t\n  x = id < d\n  y = d in (1, 0.5)", data, "x", "y") == [[True, False], [True, False]]


def test_true_is_more_than_false(run):
    data = pa.table({"id": ids(3), "b": [True, False, True], "c": [False, False, True]})
    program = ONE + "  b : bool\n  c : bool\ntable a: each row of t\n  order o = id\n  x = b > c\n  y = rank(history of b)\n  z = rank(b within c)"
    assert run(program, data, "x", "y", "z") == [[True, False, False], [1, 1, 2], [2, 1, 1]]


def test_a_rank_leaves_the_rows_where_they_are(run):
    data = pa.table({"sym": ["A"] * 4, "ts": at(1, 1, 1, 2), "price": [3.0, 1.0, 2.0, 0.0], "size": [1, 2, 3, 4]})
    assert run(SERIES + "table a: each row of t\n  r = rank(price within (sym, ts))\n  x = size", data, "r", "x") == [[3, 1, 2, 1], [1, 2, 3, 4]]
    assert run(SERIES + "hindsight table a: each row of t\n  r = rank(price within sym)\n  x = size", data, "r", "x") == [[4, 2, 3, 1], [1, 2, 3, 4]]


def test_a_window_beside_a_rank_goes_along_the_series(run):
    data = pa.table({"sym": ["A"] * 5, "ts": at(1, 1, 1, 2, 2), "price": [0.0] * 5, "size": [3, 1, 2, 9, 4]})
    program = SERIES + "hindsight table a: each row of t\n  r = rank(size within sym)\n  x = prior(size)\n  y = sum(last 2 rows of size)\n  z = prior(rank(size within sym))"
    assert run(program, data, "r", "x", "y", "z") == [[3, 1, 2, 5, 4], [None, 3, 1, 2, 9], [None, 4, 3, 11, 13], [None, 3, 1, 2, 5]]


def test_digits_that_an_exponent_moves_away(run):
    program = ONE + "  s : text\ntable a: each row of t\n  x = decimal(s, 4, 1)"
    assert run(program, pa.table({"id": ids(5), "s": ["1.5e0", "12000e-3", "0.0e-9", "1.20e2", "-50e-2"]})) == [Decimal(x) for x in ("1.5", "12.0", "0.0", "120.0", "-0.5")]
    for lost in ("1e-20", "1e-100", "125e-2", "1e4", "0.05e0"):
        with pytest.raises(RunError):
            run(program, pa.table({"id": ids(1), "s": [lost]}))


FIRST, LAST, HOUR = -2**63, 2**63 - 1, 3600 * 10**9


def moments(*nanoseconds: int) -> pa.Array:
    return pa.array(nanoseconds, pa.timestamp("ns", "UTC"))


def test_a_delay_at_the_ends_of_time(run):
    inputs = "input t\n  key id : int\n  at : instant\ninput q\n  series k : int\n  time ts : instant\n  known ts + 1 h\n  v : int\n"
    tables = {"t": pa.table({"id": ids(3), "at": moments(FIRST + 5, 0, LAST)}), "q": pa.table({"k": [1, 1, 1], "ts": moments(FIRST, -HOUR, LAST - 5), "v": [1, 2, 3]})}
    program = inputs + "hindsight table a: each row of t\n  let r = q as o known by at\n  x = count(r)\n  y = last(r).v\n  z = count(q as o known by at where o.v > id)"
    assert run(program, tables, "x", "y", "z") == [[0, 2, 2], [None, 2, 2], [0, 1, 0]]


def test_a_window_that_starts_before_all_time(run):
    data = pa.table({"sym": ["A"] * 3, "ts": moments(FIRST, FIRST + HOUR, LAST), "price": [1.0, 2.0, 4.0], "size": [1, 2, 4]})
    assert run(SERIES + "table a: each row of t\n  x = sum(last 2 h of size)\n  y = median(last 2 h of price)", data, "x", "y") == [[1, 3, 4], [1.0, 1.5, 4.0]]
    days = pa.table({"d": [dt.date(1, 1, 1), dt.date(1, 1, 2), dt.date(9999, 12, 31)], "v": [1, 2, 4]})
    program = 'input t\n  time d : date in "UTC"\n  v : int\nhindsight table a: each row of t\n  x = sum(last 5 days of v)\n  y = sum(next 1 month of v)'
    assert run(program, days, "x", "y") == [[1, 3, 4], [2, 0, 0]]


def test_rounding_down_to_no_instant(run):
    program = SERIES + "table a: each row of t\n  x = floor(ts, 1 h) == ts"
    assert run(program, pa.table({"sym": ["A"], "ts": moments(FIRST + HOUR), "price": [1.0], "size": [1]})) == [False]
    with pytest.raises(RunError):
        run(program, pa.table({"sym": ["A"], "ts": moments(FIRST), "price": [1.0], "size": [1]}))


def test_a_half_life_over_the_days_of_another_table(run):
    """The night of March 8, 2026 is an hour shorter in New York."""
    inputs = 'input t\n  key id : int\n  at : instant\ninput q\n  time day : date in "America/New_York"\n  v : float\n'
    tables = {"t": pa.table({"id": ids(1), "at": moments(1_775_000_000 * 10**9)}), "q": pa.table({"day": [dt.date(2026, 3, 7), dt.date(2026, 3, 8)], "v": [0.0, 1.0]})}
    program = inputs + "hindsight table a: each row of t\n  x = decayed_mean((q as o where o.v > id - 1).v, half_life: 23 h)"
    assert run(program, tables) == [pytest.approx(2 / 3)]


def test_a_sum_in_a_branch_that_is_not_taken(run):
    data = pa.table({"sym": ["A", "A"], "ts": at(1, 2), "price": [1.0, 2.0], "size": [2**63 - 1, 5]})
    assert run(SERIES + "table a: each group of t by sym\n  x = count() > 100 and sum(size) > 0\n  y = count() > 1 or sum(size) > 0", data, "x", "y") == [[False], [True]]
    with pytest.raises(RunError):
        run(SERIES + "table a: each group of t by sym\n  x = count() > 1 and sum(size) > 0", data)


def test_a_condition_is_for_the_rows_of_the_line_only(run):
    """The int in the last row has no successor. That is an error only for a row that looks at it."""
    data = pa.table({"sym": ["A"] * 3, "ts": at(1, 2, 9), "price": [1.0] * 3, "size": [1, 5, 2**63 - 1]})
    for value in ("count(t as o before 2026-01-05T12:00:05Z where o.size + 1 > 2)", "sum((t as o before 2026-01-05T12:00:05Z).size - 3)", "last(t as o before 2026-01-05T12:00:05Z where o.size + 1 > 2).size",
                  "count(t as o where o.size < 9 and o.size + 1 > 2)"):
        assert run(SERIES + f"hindsight table a: each row of t\n  x = {value}", data) == [{"c": 1, "s": 0, "l": 5}[value[0]]] * 3
    assert run(SERIES + "table a: each pair of t as a, t as b where a.ts == b.ts and a.size < 9 and b.size + 1 > 2\n  x = b.size", data) == [5]
    with pytest.raises(RunError):
        run(SERIES + "hindsight table a: each row of t\n  x = count(t as o where o.size + 1 > 2)", data)


@pytest.mark.parametrize("value", ["count(q as o from at - 1 h)", "first(q as o from at - 1 h).v", "max((q as o from at - 1 h where o.v > id).v)"])
def test_a_limit_that_is_no_instant(run, value):
    """It is an error also if there is no row to compare with it."""
    inputs = "input t\n  key id : int\n  at : instant\ninput q\n  series k : int\n  time ts : instant\n  v : int\n"
    none = pa.table({"k": pa.array([], pa.int64()), "ts": moments(), "v": pa.array([], pa.int64())})
    with pytest.raises(RunError):
        run(inputs + f"hindsight table a: each row of t\n  x = {value}", {"t": pa.table({"id": ids(1), "at": moments(FIRST)}), "q": none})


def decimals(precision: int, scale: int, *values: str | None) -> pa.Array:
    return pa.array([None if value is None else Decimal(value) for value in values], pa.decimal128(precision, scale))


def test_a_new_key_and_a_coarser_time_with_the_old_name(run):
    data = pa.table({"sym": ["A"] * 3, "ts": at(1, 2, 3), "price": [1.0] * 3, "size": [5, 9, 7]})
    bars = "table bars: each group of t by sym, ts\n  total = sum(size)\n"
    program = SERIES + bars + "hindsight table a: each row of bars\n  key old = ts\n  key sym\n  time ts = floor(ts, 1 min)\n  r = rank(total within sym)\n  x = prior(total)"
    assert run(program.replace("  key sym\n", "  key s = sym\n"), data, "r", "x") == [[1, 3, 2], [None, 5, 9]]


def test_a_condition_on_other_rows_that_reads_only_this_one(run):
    data = pa.table({"sym": ["A"] * 3, "ts": at(1, 2, 3), "price": [1.0] * 3, "size": [1, 0, 5]})
    program = SERIES + "hindsight table a: each row of t\n  x = count(t as o where o.sym == sym and sum(history of size) > 1)\n  y = count(t as o where o.sym == sym and prior(size) > 0)"
    assert run(program, data, "x", "y") == [[0, 0, 3], [0, 3, 0]]


def test_a_correlation_of_large_and_small_numbers(run):
    data = pa.table({"id": ids(6), "u": [1.0, 2.0, 3.0, 1e200, 1.0, 2.0], "v": [1e-40, 2e-40, 1e-40, 5.0, 3e250, 1e250]})
    program = ONE + "  u : float\n  v : float\ntable a: each row of t\n  order o = id\n  x = corr(last 2 rows of u, v)"
    assert run(program, data) == [None, *(pytest.approx(x) for x in (1.0, -1.0, 1.0, -1.0, -1.0))]


def test_numbers_of_two_types_find_each_other(run):
    inputs = "input u\n  key y : decimal(4, 1)\n  v : int\n" + ONE + "  n : int\n  d : decimal(6, 2)\n  f : float\n"
    tables = {"u": pa.table({"y": decimals(4, 1, "2.0", "0.1", "0.5"), "v": [20, 1, 5]}),
              "t": pa.table({"id": ids(3), "n": [2, 2**53, 0], "d": decimals(6, 2, "0.10", "0.50", "2.01"), "f": [0.5, 0.1, 2.0]})}
    program = inputs + "table a: each row of t\n  x = u[n].v\n  y = count(u as o where o.y == d)\n  z = count(u as o where o.y == f)\n  w = count(u as o where o.y <= f)"
    # The float 0.1 is a little more than the decimal.
    assert run(program, tables, "x", "y", "z", "w") == [[20, None, None], [1, 1, 0], [1, 0, 1], [2, 1, 3]]
    assert run(inputs + "table a: each pair of t as a, u as b where a.d == b.y\n  x = b.v", tables) == [1, 5]


@pytest.mark.parametrize("value, rows, wanted", [
    ("prior(int(v))", [1.0, 2.0, 2.5], [None, 1, 2]), ("next(int(v))", [1.5, 2.0, 3.0], [2, 3, None]), ("sum(int(v) within all) if id < 0 else 0", [1.5, 2.0], [0, 0]),
    ("sum(last 3 rows of int(v))", [1.5, 2.0], [None, None]), ("count(history of v where v != 1.5e0 and int(v) > 1)", [1.5, 2.0], [0, 1]), ("0 if v > 0 else int(v)", [1.5, 2.0], [0, 0]),
])
def test_an_error_that_nobody_needs(run, value, rows, wanted):
    data = pa.table({"id": ids(len(rows)), "v": rows})
    assert run(ONE + f"  v : float\nhindsight table a: each row of t\n  order o = id\n  x = {value}", data) == wanted


@pytest.mark.parametrize("line", ["x = prior(int(v))", "x = sum(last 2 rows of int(v))", "x = 1\n  sort by int(v)", "x = 1\n  having int(v) > 1", "y = int(v)\n  x = 1\n  having id > 0", "x = count(t as p where int(p.v) > 1)",
                                  "x : decimal(2, 1) = id + 9"])
def test_an_error_that_counts(run, line):
    data = pa.table({"id": ids(2), "v": [1.5, 2.0]})
    with pytest.raises(RunError):
        run(ONE + f"  v : float\nhindsight table a: each row of t\n  order o = id\n  {line}", data)


def test_an_error_in_a_column_that_no_table_reads(run):
    data = pa.table({"id": ids(2), "v": [1.5, 2.0]})
    with pytest.raises(RunError):
        run(ONE + "  v : float\ntable b: each row of t\n  y = int(v)\ntable a: each row of b\n  x = 1", data)
    assert run(ONE + "  v : float\ntable b: each row of t\n  let y = int(v)\n  z = 2\ntable a: each row of b\n  x = 1", data) == [1, 1]


def test_decimals_up_to_the_last_digit(run):
    program = ONE + "  d : decimal(38, 38)\ntable a: one group of t\n  x = sum(d) if count() < 3 else sum(d where id < 2)"
    most = "0." + "9" * 38
    assert run(program, pa.table({"id": ids(2), "d": decimals(38, 38, most[:-1] + "8", "1e-38")})) == [Decimal(most)]
    assert run(program, pa.table({"id": ids(3), "d": decimals(38, 38, "0.5", "0.25", "0.5")})) == [Decimal("0.75")]
    with pytest.raises(RunError, match="fit"):
        run(program, pa.table({"id": ids(2), "d": decimals(38, 38, most, "1e-38")}))


def test_a_product_whose_factors_are_large_in_different_rows(run):
    """The ranges of the factors allow 10^40, and no row has more than 10^20."""
    program = ONE + "  p : decimal(30, 2)\n  q : decimal(30, 2)\ntable a: each row of t\n  x = p * q\ntable b: one group of a\n  y = sum(x)"
    large, small = "100000000000000000000.00", "0.50"
    assert run(program, pa.table({"id": ids(2), "p": decimals(30, 2, large, small), "q": decimals(30, 2, small, "-" + large)}), "y") == [[Decimal("0.0000")]]
    with pytest.raises(RunError, match="fit"):
        run(program, pa.table({"id": ids(2), "p": decimals(30, 2, large, small), "q": decimals(30, 2, large, small)}))


def test_exists_and_single_need_no_full_window(run):
    line = "t of sym last 3 rows"
    data = trades().slice(0, 4)  # Three rows of A and one of B
    assert run(SERIES + f"hindsight table a: each row of t where exists({line})\n  x = size", data) == [1, 2, 3, 4]
    assert run(SERIES + f"hindsight table a: each row of t\n  x = count({line})\n  y = first({line}).size", data, "x", "y") == [[3, 3, 3, None], [1, 1, 1, 4]]
    with pytest.raises(RunError, match="single"):
        run(SERIES + f"hindsight table a: each row of t\n  x = single({line}).size", trades().slice(1, 2))


def test_two_keys_that_are_one_as_floats(run):
    tables = {"t": pa.table({"id": [2**53 + 1, 7]}), "u": pa.table({"y": decimals(38, 20, "9007199254740992", "9007199254740993"), "n": [1, 2]})}
    assert run("input u\n  key y : decimal(38, 20)\n  n : int\n" + ONE + "table a: each row of t\n  x = u[id].n", tables) == [2, None]


def test_numbers_in_a_text_beyond_all_floats(run):
    program = ONE + "  s : text\ntable a: each row of t\n  x = float(s)"
    assert run(program, pa.table({"id": ids(4), "s": ["1e400", "-1e400", "1e-400", "1e4x"]})) == [math.inf, -math.inf, 0.0, None]


def test_a_time_that_is_known_to_be_there_is_still_earlier(run):
    program = SERIES + "table a: each row of t\n  let p = prior(ts)\n  x = last(t of sym through p).size if p is present else 0"
    assert run(program, trades()) == [0, 1, 2, 0, 4]


def test_values_for_parameters():
    from sancho.check import check
    from sancho.compile import Compiler
    from sancho.reference import Reference
    kinds = {"int": (3, 3), "float": (2, 2.0), "decimal(5, 2)": (Decimal("1.50"), Decimal("1.50")), "text": ("a", "a"), "bool": (False, False), "date": (dt.date(2026, 1, 5),) * 2, "int?": (None, None),
             "instant": (dt.datetime(2026, 1, 5, 12, tzinfo=UTC),) * 2, "duration": (dt.timedelta(minutes=-1),) * 2}
    for kind, (value, wanted) in kinds.items():
        checked = check(f"parameter n : {kind}\ninput t\n  key id : int\ntable a: each row of t\n  x = n")
        assert [backend(checked, {"t": pa.table({"id": [1]})}, {"n": value}).run("a")["x"].to_pylist() for backend in (Reference, Compiler)] == [[wanted]] * 2
    wrong = {"int": (None, True, 1.0, 2**63), "float": ("1",), "decimal(5, 2)": (Decimal("1.555"), 1000), "date": (dt.datetime(2026, 1, 5),), "instant": (dt.datetime(2026, 1, 5),), "text": (b"a",)}
    for kind, values in wrong.items():
        checked = check(f"parameter n : {kind}\ninput t\n  key id : int\ntable a: each row of t\n  x = n")
        for value in values:
            for backend in (Reference, Compiler):
                with pytest.raises(RunError, match="the parameter n is"):
                    backend(checked, {"t": pa.table({"id": [1]})}, {"n": value})
    with pytest.raises(RunError, match="no parameter 'm'"):
        Compiler(checked, {}, {"n": "a", "m": 1})


@pytest.mark.parametrize("default, reason", [("9223372036854775807 + 1", "fit"), ("m + 1", "fit"), ("int(2.5)", "whole")])
def test_a_default_that_is_an_error(run, default, reason):
    """It is an error for every run that does not give another value, also if no table asks for it."""
    program = f"parameter m : int = 9223372036854775807\nparameter n : int = {default}\n" + ONE + "table a: each row of t\n  x = id"
    with pytest.raises(RunError, match=reason):
        run(program, pa.table({"id": ids(1)}))
    assert sancho.run(program, {"t": pa.table({"id": ids(1)})}, parameters={"n": 1})["x"].to_pylist() == [0]


def test_a_product_of_two_rows(run):
    """In one row the two are never large together, but in two rows they are."""
    data = pa.table({"id": ids(2), "p": decimals(30, 2, "100000000000000000000.00", "2.00"), "q": decimals(30, 2, "0.50", "100000000000000000000.00")})
    head = ONE + "  p : decimal(30, 2)\n  q : decimal(30, 2)\n"
    assert run(head + "table a: each row of t\n  x = 0 if id >= 0 else count(t as o where o.q * p > 5)", data) == [0, 0]
    assert run(head + "table a: each pair of t as a, t as b where a.id == b.id and a.p * b.q > 5\n  x = a.id", data) == [0, 1]
    with pytest.raises(RunError, match="fit"):
        run(head + "table a: each row of t\n  x = count(t as o where o.q * p > 5)", data)


def test_a_lookup_inside_what_is_made_of_other_rows(run):
    data = {"t": pa.table({"sym": ["A"] * 3, "ts": at(1, 2, 3), "price": [1.0] * 3, "size": [1, 2, 3]}), "u": pa.table({"key": [1, 2, 3], "n": [10, 20, 30]})}
    program = "input u\n  key key : int\n  n : int\n" + SERIES + "  define n = u[size].n\ntable a: each row of t\n"
    assert run(program + "  let r = t of sym through ts\n  x = sum(r.size) + count(r where exists(u as p where p.key > r.size))\n  y = sum(r.size) + sum(r.n)", data, "x", "y") == [[2, 5, 8], [11, 33, 66]]
    assert run(program + "  let r = last 2 rows of this\n  x = sum(r.size * count(u as p where p.key > r.size))", data) == [None, 4, 2]


def test_a_limit_in_time_and_known_by(run):
    program = SERIES + "input q\n  series s : text\n  time at : instant\n  known at + 2 s\n  v : int\ntable a: each row of t\n"
    program += "".join(f"  {name} = last(q of sym {cut} known by ts).v\n" for name, cut in (("x", "through ts - 1 s"), ("y", "through ts - 3 s"), ("z", "before ts - 2 s")))
    data = {"t": pa.table({"sym": ["A"] * 3, "ts": at(3, 4, 5), "price": [1.0] * 3, "size": [1, 2, 3]}), "q": pa.table({"s": ["A"] * 4, "at": at(0, 1, 2, 3), "v": [0, 1, 2, 3]})}
    assert run(program, data, "x", "y", "z") == [[1, 2, 3], [0, 1, 2], [0, 1, 2]]


REFUSED = {  # With what the message names, and what the interpreter gives for the rows of `trades`
    "sum((t as o where prior(o.size + size) > 4).size)": ("a row of another table", [0, 9, 12, 0, 15]),
    "first(r where r.size > 1).size": ("with a condition", [None, 2, 2, 4, 4]), "single(r where r.size == size).price": ("with a condition", [10.0, 30.0, 20.0, 5.0, 5.0]),
    "text(ts)": ("text", [f"2026-01-05T12:00:0{n}Z" for n in range(1, 6)]), 'text(time_of_day(ts - 1500 ms, "UTC"))': ("text", ["11:59:59.5", "12:00:00.5", "12:00:01.5", "12:00:02.5", "12:00:03.5"]),
    "text((ts - 2026-01-05T12:00:02Z) * 30)": ("text", ["-30 s", "0 s", "30 s", "1 min", "90 s"]),
    'replace("CAB", sym, "-")': ("replace", ["C-B"] * 3 + ["CA-"] * 2), "decayed_mean(history of size, half_life: 500 ns)": ("microseconds", [1.0, 2.0, 3.0, 4.0, 5.0]),
    "decimal(price, 38, 30)": ("decimal", [Decimal(n) for n in (10, 30, 20, 5, 5)]),
    "mod(decimal(size, 38, 0), 0.00000000000000000000000000000000003)": ("mod", [Decimal(f"{n}e-35") for n in (1, 2, 0, 1, 2)]),
    'instant(2026-01-31, time_of_day(ts, "UTC"), "UTC")': ("instant", [dt.datetime(2026, 1, 31, 12, 0, n, tzinfo=UTC) for n in range(1, 6)]),
}


@pytest.mark.parametrize("value", REFUSED)
def test_what_quixote_refuses(value):
    """The README names all of these. They have to come with a message, and the interpreter runs them."""
    program, (reason, rows) = SERIES + f"hindsight table a: each row of t\n  let r = last up to 3 rows of this\n  x = {value}", REFUSED[value]
    with pytest.raises(Unsupported, match=reason):
        sancho.run(program, {"t": trades()})
    assert sancho.run(program, {"t": trades()}, reference=True)["x"].to_pylist() == rows


def test_the_first_row_of_a_month_back():
    program = 'input t\n  time day : date in "UTC"\n  v : int\ntable a: each row of t\n  let r = last 1 month of this\n  x = first(r).v'
    data = {"t": pa.table({"day": pa.array([dt.date(2026, 1, 5), dt.date(2026, 1, 31), dt.date(2026, 2, 5), dt.date(2026, 2, 28), dt.date(2026, 3, 1)]), "v": [1, 2, 3, 4, 5]})}
    with pytest.raises(Unsupported, match="months"):
        sancho.run(program, data)
    assert sancho.run(program, data, reference=True)["x"].to_pylist() == [1, 1, 2, 2, 3]


LITERALS = {
    "2026-01-05T09:30:00.120Z": "2026-01-05T09:30:00.12Z", "2026-01-05T09:30+02:00": "2026-01-05T07:30Z", "1969-12-31T23:59:59.999999999Z": "1969-12-31T23:59:59.999999999Z", "09:30": "09:30", "00:00:07": "00:00:07",
    "-90 min": "-90 min", "1500 ms": "1500 ms", "120 min": "2 h", "0 h": "0 s", "2026-01-05": "2026-01-05", "1e300": "1e+300", "0.5e0": "0.5", "0.00000001": "0.00000001", "12.50": "12.50", "true": "true", "-7": "-7",
}


@pytest.mark.parametrize("value", LITERALS)
def test_a_value_as_text_is_a_literal_of_it(run, value):
    data = pa.table({"id": ids(1)})
    assert run(ONE + f"table a: each row of t\n  x = text({value})", data) == [LITERALS[value]]
    assert run(ONE + f"table a: each row of t\n  x = {LITERALS[value]} == {value}", data) == [True]


def test_what_is_made_of_constants_is_a_constant(run):
    program = ("let WIDTH = 2 * 5 min\nlet CITY = \"New_York\"\nlet FAST = false\n" + SERIES + 'table a: each row of t\n  let q = last(t of sym from ts - 2 * 1 s before ts)\n  bar = floor(ts, WIDTH)\n'
               '  day = date(ts, concat("America/", CITY))\n  most = quantile(history of price, 1 / 1)\n  near = decayed_mean(history of price, span: 3 if FAST else 1 + 0)\n  tenth = round(price / (3 * 1), 3 - 2)\n  last_size = q.size')
    table = run(program, trades(), "bar", "day", "most", "near", "tenth", "last_size")
    assert table == [[dt.datetime(2026, 1, 5, 12, tzinfo=UTC)] * 5, [dt.date(2026, 1, 5)] * 5, [10.0, 30.0, 30.0, 5.0, 5.0], [10.0, 30.0, 20.0, 5.0, 5.0], [3.3, 10.0, 6.7, 1.7, 1.7], [None, 1, 2, None, 4]]
    # A parameter is known only when the program runs.
    with pytest.raises(SanchoError, match="the length is a constant"):
        run("parameter n : int = 2\n" + SERIES + "table a: each row of t\n  x = floor(ts, n * 1 min)", trades())


def test_the_number_of_a_row_counts_rows_without_a_value(run):
    data = pa.table({"id": ids(3), "v": pa.array([10, None, 20], pa.int64())})
    program = "input t\n  order id : int\n  v : int?\ntable a: each row of t\n  x = count(history of 1)\n  y = count(history of v)"
    assert run(program, data, "x", "y") == [[1, 2, 3], [1, 1, 2]]


def test_groups_that_are_the_same_in_series_and_order(run):
    """Then their keys decide."""
    data = pa.table({"id": ids(5), "g": ["b", "a", "c", "b", "d"], "v": [3, 1, 2, 5, 4]})
    program = ONE + "  g : text\n  v : int\ntable a: each group of t by g\n"
    assert run(program + "  order o = count()\n  x = prior(max(v))", data, "g", "x") == [["a", "c", "d", "b"], [None, 1, 2, 4]]
    assert run(program + "  series s = 0\n  x = max(v)\n  first 2 rows", data, "g", "x") == [["a", "b"], [1, 5]]
    assert run(program + "  key least = min(v)\n  x = max(v)", data, "g", "x") == [["a", "c", "b", "d"], [1, 2, 5, 4]]


def test_a_median_is_between_its_neighbors():
    """The interpreter defines it, so it has to be exact. Quixote goes by way of floats."""
    data = {"t": pa.table({"id": ids(2), "n": [2**53 + 1, 2**53 + 2], "v": [-1e308, 1e308]})}
    rows = sancho.run(ONE + "  n : int\n  v : float\ntable a: one group of t\n  x = median(n)\n  y = median(v)\n  z = quantile(v, 0.25)", data, reference=True).to_pylist()
    assert rows == [{"x": float(2**53 + 2), "y": 0.0, "z": -5e307}]


def test_a_product_with_what_is_missing(run):
    data = pa.table({"id": ids(1), "p": decimals(30, 2, "100000000000000000000.00")})
    assert run(ONE + "  p : decimal(30, 2)\ntable a: each row of t\n  n : decimal(30, 2)? = missing\n  x = n * p", data) == [None]


def test_the_default_of_a_table_from_another_file():
    from sancho.check import check
    from sancho.compile import Compiler
    file = "input _t\n  key id : int\n  v : int\nlet _by = 2\ntable _copy(T): each row of T\n  x = v\ntable made(n, T = _copy(_t), by = _by): each row of T\n  y = (x + n) * by"
    data = {"_t": pa.table({"id": [1], "v": [5]})}
    assert Compiler(check('use made from "lib"\nlet _by = 7\ntable a = made(1)', None, {"lib": file}.__getitem__), data).run("a")["y"].to_pylist() == [12]


FORMS = {  # What can stand in the data for a type of the language
    "bool": [pa.bool_()], "int": [pa.int8(), pa.int32(), pa.int64(), pa.uint8(), pa.uint32()], "float": [pa.float32(), pa.float64(), pa.int32()], "text": [pa.string(), pa.large_string()],
    "date": [pa.date32()], "instant": [pa.timestamp(unit, zone) for unit in ("s", "ms", "us", "ns") for zone in ("UTC", "America/New_York")], "duration": [pa.duration(unit) for unit in ("s", "ms", "us", "ns")],
    "decimal(9, 2)": [pa.decimal128(5, 1), pa.decimal128(9, 2), pa.int8(), pa.int64()], "time_of_day": [pa.time32("s"), pa.time64("us")],
}


SIZES = {"s": 10**9, "ms": 10**6, "us": 1000, "ns": 1}


@pytest.mark.parametrize("kind, arrow", [(kind, arrow) for kind, forms in FORMS.items() for arrow in forms], ids=str)
def test_every_type_in_every_form(tmp_path, kind, arrow):
    """The same rows from an Arrow table and from files, in both backends."""
    values = [True, False, None] if kind == "bool" else ["a", "b", None] if kind == "text" else [5, 6, None]
    table = pa.table({"id": ids(3), "c": pa.array([None if v is None else Decimal(v) for v in values], arrow) if pa.types.is_decimal(arrow) else pa.array(values, arrow)})
    pq.write_table(table.slice(0, 2), tmp_path / "1.parquet")
    pq.write_table(table.slice(2), tmp_path / "2.parquet")
    program = ONE + f"  c : {kind}?\ntable a: each row of t\n  x = c\n  y = c == max(c within all)"
    want = sancho.run(program.replace("table a", "hindsight table a"), {"t": table}, reference=True)
    assert want["y"].to_pylist() == ([True, False, None] if kind == "bool" else [False, True, None])
    if kind in ("instant", "duration", "time_of_day"):  # In nanoseconds, whatever the data count.
        assert want["x"].cast(pa.int64()).to_pylist() == [5 * SIZES[arrow.unit], 6 * SIZES[arrow.unit], None]
    else:
        assert want["x"].to_pylist() == ([dt.date(1970, 1, 6), dt.date(1970, 1, 7), None] if kind == "date" else values)
    for data in (table, str(tmp_path / "*.parquet")):
        if kind == "time_of_day" and isinstance(data, str):
            with pytest.raises(Unsupported, match="time of day in the input"):
                sancho.run(program.replace("table a", "hindsight table a"), {"t": data})
            assert sancho.run(program.replace("table a", "hindsight table a"), {"t": data}, reference=True).equals(want)
        else:
            assert sancho.run(program.replace("table a", "hindsight table a"), {"t": data}).equals(want)


@pytest.mark.parametrize("kind, one, other", [
    ("duration", pa.duration("s"), pa.int64()), ("duration", pa.duration("s"), pa.duration("ms")), ("int", pa.int64(), pa.duration("s")), ("int", pa.int32(), pa.int64()),
    ("instant", pa.timestamp("us", "UTC"), pa.timestamp("us")), ("instant", pa.timestamp("ms", "UTC"), pa.timestamp("ns", "UTC")), ("date", pa.date32(), pa.int32()),
], ids=str)
def test_the_files_of_an_input_agree_on_its_types(run, tmp_path, kind, one, other):
    """What a number counts stands in the file, and another file could count something else."""
    for name, types in (("ab", (one, other)), ("ba", (other, one))):
        for n, arrow in enumerate(types):
            pq.write_table(pa.table({"id": pa.array([n], pa.int64()), "c": pa.array([7], arrow)}), tmp_path / f"{name}{n}.parquet")
        with pytest.raises(RunError, match="the files for t have c as .* and as .*; write them with one type"):
            run(ONE + f"  c : {kind}\ntable a: each row of t\n  x = c", str(tmp_path / f"{name}*.parquet"))


def test_files_with_different_columns(run, tmp_path, request):
    pq.write_table(pa.table({"id": pa.array([1], pa.int64()), "c": [5]}), tmp_path / "1.parquet")
    pq.write_table(pa.table({"c": [6], "more": ["m"], "id": pa.array([2], pa.int64())}), tmp_path / "2.parquet")
    program = ONE + "  c : int\ntable a: each row of t\n  x = c"
    if "quixote" in request.node.name:
        with pytest.raises(Unsupported, match="some for t have no column 'more'"):
            run(program, str(tmp_path / "*.parquet"))
    else:
        assert run(program, str(tmp_path / "*.parquet")) == [5, 6]
    with pytest.raises(RunError, match="the file 1.parquet for t has no column 'more'"):
        run(program.replace("  c : int\n", "  c : int\n  more : text?\n"), str(tmp_path / "*.parquet"))


def test_durations_in_files(run, tmp_path):
    for n, unit in enumerate(("s", "ms")):
        pq.write_table(pa.table({"id": pa.array([n], pa.int64()), "d": pa.array([2**32], pa.duration(unit))}), tmp_path / f"{n}.parquet")
    program = ONE + "  d : duration\ntable a: each row of t\n  x = d * 2 > 1 s"
    assert sancho.run(program, {"t": str(tmp_path / "0.parquet")})["x"].to_pylist() == [True]
    with pytest.raises(RunError, match="fit"):  # Its range counts in nanoseconds as well.
        sancho.run(program.replace("d * 2", "d + d + d"), {"t": pa.table({"id": ids(1), "d": pa.array([2**62], pa.duration("ns"))})})
    with pytest.raises(RunError, match="fit"):
        sancho.run(program.replace("d * 2", "d * 1000"), {"t": str(tmp_path / "0.parquet")})
    with pytest.raises(RunError, match="and as"):
        sancho.run(program, {"t": str(tmp_path / "*.parquet")})


def test_a_role_made_of_a_column_above(run):
    program = SERIES + "table a: each group of t by sym\n  n = count()\n  order o = n\n  x = prior(n)"
    assert run(program, trades(), "sym", "o", "x") == [["B", "A"], [2, 3], [None, 2]]


def test_a_date_before_the_time_zones(run):
    days = pa.table({"day": [dt.date(1950, 1, 1), dt.date(2026, 1, 5), dt.date(2026, 1, 6)], "v": [1.0, 0.0, 3.0]})
    head = 'input q\n  time day : date in "UTC"\n  v : float\n'
    data = {"q": days, "t": pa.table({"id": ids(1), "ts": at(0)})}
    assert run(head + "table a: each row of q\n  x = decayed_mean(last 1 rows of v, half_life: 24 h) if v == 3 else 0", {"q": days}) == [0, 0, 3]
    both = head + "input t\n  key id : int\n  time ts : instant\n"
    assert run(both + "hindsight table a: each row of t\n  x = count(q as o from date(ts, \"UTC\") - 3 days known by ts)", {**data, "t": pa.table({"id": ids(1), "ts": at(86400)})}) == [1]
    for program, tables in ((head + "table a: each row of q\n  x = decayed_mean(history of v, half_life: 24 h)", {"q": days}), (both + "hindsight table a: each row of t\n  x = count(q as o known by ts)", data)):
        with pytest.raises(RunError, match="1970 to 2199"):
            run(program, tables)


def test_marks_only_where_they_are_needed():
    program = SERIES + "table b: each row of t\n  hindsight keep all\n  y = size\ntable a: each row of b\n  x = size + y"
    assert sancho.run(program, {"t": trades()})["x"].to_pylist() == [2, 4, 6, 8, 10]
    with pytest.raises(SanchoError, match="hindsight"):
        sancho.check(SERIES + "table l: each row of t\n  hindsight z = next(size)\ntable b: each row of l\n  hindsight keep all\ntable a: each row of b\n  x = z")


def test_groups_within_that_depend_on_a_row_around():
    program = SERIES + "hindsight table a: each row of t\n  x = count(t as o where sum(size within (sym == o.sym)) > 7)"
    data = pa.table({"sym": ["A", "A", "B"], "ts": at(1, 2, 3), "price": [1.0] * 3, "size": [1, 2, 8]})
    assert sancho.run(program, {"t": data}, reference=True)["x"].to_pylist() == [0, 0, 3]


def test_private_tables_of_two_files():
    from sancho.check import check
    files = {name: f"input _t\n  key id : int\n  v : int\ntable {name}: each row of _t\n  x = _t.v" for name in ("one", "two")}
    checked = check('use one from "one"\nuse two from "two"\ntable a: each row of one\n  y = x + two[id].x', None, files.__getitem__)
    from sancho.compile import Compiler
    data = {"_t": pa.table({"id": [1], "v": [7]}), "_t of two": pa.table({"id": [1], "v": [5]})}
    assert Compiler(checked, data).run("a")["y"].to_pylist() == [12]


def test_a_query_beside_other_data(run):
    """It has a session of its own, and can run only once."""
    program = ONE + "  d : date\ninput u\n  key id : int\ntable b: each row of t, at from d through d + 1 day every 1 day\n  y = u[id] is present\ntable a: each row of b\n  x = y"
    query = qe.Session().from_arrow(pa.table({"id": ids(2), "d": [dt.date(2026, 1, 1)] * 2}))
    assert run(program, {"t": query, "u": pa.table({"id": ids(1)})}) == [True, True, False, False]


def test_a_date_after_the_last_one(run):
    data = pa.table({"id": ids(1), "d": pa.array([2932897], pa.int32()).cast(pa.date32())})
    with pytest.raises(RunError, match="1 and 9999"):
        run(ONE + "  d : date\ntable a: each row of t\n  x = year(d)", data)


def test_the_least_int_has_no_counterpart(run):
    data = pa.table({"id": ids(1)})
    assert run(ONE + "table a: each row of t\n  x = 1 if id == 0 else -(-9223372036854775808)", data) == [1]
    with pytest.raises(RunError):
        run(ONE + "table a: each row of t\n  x = -(-9223372036854775808) - id", data)


def test_a_weighted_mean_beyond_all_floats(run):
    assert run(ONE + "  v : float\n  w : float\ntable a: one group of t\n  x = mean(v, weight: w)", pa.table({"id": ids(2), "v": [1e308, 0.0], "w": [2.0, -1.0]})) == [math.inf]


def test_points_up_to_the_last_date(run):
    data = pa.table({"id": ids(1), "d": [dt.date(9999, 12, 30)]})
    assert run(ONE + "  d : date\ntable a: each row of t, at from d through 9999-12-31 every 1 day\n  x = at", data) == [dt.date(9999, 12, 30), dt.date(9999, 12, 31)]


def test_private_parameters_of_two_files():
    files = {name: f"parameter _n : int = {n}\nfunction {name}(x) = x * _n" for name, n in (("one", 1), ("two", 2))}
    program = 'use one from "one"\nuse two from "two"\nparameter _n : int = 10\ninput t\n  key id : int\ntable a: each row of t\n  x = one(id) + two(id) + _n'
    from sancho.check import check
    from sancho.compile import Compiler
    from sancho.reference import Reference
    checked, data = check(program, None, files.__getitem__), {"t": pa.table({"id": [5]})}
    assert [backend(checked, data, {"_n": 100}).run("a")["x"].to_pylist() for backend in (Reference, Compiler)] == [[115], [115]]
    public = {name: text.replace("_n", "n") for name, text in files.items()}
    with pytest.raises(SanchoError, match="two files have a parameter"):
        check('use one from "one"\nuse two from "two"\ninput t\n  key id : int', None, public.__getitem__)


def test_the_least_int(run):
    assert run(ONE + "table a: each row of t\n  x = -9223372036854775808", pa.table({"id": ids(1)})) == [-2**63]


@pytest.mark.parametrize("line, reason", [
    ("table a: each row of t, at from ts before ts + 1 h every back\n  x = size", "less than nothing"),
    ("table a: each row of t\n  x = sum(last back of size)", "less than nothing"),
    ("parameter n : int = 2\ntable a: each row of t\n  x = sum(last n rows of size)", "known only when it runs"),
    ("table a: each row of t\n  keep all\n  measure m = m + sum(size)", "made from itself"),
    ("input u\n  key id : int\n  n : int\ntable a: each row of u\n  x = id + 1\n  key n", "no column of this table"),
    ("input u\n  key id : int\n  v : float\ntable a: one group of u\n  x = decayed_mean(v, half_life: 1 min)", "needs the time of the rows"),
    ("input u\n  key id : int\n  at : instant?\ntable a: each group of u by time d = date(at, \"UTC\")\n  x = count()", "a time cannot be missing"),
    ("table a: each row of t\n  x = 9223372036854775808", "does not fit an int"),
    ("table a: each row of t\n  x = 0 if size > 0 else 1 if 200_000_000 h > 1 s else 2", "does not fit a duration"),
    ("table a: each group of t by sym, time ts, g = prior(size)\n  x = count()", "looks at other rows"),
    ("table a: each row of t, at from prior(ts) otherwise ts through ts every 1 s\n  x = size", "looks at other rows"),
    ("parameter n : int = missing\ntable a: each row of t\n  x = size + n", "can be missing"),
])
def test_refused(line, reason):
    with pytest.raises(SanchoError, match=reason):
        sancho.check(SERIES + "let back = -1 min\n" + line)


def test_a_size_can_be_computed(run):
    assert run(SERIES + "let n = 4 - 2\ntable a: each row of t\n  x = sum(last n rows of size)", trades()) == [None, 3, 5, None, 9]


@pytest.mark.parametrize("form", ["arrow", "query", "parquet"])
@pytest.mark.parametrize("values, reason", [(pa.array([1, None], pa.int64()), "missing values"), (pa.array([1.0, 1.9]), "the data have double")])
def test_data_that_do_not_fit(run, tmp_path, form, values, reason):
    table = pa.table({"id": ids(2), "n": values})
    if form == "query":
        table = qe.Session().from_arrow(table)
    elif form == "parquet":
        pq.write_table(table, tmp_path / "t.parquet")
        table = str(tmp_path / "t.parquet")
    with pytest.raises(RunError, match=reason):
        run(ONE + "  n : int\ntable a: each row of t\n  x = n", table)
