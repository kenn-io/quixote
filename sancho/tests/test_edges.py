"""Results that are written out by hand, for programs at the edges of the language. Both backends must give them."""
import datetime as dt
import math
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
import sancho
from sancho import RunError, SanchoError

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


def test_a_conversion_does_not_lose_digits(run):
    program = ONE + "  d : decimal(6, 2)\ntable a: each row of t\n  x = decimal(d, 5, 1)"
    assert run(program, pa.table({"id": ids(2), "d": pa.array([Decimal("1.20"), Decimal("-3.50")], pa.decimal128(6, 2))})) == [Decimal("1.2"), Decimal("-3.5")]
    with pytest.raises(RunError):
        run(program, pa.table({"id": ids(1), "d": pa.array([Decimal("1.25")], pa.decimal128(6, 2))}))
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


@pytest.mark.parametrize("line, reason", [
    ("table a: each row of t, at from ts before ts + 1 h every back\n  x = size", "less than nothing"),
    ("table a: each row of t\n  x = sum(last back of size)", "less than nothing"),
    ("parameter n : int = 2\ntable a: each row of t\n  x = sum(last n rows of size)", "known only when it runs"),
    ("table a: each row of t\n  keep all\n  measure m = m + sum(size)", "made from itself"),
    ("input u\n  key id : int\n  n : int\ntable a: each row of u\n  x = id + 1\n  key n", "no column of this table"),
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
