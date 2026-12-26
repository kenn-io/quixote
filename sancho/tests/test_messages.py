"""What somebody who knows SQL or Python writes first: the message names the form of Sancho, and that form is accepted."""
import pytest

from sancho.check import check
from sancho.syntax import SanchoError

INPUTS = """
let NY = "America/New_York"
input depts
  key id : int
  name : text
input depts_
  size : int
input quotes
  series sym : text
  time ts : instant
  bid : float
input trades
  series sym : text
  time ts : instant
  id : int
  size : int
  price : float
"""
ROW = "table t: each row of trades\n"
GROUP = "table t: each group of trades by sym\n  n = count()\n"

GUESSES = [
    # the lines of a table
    (GROUP + "  limit 5", "`first 5 rows`", GROUP + "  first 5 rows"),
    (GROUP + "  order by n", "`sort by size`", GROUP + "  sort by n"),
    (GROUP + "  ORDER BY n DESC", "`sort by size`", GROUP + "  sort by n"),
    (GROUP + "  sort n", "`sort by size`", GROUP + "  sort by n"),
    (GROUP + "  sort by n desc", "`sort by size down`", GROUP + "  sort by n down"),
    (GROUP + "  sort by n asc", "needs no word", GROUP + "  sort by n"),
    (ROW + "  WHERE size > 1\n  keep id", "`where` in small letters", ROW + "  where size > 1\n  keep id"),
    (ROW + "  n = count()\n  group by sym", "`table t: each group of trades by sym`", GROUP),
    (ROW + "  select id, size", "`keep price, size`", ROW + "  keep id, size"),
    (ROW + "  drop id", "`keep all except size`", ROW + "  keep all except id"),
    (ROW + "x = size", "indented by two spaces", ROW + "  x = size"),
    (ROW + "where size > 1", "indented by two spaces", ROW + "  where size > 1\n  keep id"),
    (ROW + "  # half\n  x = size", "begins with `--`", ROW + "  -- half\n  x = size"),
    # the first line of a table
    ("select size from trades", "made of tables, such as `table t: each row of trades`", ROW + "  keep size"),
    ("table t: select size from trades", "`each row of trades`", ROW + "  keep size"),
    ("table t: trades\n  keep size", "`each row of trades`", ROW + "  keep size"),
    ("table t = each row of trades\n  keep size", "`table t: each …`", ROW + "  keep size"),
    ("table t: each row of trades join depts on id\n  keep size", "looks into other tables by itself", ROW + "  x = depts[id].name"),
    ("table t: each row of trades union quotes\n  keep sym", "`each row of trades or quotes`", "table t: each row of trades or quotes\n  keep sym"),
    ("table t: each group of trades by floor(ts, 5 min)\n  n = count()", "`by sym, start = floor(ts, 5 min)`",
     "table t: each group of trades by sym, start = floor(ts, 5 min)\n  n = count()"),
    ("table t: each row of depts_ where size > 1", "`keep all` for those of depts_", "table t: each row of depts_ where size > 1\n  keep all"),
    # signs
    (ROW + "  x = sym == 'a'", "in double quotes", ROW + '  x = sym == "a"'),
    (ROW + "  x = size <> 1", "`!=`", ROW + "  x = size != 1"),
    (ROW + "  x = size = 1", "'=='", ROW + "  x = size == 1"),
    (ROW + "  x = size > 1 && id > 1", "`and`", ROW + "  x = size > 1 and id > 1"),
    (ROW + "  x = size > 1 || id > 1", "`or`", ROW + "  x = size > 1 or id > 1"),
    (ROW + "  x = !(size > 1)", "`not`", ROW + "  x = not (size > 1)"),
    (ROW + "  x = size % 2", "`mod(a, b)`", ROW + "  x = mod(size, 2)"),
    (ROW + "  x = size ** 2", "`x ^ 2`", ROW + "  x = size ^ 2"),
    (ROW + "  x = size // 2", "`floor(a / b)`", ROW + "  x = floor(size / 2)"),
    (ROW + "  x = size::float", "`float(x)`", ROW + "  x = float(size)"),
    (ROW + "  x = size in [1, 2]", "`x in (1, 2)`", ROW + "  x = size in (1, 2)"),
    ("table t: each group of trades by sym\n  n = count(*)", "`count()`", GROUP),
    # words
    (ROW + "  x = case when size > 1 then 1 else 0 end", "`a if condition else b`", ROW + "  x = 1 if size > 1 else 0"),
    (ROW + "  x = if size > 1 then 1 else 0", "`a if condition else b`", ROW + "  x = 1 if size > 1 else 0"),
    (ROW + "  x = size if size > 1", "`else missing`", ROW + "  x = size if size > 1 else missing"),
    (ROW + "  x = size between 1 and 2", "`x from 1 through 2`", ROW + "  x = size from 1 through 2"),
    (ROW + "  x = size > 1 AND id > 1", "`and` in small letters", ROW + "  x = size > 1 and id > 1"),
    (ROW + "  x = NOT (size > 1)", "`not`", ROW + "  x = not (size > 1)"),
    (ROW + "  x = depts[id].name == null", "`missing`", ROW + "  x = depts[id].name is missing"),
    (ROW + "  x = depts[id].name is not null", "`x is present`", ROW + "  x = depts[id].name is present"),
    (ROW + "  x = depts[id].name is not present", "`x is missing`", ROW + "  x = depts[id].name is missing"),
    (ROW + "  x = True", "`true`", ROW + "  x = true"),
    (ROW + "  x = size as float", "`float(x)`", ROW + "  x = float(size)"),
    (ROW + "  x = last(quotes of sym as of ts).bid", "`before ts`", ROW + "  x = last(quotes of sym before ts).bid"),
    (ROW + "  x = ts + 5 minutes", "`5 min`", ROW + "  x = ts + 5 min"),
    (ROW + '  x = ts > "2026-01-31"', "without quotes", ROW + "  x = ts > 2026-01-31T09:30Z"),
    (ROW + "  x : decimal(5, 1) = decimal(size, 9, 2)", "`decimal(round(x, 1), 5, 1)`", ROW + "  x : decimal(5, 1) = decimal(round(decimal(size, 9, 2), 1), 5, 1)"),
    # functions
    (ROW + "  x = sum(size) over (partition by sym order by ts)", "`sum(history of size)`", ROW + "  x = sum(history of size)"),
    (ROW + "  x = lag(size)", "`prior(x)`", ROW + "  x = prior(size)"),
    (ROW + "  x = min(size, 5)", "`least(a, b)`", ROW + "  x = least(size, 5)"),
    (ROW + "  x = COALESCE(size, 0)", "`x otherwise 0`", ROW + "  x = prior(size) otherwise 0"),
    (ROW + "  x = date_trunc(ts)", "`floor(ts, 1 month, ZONE)`", ROW + "  x = floor(ts, 1 month, NY)"),
    (ROW + "  x = row_number()", "`count(history of 1)`", ROW + "  x = count(history of 1)"),
    (GROUP + "  x = AVG(price)", "`mean(x)`", GROUP + "  x = mean(price)"),
    (GROUP + "  x = Sum(price)", "`sum`", GROUP + "  x = sum(price)"),
]


@pytest.mark.parametrize("wrong, hint, right", GUESSES, ids=[wrong.replace(ROW, "").replace(GROUP, "").strip() for wrong, _, _ in GUESSES])
def test_a_guess_is_told_what_to_write(wrong, hint, right):
    with pytest.raises(SanchoError) as error:
        check(INPUTS + wrong)
    assert hint in (error.value.hint or "")
    check(INPUTS + right)


@pytest.mark.parametrize("line, instead", [
    ("share = n / sum(n)", "`sum(n within all)`"), ("x = max(n * 2)", "`max(… within all)`"), ("x = mean(price, weight: n)", "write `n`"),
    ("x = mean(sum(size))", "the value itself"), ("x = any(n > 1)", "the value itself"), ("x = arg_max(n, price)", "write `n`"),
    ("let half = n / 2\n  x = sum(half)", "write `half`"), ("x = count(where n > 1)", "second table"),
])
def test_an_aggregate_of_one_value_is_refused(line, instead):
    """`n / sum(n)` would be 1 / n in every row."""
    with pytest.raises(SanchoError, match="has one value for the whole group|the same for all rows of the group") as error:
        check(INPUTS + GROUP + "  " + line)
    assert instead in error.value.hint


@pytest.mark.parametrize("line", [
    "x = sum(n + size)", "x = sum(size where n > 1)", "x = sum(1)", "x = count(distinct sym)", "x = sum(size - mean(size))", "share = n / sum(n within all)",
    "x = sum(1 + 2)", "x = count(where depts[id].name is present)", "x = sum(count(quotes of sym before ts))", "x = mean(price, weight: 1)",
])
def test_an_aggregate_that_reads_its_rows_is_accepted(line):
    check(INPUTS + GROUP.replace("table", "hindsight table") + "  " + line)


def test_a_total_of_one_group_is_not_added_up_again():
    with pytest.raises(SanchoError, match="write `total`: there is only one group"):
        check(INPUTS + "table t: one group of trades\n  total = sum(size)\n  share = total / sum(total)")
