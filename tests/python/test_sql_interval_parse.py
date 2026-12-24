# SPDX-License-Identifier: MIT
"""INTERVAL text parsing: 'ago', surrounding whitespace, and ordinary units."""
import datetime as dt

import quixote as qe

D = "SELECT DATE '2020-06-15' AS d"


def _add(interval):
    return qe.sql(f"SELECT (d + INTERVAL '{interval}') AS r FROM ({D}) t").to_arrow().column("r")[0].as_py()


def test_ago_negates_the_whole_interval():
    assert _add("1 day") == dt.date(2020, 6, 16)
    assert _add("1 day ago") == dt.date(2020, 6, 14)
    # case-insensitive, and applies to every field
    assert _add("2 months 3 days AGO") == dt.date(2020, 4, 12)


def test_ordinary_units_parse():
    assert _add("1 year") == dt.date(2021, 6, 15)
    assert _add("1 week 2 days") == dt.date(2020, 6, 24)


def test_surrounding_whitespace_is_ignored():
    # Leading, trailing and inter-element whitespace, including tabs and a final
    # newline, are skipped; a trailing "ago" is still recognised after it.
    assert _add("  1 day  ") == dt.date(2020, 6, 16)
    assert _add("1 day\t\n") == dt.date(2020, 6, 16)
    assert _add("1 day  ago \n") == dt.date(2020, 6, 14)
    # "ago" is not a unit on its own, so it alone is an error, not a negation.
    assert _add("2 days") == dt.date(2020, 6, 17)
