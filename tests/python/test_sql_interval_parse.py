# SPDX-License-Identifier: MIT
"""INTERVAL text parsing: 'ago', long literals, and ordinary units."""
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


def test_a_long_interval_literal_sums_its_parts():
    # Many repeated units parse in time linear in the text (a word that is not
    # "ago" is no longer folded against the whole remaining text each element).
    total = qe.sql(
        f"SELECT (d + INTERVAL '{'1 second ' * 5000}') AS r FROM ({D}) t"
    ).to_arrow().column("r")[0].as_py()
    assert total == dt.datetime(2020, 6, 15) + dt.timedelta(seconds=5000)


def test_long_literal_with_many_trailing_spaces_is_linear():
    # Trailing spaces are dropped once, not rescanned from the end per element,
    # so a run of elements followed by an equally long run of spaces is linear.
    literal = "1 second " * 5000 + " " * 20000
    total = qe.sql(
        f"SELECT (d + INTERVAL '{literal}') AS r FROM ({D}) t"
    ).to_arrow().column("r")[0].as_py()
    assert total == dt.datetime(2020, 6, 15) + dt.timedelta(seconds=5000)
