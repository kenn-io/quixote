# SPDX-License-Identifier: MIT
"""strftime/strptime format strings are bounded, and the usual ones still work."""
import datetime as dt

import pytest

import quixote as qe

T = "SELECT TIMESTAMP '2020-06-15 13:14:15' AS ts"


def _fmt(spec):
    return qe.sql(f"SELECT strftime(ts, '{spec}') AS x FROM ({T}) t").to_arrow().column("x")[0].as_py()


def test_common_formats_still_work():
    assert _fmt("%Y-%m-%d %H:%M:%S") == "2020-06-15 13:14:15"
    assert _fmt("%c") == "2020-06-15 13:14:15"   # shorthand for the above
    assert _fmt("%x %X") == "2020-06-15 13:14:15"
    parsed = qe.sql(
        f"SELECT strptime('2020-06-15 13:14:15', '%Y-%m-%d %H:%M:%S') AS x FROM ({T}) t"
    ).to_arrow().column("x")[0].as_py()
    assert parsed == dt.datetime(2020, 6, 15, 13, 14, 15)


def test_a_format_with_too_many_specifiers_is_rejected():
    # %c expands to several pieces each; a format made of thousands of them would
    # build hundreds of thousands of pieces. It is refused instead.
    with pytest.raises(ValueError, match="time format is too long"):
        qe.sql(f"SELECT strftime(ts, repeat('%c', 5000)) AS x FROM ({T}) t").to_arrow()
