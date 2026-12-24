# SPDX-License-Identifier: MIT
"""GROUP BY parsing stays bounded on wide or deeply nested grouping sets.

Crossing the shipped node cap copies close to a million expression nodes, so the
wide, cross-product, large-key and cross-subquery rejection paths live in the
native sql_test, which lowers the cap on the parsing thread and reaches them with
tiny inputs. Here we keep the ordinary grouping sets working and one rejection
that is already cheap at the shipped cap.
"""
import pytest

import quixote as qe

FROM = " FROM (SELECT 1::BIGINT AS a, 2::BIGINT AS b) t"


def test_deeply_nested_grouping_subquery_does_not_blow_up_parsing():
    # A grouping element that is a parenthesized expression ending in an operator
    # used to be parsed twice, so nesting it inside a subquery per level made
    # parsing take 2**depth time. It now stops with an error instead of hanging,
    # before copying much, so it is cheap even at the shipped cap. 30 levels stay
    # under the nesting-depth limit, so without the bounds this is the exponential
    # case rather than a depth error. The parse-work bound or the grouping-key
    # bound stops it; both are fast and raise ValueError.
    expr = "1"
    for _ in range(30):
        expr = f"(0+(SELECT 1 GROUP BY ROLLUP({expr}+1)))"
    with pytest.raises(ValueError, match="too complex to parse|too many grouping keys"):
        qe.sql(f"SELECT {expr}").to_arrow()


def test_ordinary_grouping_sets_still_work():
    assert qe.sql(f"SELECT a, b, count(*) AS n{FROM} GROUP BY CUBE (a, b)").to_arrow().num_rows == 4
    assert qe.sql(f"SELECT a, b, count(*) AS n{FROM} GROUP BY ROLLUP (a, b)").to_arrow().num_rows == 3
    assert qe.sql(f"SELECT a, count(*) AS n{FROM} GROUP BY GROUPING SETS ((a), ())").to_arrow().num_rows == 2
    # A parenthesized expression key that continues with an operator still parses.
    assert qe.sql(f"SELECT (a + 1) * 2 AS e, count(*) AS n{FROM} GROUP BY ROLLUP ((a + 1) * 2)").to_arrow().num_rows == 2
