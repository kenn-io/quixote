# SPDX-License-Identifier: MIT
"""GROUP BY parsing stays bounded on wide or deeply nested grouping sets."""
import pytest

import quixote as qe

FROM = " FROM (SELECT 1::BIGINT AS a, 2::BIGINT AS b) t"


def test_wide_rollup_is_rejected_before_it_copies_every_key():
    # ROLLUP builds one set per element, each copying all earlier elements. A
    # wide leading tuple beside many trailing elements stays within the 1024-set
    # limit but would copy the tuple into every set. The key count is bounded.
    keys = "(" + ",".join("a" for _ in range(300)) + ")"
    trailing = ",".join("b" for _ in range(1000))
    with pytest.raises(ValueError, match="too many grouping keys"):
        qe.sql(f"SELECT 1{FROM} GROUP BY ROLLUP ({keys}, {trailing})").to_arrow()


def test_grouping_set_cross_product_is_rejected_before_it_copies_every_key():
    cube = "CUBE(" + ",".join("a" for _ in range(10)) + ")"  # 1024 sets
    tail = ",".join("a" for _ in range(300))
    with pytest.raises(ValueError, match="too many grouping keys"):
        qe.sql(f"SELECT 1{FROM} GROUP BY {cube},{tail}").to_arrow()


def test_deeply_nested_grouping_subquery_does_not_blow_up_parsing():
    # A grouping element that is a parenthesized expression ending in an operator
    # used to be parsed twice, so nesting it inside a subquery per level made
    # parsing take 2**depth time. It now stops with an error instead of hanging.
    # 30 levels stay under the nesting-depth limit, so without the bounds this is
    # the exponential case rather than a depth error. Either the parse-work bound
    # or the grouping-key bound stops it; both are fast and raise ValueError.
    expr = "1"
    for _ in range(30):
        expr = f"(0+(SELECT 1 GROUP BY ROLLUP({expr}+1)))"
    with pytest.raises(ValueError, match="too complex to parse|too many grouping keys"):
        qe.sql(f"SELECT {expr}").to_arrow()


def test_a_large_key_copied_into_many_sets_is_rejected():
    # The bound counts expression nodes, not keys, so one big key (here a call
    # with thousands of arguments) copied into every set of a ROLLUP is caught,
    # while the same key used once in an ordinary GROUP BY is fine.
    big = "coalesce(" + ",".join("a" for _ in range(3000)) + ")"
    trailing = ",".join(f"a + {i}" for i in range(400))
    with pytest.raises(ValueError, match="too many grouping keys"):
        qe.sql(f"SELECT 1{FROM} GROUP BY ROLLUP (({big}), {trailing})").to_arrow()
    assert qe.sql(f"SELECT {big} AS g, count(*) AS n{FROM} GROUP BY 1").to_arrow().num_rows == 1


def test_a_subquery_group_by_does_not_reset_the_statement_bound():
    # The node bound resets once per statement, not once per GROUP BY clause. A
    # statement with two GROUP BY clauses -- one in a subquery -- must charge both
    # against the same running count. Here each ROLLUP expands to about 0.72M of
    # the ~1.05M limit, under it on its own, but together they cross it. The
    # "too many grouping keys" error can only fire if the count carries across
    # the subquery; a per-clause reset would leave the last clause (0.72M) under
    # the limit and let the query through to a different error.
    inner_keys = ",".join("b" for _ in range(850))
    inner = f"SELECT 1 FROM (SELECT 1::BIGINT AS b) u GROUP BY ROLLUP ({inner_keys})"
    outer_keys = ",".join("a" for _ in range(850))
    sql = f"SELECT ({inner}) AS k{FROM} GROUP BY ROLLUP ({outer_keys})"
    with pytest.raises(ValueError, match="too many grouping keys"):
        qe.sql(sql).to_arrow()


def test_ordinary_grouping_sets_still_work():
    assert qe.sql(f"SELECT a, b, count(*) AS n{FROM} GROUP BY CUBE (a, b)").to_arrow().num_rows == 4
    # A parenthesized expression key that continues with an operator still parses.
    assert qe.sql(f"SELECT (a + 1) * 2 AS e, count(*) AS n{FROM} GROUP BY ROLLUP ((a + 1) * 2)").to_arrow().num_rows == 2
