# SPDX-License-Identifier: MIT
"""Plans in which each level reads the one before it. Preparing them must not go through all levels again at each one."""
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, memory_limit="256 MiB") as runtime, qe.Session(runtime) as s:
        yield s


# If the work doubled with each level, these would not end.
@pytest.mark.parametrize("last, expected", [
    ("a", {"a": [1]}), ("sum(b) AS b", {"b": [2 * 61]}), ("count(*) AS n", {"n": [61]}), ("sum(a) AS a, sum(b) AS b", {"a": [61], "b": [2 * 61]}),
], ids=["one column", "computed", "none", "both"])
def test_chain_of_union_all(session, last, expected):
    levels = "".join(f", t{i} AS (SELECT a, a + 1 AS b FROM t{i - 1} UNION ALL SELECT 1::BIGINT, 2::BIGINT)" for i in range(1, 61))
    limit = " LIMIT 1" if last == "a" else ""
    query = session.sql(f"WITH t0 AS (SELECT 1::BIGINT AS a, 2::BIGINT AS b){levels} SELECT {last} FROM t60{limit}")
    assert query.collect().to_arrow().to_pydict() == expected


def test_chain_of_union_all_over_a_join(session):
    levels = "".join(f", t{i} AS (SELECT l.k, l.v + 1 AS v FROM t{i - 1} l JOIN u USING (k) UNION ALL SELECT k, 0::BIGINT FROM u)" for i in range(1, 41))
    query = session.sql(f"WITH u AS (SELECT * FROM (VALUES (1::BIGINT), (2)) v(k)), t0 AS (SELECT k, 0::BIGINT AS v FROM u){levels} SELECT count(*) AS n, sum(v) AS v FROM t40")
    assert query.collect().to_arrow().to_pylist() == [{"n": 2 * 41, "v": 2 * sum(range(41))}]
