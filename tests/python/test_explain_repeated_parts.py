# SPDX-License-Identifier: MIT
"""EXPLAIN of a query that reads a part in several places."""
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def session():
    with make_runtime() as runtime, qe.Session(runtime) as s:
        s.execute("CREATE TABLE t AS SELECT 1::BIGINT AS x")
        yield s


def chain(levels):
    below = "".join(f", c{i} AS (SELECT * FROM c{i - 1} UNION ALL SELECT * FROM c{i - 1})" for i in range(1, levels + 1))
    return f"WITH c0 AS (SELECT x FROM t){below} SELECT * FROM c{levels}"


def test_a_part_in_a_few_places_shows_its_inputs_in_each(session):
    text = session.sql(chain(4)).explain()
    assert text.count("union all (table -> ") == 8 and text.count("union all (") == 15 and "#" not in text


def test_a_part_in_many_places_has_a_number(session):
    text = session.sql(chain(5)).explain()
    assert text.count("union all #1 (table -> ") == 1 and text.count("union all #1 -> ") == 15
    assert text.count("union all (") == 15 and "#2" not in text
    assert session.execute(f"EXPLAIN {chain(5)}").table.to_arrow().to_pylist()[0].popitem()[1] == text


# If the text had each part in every place, it would double with each level.
def test_a_query_of_many_levels(session):
    text = session.sql(chain(60)).explain()
    assert all(text.count(f"union all #{i} (") == 1 for i in range(1, 15)) and "#15" not in text


def test_nested_cubes(session):
    query = "SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d"
    for _ in range(12):
        query = f"SELECT * FROM ({query}) q GROUP BY CUBE(a, b, c, d)"
    text = session.sql(query).explain()
    assert text.count("group [") == 12 * 15 and "union all #1 (" in text
