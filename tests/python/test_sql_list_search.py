# SPDX-License-Identifier: MIT
"""The plan of a search in a list of constants, and parameters. The answers are in tests/sql_templates/list_search.py and
tests/sql/lists/searches.test."""

import pyarrow as pa
import pytest
import quixote as qe


def test_a_list_of_constants_takes_the_way_of_in():
    session = qe.Session()
    session.execute("CREATE TABLE t (id INTEGER, i INTEGER)")
    # So a filter can use it, for example to leave out row groups of a file.
    plan = lambda condition: session.sql(f"SELECT id FROM t WHERE {condition}").explain()
    assert plan("i = ANY([1, 2])") == plan("i IN [1, 2]") == plan("i IN (1, 2)")
    assert plan("i <> ALL([1, 2])") == plan("i NOT IN (1, 2)")


def test_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE p (a INTEGER, l SMALLINT[])")
        assert cur.adbc_prepare("SELECT ? = ANY(l) FROM p").types == [pa.int16()]
        assert cur.adbc_prepare("SELECT a = ANY([?, ?]) FROM p").types == [pa.int32(), pa.int32()]
        # The type that a parameter is said to have is one that the function takes.
        for call in ("cardinality(?)", "len(?)", "array_length(?)", "list_position(?, 1)", "list_contains(?, 1)", "1 IN ?"):
            cur.execute(f"SELECT {call}", (None,))
            assert cur.fetchall() == [(None,)], call
        cur.execute("SELECT len(?)", ("abc",))
        assert cur.fetchall() == [(3,)]
        cur.execute("INSERT INTO p VALUES (1, [1, 2]), (2, [])")
        cur.execute("SELECT a FROM p WHERE a = ANY([?, ?]) AND ? = ANY(l)", (1, 7, 2))
        assert cur.fetchall() == [(1,)]
