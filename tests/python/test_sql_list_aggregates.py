# SPDX-License-Identifier: MIT
"""Parameters in list_max() and its relatives. The answers are in tests/sql/lists/one_value.test."""

import pytest


def test_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        # The type that a parameter is said to have is one that the function takes.
        for call in ("list_max(?)", "list_sum(?)", "list_avg(?)", "list_count(?)", "list_first(?)", "list_last(?)", "list_any_value(?)",
                     "list_bool_and(?)", "list_string_agg(?)", "array_to_string(?, ',')", "list_aggregate(?, 'max')"):
            assert cur.adbc_prepare(f"SELECT {call}").types[0].value_type is not None, call
            cur.execute(f"SELECT {call}", (None,))
            assert cur.fetchall() == [(None,)], call
        cur.execute("SELECT list_max([?, 2, ?]), array_to_string(['a', ?], ?)", (1, 7, "b", "-"))
        assert cur.fetchall() == [(7, "a-b")]
