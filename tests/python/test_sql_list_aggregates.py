# SPDX-License-Identifier: MIT
"""Parameters and lengths of time in list_max() and its relatives. The other answers are in tests/sql/lists/one_value.test."""

import pyarrow as pa
import pytest
import quixote as qe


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


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
def test_lengths_of_time_in_every_unit(unit):
    """They have the unit of the list and the values of the same aggregate over rows. An average is a whole number of ticks, while that
    of the plain numbers beside it has a fraction."""
    ticks = [[1, 2, 4, None], [5], [], None, [None], [-3, -4], [2**62, -(2**62), 7]]
    length = pa.duration(unit)
    session = qe.Session()
    session.register("t", pa.table({"id": range(len(ticks)), "l": pa.array(ticks, pa.list_(length)), "n": pa.array(ticks, pa.list_(pa.int64()))}))
    names = ["sum", "avg", "min", "max"]
    lists = ", ".join(f"list_{name}(l) AS {name}" for name in names)
    rows = ", ".join(f"(SELECT {name}(x) FROM unnest(l) AS u(x)) AS {name}" for name in names)
    got = pa.table(session.sql(f"SELECT {lists} FROM t ORDER BY id").collect())
    assert got.schema.types == [length] * 4
    assert got.equals(pa.table(session.sql(f"SELECT {rows} FROM t ORDER BY id").collect()))
    assert got["sum"].cast(pa.int64()).to_pylist() == [7, 5, None, None, None, -7, 7]
    both = pa.table(session.sql("SELECT list_avg(l) AS length, list_avg(n) AS number FROM t WHERE id IN (0, 5) ORDER BY id").collect())
    assert both["length"].cast(pa.int64()).to_pylist() == [2, -4]
    assert both["number"].to_pylist() == [7 / 3, -3.5]
