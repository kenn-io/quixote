# SPDX-License-Identifier: MIT
"""Parameters in l || m, list_concat, list_append and list_prepend. What they answer is in tests/sql_templates/list_joins.py."""
import pyarrow as pa
import pytest

INTS, TEXTS = pa.list_(pa.int32()), pa.list_(pa.string())
PARAMETERS = [(f"{name}(?)", [INTS]) for name in ("list_concat", "list_cat", "array_concat", "array_cat")]
PARAMETERS += [("list_concat(?, ?)", [INTS, INTS]), ("list_concat(?, l)", [INTS]), ("list_concat(l, ?)", [INTS]), ("list_concat(?, ?, l)", [INTS, INTS])]
PARAMETERS += [("list_concat(?, ['a'])", [TEXTS]), ("list_concat(?) || ['a']", [TEXTS]), ("list_concat([?], ?)", [pa.int32(), INTS])]
PARAMETERS += [(f"{name}(?, ?)", [INTS, pa.int32()]) for name in ("list_append", "array_append", "array_push_back", "array_push_front")]
PARAMETERS += [(f"{name}(?, ?)", [pa.int32(), INTS]) for name in ("list_prepend", "array_prepend")]
PARAMETERS += [("list_append(l, ?)", [pa.int32()]), ("list_append(?, 'a')", [TEXTS]), ("list_prepend(?, l)", [pa.int32()]), ("list_append([], ?)", [pa.int32()])]
PARAMETERS += [("? || l", [INTS]), ("l || ?", [INTS]), ("? || ['a']", [TEXTS]), ("l || [?]", [pa.int32()]), ("[?] || [?]", [pa.int32()] * 2)]
PARAMETERS += [("concat(?, l)", [INTS]), ("concat(l, ?)", [INTS]), ("concat(?)", [pa.string()]), ("? || ?", [pa.string()] * 2)]


@pytest.mark.parametrize(("call", "types"), PARAMETERS, ids=[call for call, _ in PARAMETERS])
def test_parameters(call, types):
    """Each parameter is said to have a type that the function takes, a NULL can be bound to it, and a wrong type fails."""
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE p (l INTEGER[])")
        cursor.execute("INSERT INTO p VALUES ([1, 2])")
        query = f"SELECT {call} AS x FROM p"
        assert cursor.adbc_prepare(query).types == types
        cursor.execute(query, (None,) * len(types))
        assert len(cursor.fetchall()) == 1
        # Lists cannot be bound yet, which says so itself. Anything else in the place of one is a wrong type.
        values = [7 if kind == pa.int32() else "a" for kind in types]
        if any(pa.types.is_list(kind) for kind in types):
            with pytest.raises(connection.ProgrammingError, match="joins lists only with lists"):
                cursor.execute(query, values)
            with pytest.raises(connection.NotSupportedError, match="unsupported parameter type: list"):
                cursor.execute(query, ([1],) * len(types))
        else:
            cursor.execute(query, values)
            assert len(cursor.fetchall()) == 1
        if types == [pa.int32()] and "l" in call.replace("list_", ""):
            with pytest.raises(connection.ProgrammingError, match="incompatible SQL types"):
                cursor.execute(query, ("a",))
