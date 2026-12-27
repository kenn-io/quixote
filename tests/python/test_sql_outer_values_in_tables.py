"""Parameters in subqueries that read the outer query. The answers are in tests/sql_templates/outer_values.py and
tests/sql/subqueries/derived_tables.test."""
import duckdb
import pyarrow as pa
import pytest

T = pa.table({"id": range(1, 9), "k": [1, 2, 2, 3, None, 5, 1, None], "v": [10, 25, 7, None, 40, 3, 10, 0]})
U = pa.table({"k": [1, 1, 2, 2, 2, 4, None, 5], "w": [5, 15, 15, 30, None, 1, 8, 3]})


def test_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    from quixote import adbc

    query = ("SELECT id, (SELECT count(*) FROM (SELECT u.w AS y FROM u WHERE u.k = t.k AND u.w > ? UNION ALL SELECT ?) q WHERE y < ?) AS c "
             "FROM t WHERE id < 5 ORDER BY id")
    with adbc.connect() as connection, connection.cursor() as cursor, duckdb.connect() as duck:
        for name, table in (("t", T), ("u", U)):
            cursor.adbc_ingest(name, table)
            duck.register(name, table)
        cursor.execute(query, (4, 3, 20))
        assert cursor.fetchall() == duck.execute(query, (4, 3, 20)).fetchall()
