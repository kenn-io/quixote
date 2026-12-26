"""executemany() of the ADBC driver gives what one execute() for each row gives."""
import datetime
import decimal

import pyarrow as pa
import pytest

adbc = pytest.importorskip("adbc_driver_manager.dbapi")

N = 300  # More than go into the table at once, and not a multiple of it.
D = decimal.Decimal


@pytest.fixture
def cursor():
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        yield cursor


def both_ways(cursor, columns, statement, rows):
    """Runs the statement with all rows and with each row alone. Returns the table and the error, if there is one."""
    results = []
    for together in (True, False):
        cursor.execute(f"CREATE OR REPLACE TABLE t ({columns})")
        error = None
        try:
            if together:
                cursor.executemany(statement, rows)
                assert cursor.rowcount == len(rows)
            else:
                for row in rows:
                    cursor.execute(statement, row)
        except adbc.Error as e:
            error = str(e)
        cursor.execute("SELECT * FROM t")
        results.append((cursor.fetch_arrow_table().to_pylist(), error))
    assert results[0] == results[1]
    return results[0]


@pytest.mark.parametrize("columns,values,rows", [
    ("a BIGINT, b VARCHAR, c DOUBLE", "?, ?, ?", [(k, None if k % 7 == 3 else f"ä {k}", k / 3) for k in range(N)]),
    # Every value takes the type of its column, not that of the values beside it.
    ("a INTEGER, b DECIMAL(9, 2), c DATE", "?, ?, ?", [(str(k), k / 8, "2024-02-29") for k in range(N)]),
    ("a VARCHAR, b DOUBLE, c BOOLEAN", "?, ?, ?", [(k, D(k) / 4, k % 2) for k in range(N)]),
    ("a TIMESTAMP, b BLOB, c TIME", "?, ?, ?", [(datetime.datetime(2024, 1, 1, 0, 0, k % 60, k), bytes([k % 256]), datetime.time(1, 2, k % 60)) for k in range(N)]),
    ("a BIGINT, b BIGINT, c VARCHAR", "?, -7, 'same'", [(k,) for k in range(N)]),
    ("a DATE, b DOUBLE, c INTEGER", "CAST(? AS DATE), -?, TRY_CAST(? AS INTEGER)", [("2024-01-31", k, "x" if k % 3 else str(k)) for k in range(N)]),
    # Other expressions still run for one row at a time.
    ("a BIGINT, b VARCHAR, c DOUBLE", "? + 1, upper(?), coalesce(?, 0.5)", [(k, f"row {k}", None if k % 2 else k) for k in range(N)]),
])
def test_values_of_many_rows(cursor, columns, values, rows):
    got, error = both_ways(cursor, columns, f"INSERT INTO t VALUES ({values})", rows)
    assert error is None and len(got) == N


def test_files_with_columns_in_another_order(cursor, tmp_path):
    import pyarrow.parquet as pq

    def written(name, columns):
        pq.write_table(pa.table(columns), tmp_path / name)
        return str(tmp_path / name)

    first = written("first.parquet", {"a": [1], "b": [2]})
    query = "SELECT * FROM read_parquet(?)"
    for other in ({"b": [44], "a": [55]}, {"B": [44], "A": [55]}, {"a": [55], "b": [44]}):
        paths = pa.table({"path": [first, written("other.parquet", other), first]})
        cursor.execute(query, paths)
        assert cursor.fetch_arrow_table().to_pylist() == [{"a": 1, "b": 2}, {"a": 55, "b": 44}, {"a": 1, "b": 2}]
        assert cursor.adbc_execute_schema(query, paths).names == ["a", "b"]
    for other, text in (({"x": [7], "b": [8]}, "row 2 .* there is no 'a'"), ({"a": [7], "b": [8], "c": [9]}, "row 2 .* 3 and not 2"),
                        ({"b": [8], "a": ["seven"]}, "type")):
        with pytest.raises(adbc.Error, match=text):
            cursor.execute(query, pa.table({"path": [first, written("other.parquet", other)]}))


def test_parameters_and_columns_in_another_order(cursor):
    got, error = both_ways(cursor, "a BIGINT, b VARCHAR, c BIGINT", "INSERT INTO t (c, b) VALUES ($2, $1)", [(f"row {k}", k) for k in range(N)])
    assert error is None
    assert got == [{"a": None, "b": f"row {k}", "c": k} for k in range(N)]


@pytest.mark.parametrize("wrong", [0, 1, 127, 128, 200, N - 1])
@pytest.mark.parametrize("columns,bad", [("a BIGINT, b INTEGER", "x"), ("a BIGINT, b VARCHAR NOT NULL", None)])
def test_an_error_leaves_the_rows_before_it(cursor, wrong, columns, bad):
    got, error = both_ways(cursor, columns, "INSERT INTO t VALUES (?, ?)", [(k, bad if k == wrong else str(k)) for k in range(N)])
    assert error is not None
    assert [row["a"] for row in got] == list(range(wrong))


@pytest.mark.parametrize("size", [600, 70_000])  # Too much for 128 rows together, and too much for two.
def test_long_texts(cursor, size):
    rows = [(str(k % 10) * (size if k % 9 else 3),) for k in range(140 if size < 1000 else 4)]
    got, error = both_ways(cursor, "a VARCHAR", "INSERT INTO t VALUES (?)", rows)
    assert error is None and [row["a"] for row in got] == [text for text, in rows]
    constant = "c" * size
    got, error = both_ways(cursor, "k BIGINT, a VARCHAR", f"INSERT INTO t VALUES (?, CAST('{constant}' AS VARCHAR))", [(k,) for k in range(len(rows))])
    assert error is None and got == [{"k": k, "a": constant} for k in range(len(rows))]


@pytest.mark.parametrize("rows", [2, 128, 129, 130, 256, N])
def test_the_statement_reports_one_count(cursor, rows):
    cursor.execute("CREATE TABLE t (a BIGINT)")
    with cursor.connection.cursor() as other:
        statement = cursor.adbc_statement
        statement.set_sql_query("INSERT INTO t VALUES (?)")
        statement.bind(pa.record_batch({"a": range(rows)}))
        for expected in (rows, 2 * rows):  # A binding can run again.
            stream, affected = statement.execute_query()
            assert pa.RecordBatchReader._import_from_c(stream.address).read_all().to_pydict() == {"Count": [rows]}
            assert affected in (-1, rows)
            other.execute("SELECT count(*) FROM t")
            assert other.fetchone()[0] == expected
