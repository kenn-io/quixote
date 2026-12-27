"""The table functions range and generate_series from Python. tests/sql_templates/ranges.py compares their rows with DuckDB."""
import datetime
import os

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_one_column_in_order_without_nulls():
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        table = pa.table(session.sql("SELECT * FROM range(0, 1500000, 3)").collect())
    assert table.schema == pa.schema([pa.field("range", pa.int64(), nullable=False)])
    assert table.column(0).to_pylist() == list(range(0, 1500000, 3))


def test_long_series_need_no_memory():
    limit = 32 << 20
    with make_runtime(cpu_threads=2, memory_limit=2 * limit) as runtime, qe.Session(runtime, query_memory_limit=limit) as session:
        session.register("t", pa.table({"id": range(40)}))
        # 80 million elements of 8 bytes, and many more that nobody reads.
        for sql, answer in {"SELECT count(i) AS a, min(i) AS b, max(i) AS c FROM t, range(id, id + 2000000) r(i)": [{"a": 80_000_000, "b": 0, "c": 2_000_038}],
                            "SELECT unnest(range(id, 1000000000000000)) AS i FROM t LIMIT 3": [{"i": 0}, {"i": 1}, {"i": 2}]}.items():
            assert pa.table(session.sql(sql).collect()).to_pylist() == answer


def test_parameters():
    dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT * FROM generate_series(?, ? + 1, ?)", (1, 6, 3))
        assert cursor.fetchall() == [(1,), (4,), (7,)]
        assert cursor.adbc_prepare("SELECT range + ? AS x FROM range(?)").types == [pa.int64(), pa.int64()]
        dates = "SELECT CAST(d AS DATE) FROM generate_series(?, ?, INTERVAL 1 DAY) t(d)"
        assert cursor.adbc_prepare(dates).types == [pa.timestamp("us")] * 2
        cursor.execute(dates, (datetime.datetime(2024, 2, 28), datetime.datetime(2024, 3, 1)))
        assert cursor.fetchall() == [(datetime.date(2024, 2, 28),), (datetime.date(2024, 2, 29),), (datetime.date(2024, 3, 1),)]
        by_text = "SELECT count(*) FROM generate_series(DATE '2024-01-31', DATE '2024-04-30', ?)"
        assert cursor.adbc_prepare(by_text).types == [pa.string()]
        for step, count in (("1 month", 4), ("30 days", 4), ("-1 day", 0), (None, 0)):
            cursor.execute(by_text, (step,))
            assert cursor.fetchall() == [(count,)], step
        with pytest.raises(dbapi.Error, match="requires a step other than zero"):
            cursor.execute(by_text, ("0 days",))
        # The types are known before the values, so nothing can be wrong with the values yet.
        assert cursor.adbc_prepare("SELECT * FROM range(-9223372036854775808, ?)").types == [pa.int64()]
        assert cursor.adbc_prepare("SELECT * FROM range(1, ?, 0)").types == [pa.int64()]
        # A parameter inside an argument is an integer as well.
        for args in ("-?", "abs(?)", "0, -?, -1", "coalesce(?, 3)"):
            assert cursor.adbc_prepare(f"SELECT * FROM range({args})").types == [pa.int64()], args
        cursor.execute("SELECT * FROM range(-?)", (-3,))
        assert cursor.fetchall() == [(0,), (1,), (2,)]
        cursor.execute("SELECT * FROM range(-9223372036854775808, ?)", (-9223372036854775806,))
        assert cursor.fetchall() == [(-9223372036854775808,), (-9223372036854775807,)]
        with pytest.raises(dbapi.Error, match="too many rows"):
            cursor.execute("SELECT * FROM range(-9223372036854775808, ?)", (1,))
        cursor.execute("SELECT * FROM range(1, ?, 0)", (None,))
        assert cursor.fetchall() == []
        cursor.execute("SELECT * FROM range(?)", (None,))
        assert cursor.fetchall() == []


def test_a_name_with_many_underscores(engines):
    # The planner gives range another name in FROM, with two of them in front.
    for count in (1, 3, 4, 400_000):
        with pytest.raises(NotImplementedError, match="unknown SQL function"):
            engines[0].sql(f"SELECT {'_' * count}range(3)").collect()


def test_parameters_of_lists():
    dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        assert cursor.adbc_prepare("SELECT len(range(?, ? + 1, ?)) AS x").types == [pa.int64()] * 3
        cursor.execute("SELECT len(generate_series(?, ? + 1, ?)) AS x", (1, 6, 3))
        assert cursor.fetchall() == [(3,)]
        dates = "SELECT len(range(?, ?, INTERVAL 1 DAY)) AS x"
        assert cursor.adbc_prepare(dates).types == [pa.timestamp("us")] * 2
        cursor.execute(dates, (datetime.datetime(2024, 2, 28), datetime.datetime(2024, 3, 1)))
        assert cursor.fetchall() == [(2,)]
        by_text = "SELECT len(generate_series(DATE '2024-01-31', DATE '2024-04-30', ?)) AS x"
        assert cursor.adbc_prepare(by_text).types == [pa.string()]
        for step, count in (("1 month", 4), ("-1 day", 0), ("0 days", 0), (None, None)):
            cursor.execute(by_text, (step,))
            assert cursor.fetchall() == [(count,)], step
        cursor.execute("SELECT len(range(?)) AS x", (None,))
        assert cursor.fetchall() == [(None,)]
        with pytest.raises(dbapi.Error, match="at most 2147483647"):
            cursor.execute("SELECT len(range(?)) AS x", (2**40,)).fetchall()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("series, types", [
    ("generate_series(DATE '2024-01-31', DATE '2024-04-30', ?)", [pa.string()]),
    ("generate_series(?, ?, INTERVAL 1 DAY)", [pa.timestamp("us")] * 2), ("range(?, 9, ?)", [pa.int64()] * 2),
])
def test_parameters_beside_a_file_that_is_not_known(series, types):
    # The path of the file is a parameter too, so no plan exists, and each part gives its own types.
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        # Planning stops at the file, so it only reaches a series that comes before it.
        before = cursor.adbc_prepare(f"SELECT count(*) FROM {series} s JOIN read_parquet(?) p ON TRUE")
        assert before.types == [*types, pa.string()]
        after = cursor.adbc_prepare(f"SELECT count(*) FROM read_parquet(?) p JOIN {series} s ON TRUE")
        assert after.types == [pa.string(), *types]
