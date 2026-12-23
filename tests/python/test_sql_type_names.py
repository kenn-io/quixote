"""The names that typeof prints can be read again, also in front of a literal. Checked against DuckDB."""
import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "v": ["2024-02-29 13:45:07", "1969-12-31 23:59:58", "2024-01-01", None],
    "ts": pa.array([1709214307000000, -2000000, 0, None], pa.timestamp("us")),
    "d": pa.array([19782, -1, 0, None], pa.date32()),
    "h": ["13:45:07.123456789", "00:00:00", "23:59:59.9999", None],
})
UNITS = {"TIMESTAMP_S": pa.timestamp("s"), "TIMESTAMP_MS": pa.timestamp("ms"), "TIMESTAMP_US": pa.timestamp("us"),
         "TIMESTAMP_NS": pa.timestamp("ns"), "TIME_NS": pa.time64("ns")}
TIMESTAMPS = [name for name in UNITS if name != "TIME_NS"]


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        session.register("t", T)
        db.register("t", T)
        db.execute("SET TimeZone = 'UTC'")
        yield session, db


def check(engines, expression):
    session, db = engines
    sql = f"SELECT {expression} AS r FROM t"
    ours, theirs = pa.table(session.sql(sql).collect())["r"], db.sql(sql).to_arrow_table()["r"]
    assert ours.type == theirs.type
    if pa.types.is_temporal(ours.type):  # Python has no nanoseconds.
        ours, theirs = ours.cast(pa.int64()), theirs.cast(pa.int64())
    assert ours.to_pylist() == theirs.to_pylist()


@pytest.mark.parametrize("name", TIMESTAMPS)
@pytest.mark.parametrize("expression", [
    "CAST(v AS {0})", "ts::{0}", "d::{0}", "TRY_CAST('x' AS {0})", "{0} '2024-02-29 13:45:07'", "{0} '2024-02-29'",
    "{0} '1969-12-31 23:59:58'", "typeof(CAST(ts AS {0}))", "extract(year FROM {0} '2024-02-29')", "max(ts::{0})",
    "CAST(ts AS {0}) < TIMESTAMP '2000-01-01'",
])
def test_timestamps_of_a_unit(engines, name, expression):
    check(engines, expression.format(name))


@pytest.mark.parametrize("expression", [
    "TIMESTAMP_MS '2024-02-29 13:45:07.987'", "TIMESTAMP_US '1969-12-31 23:59:59.999999'", "TIMESTAMP_NS '2024-02-29 13:45:07.123456789'",
])
def test_the_digits_that_a_unit_holds(engines, expression):
    check(engines, expression)


def test_more_digits_are_cut_off(engines):
    # As in TIMESTAMP(0) and other casts to a coarser unit. DuckDB rounds to the nearest.
    row = pa.table(engines[0].sql(
        "SELECT TIMESTAMP_S '2024-02-29 13:45:07.9' AS a, CAST('2024-02-29 13:45:07.9' AS TIMESTAMP(0)) AS b, "
        "CAST(TIMESTAMP '1969-12-31 23:59:59.9999' AS TIMESTAMP_MS) AS c").collect())
    assert [column.cast(pa.int64())[0].as_py() for column in row.columns] == [1709214307, 1709214307, -1]


@pytest.mark.parametrize("expression", [
    "CAST(h AS TIME_NS)", "TIME_NS '13:45:07.123456789'", "typeof(CAST(h AS TIME_NS))", "time_ns '01:02:03'",
])
def test_times_in_nanoseconds(engines, expression):
    check(engines, expression)


@pytest.mark.parametrize("name", UNITS)
def test_typeof_prints_a_name_that_a_cast_reads(engines, name):
    session, _ = engines
    column = pa.table(session.sql(f"SELECT CAST(NULL AS {name}) AS r").collect())["r"]
    assert column.type == UNITS[name]
    printed = pa.table(session.sql(f"SELECT typeof(CAST(NULL AS {name})) AS r").collect())["r"][0].as_py()
    assert printed == name.replace("TIMESTAMP_US", "TIMESTAMP")
    assert pa.table(session.sql(f"SELECT CAST(NULL AS {printed}) AS r").collect())["r"].type == UNITS[name]


def test_the_types_of_a_table():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.execute(f"CREATE TABLE u ({', '.join(f'{name.lower()} {name}' for name in UNITS)})")
        assert pa.table(session.sql("SELECT * FROM u").collect()).schema.types == list(UNITS.values())
        # The words stay names of columns.
        assert pa.table(session.sql("SELECT timestamp_s, u.time_ns FROM u").collect()).column_names == ["timestamp_s", "time_ns"]


@pytest.mark.parametrize("sql", ["SELECT TIMESTAMP_S 'x'", "SELECT TIME_NS '25:00:00'", "SELECT CAST(NULL AS TIMESTAMP_MS(3))"])
def test_errors(engines, sql):
    with pytest.raises(ValueError, match="SQL error at line 1"):
        engines[0].sql(sql).collect()
