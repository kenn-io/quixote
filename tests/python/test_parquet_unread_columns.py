"""A Parquet file can have columns of a type that Quixote cannot read. That is an error only for a query that needs one."""
import datetime
import decimal
import os
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

TIMES = pa.array([datetime.datetime(2020, 1, 1), None, datetime.datetime(1900, 5, 5)], pa.timestamp("ns"))
# The column, and what the error says about its type.
UNREAD = {
    "time": (pa.array([datetime.time(1, 2), None, datetime.time(3, 4)], pa.time64("us")), "INT64 with the annotation TIME"),
    "time in ms": (pa.array([1, None, 3], pa.time32("ms")), "INT32 with the annotation TIME"),
    "int96": (TIMES, "INT96"),
    "fixed bytes": (pa.array([b"abcde", None, b"fghij"], pa.binary(5)), r"FIXED_LEN_BYTE_ARRAY\(5\)"),
    "uuid": (pa.array([uuid.UUID(int=i).bytes for i in range(3)], pa.uuid()), r"FIXED_LEN_BYTE_ARRAY\(16\) with the annotation UUID"),
    "half": (pa.array([1.5, None, 2.5], pa.float16()), r"FIXED_LEN_BYTE_ARRAY\(2\) with the annotation FLOAT16"),
    "null": (pa.nulls(3), "INT32 with the annotation UNKNOWN"),
    "wide decimal": (pa.array([decimal.Decimal(10) ** 60] * 3, pa.decimal256(70, 0)), "byte widths above 16"),
}


def write(path, column, **others):
    table = pa.table({"i": pa.array([1, 2, 3], pa.int64()), "x": column, "s": ["a", "b", None], **others})
    pq.write_table(table, path, use_deprecated_int96_timestamps=column is TIMES)
    return str(path)


@pytest.fixture
def path(tmp_path):
    return write(tmp_path / "t.parquet", UNREAD["time"][0])


def rows(query):
    return query.collect().to_arrow().to_pylist()


def sql(session, text, **paths):
    for name, path in paths.items():
        text = text.replace(f"{{{name}}}", f"read_parquet('{path}')")
    return rows(session.sql(text))


@pytest.mark.parametrize("nested", ["no", "list", "struct", "map"])
@pytest.mark.parametrize("name", UNREAD)
def test_other_columns_can_be_read(tmp_path, name, nested):
    column, kind = UNREAD[name]
    if nested != "no" and name == "int96":
        pytest.skip("PyArrow writes INT96 for this file only as a column")
    if nested == "list":
        column = pa.ListArray.from_arrays(pa.array([0, 1, 2, 3], pa.int32()), column)
    elif nested == "struct":
        column = pa.StructArray.from_arrays([pa.array([1, 2, 3]), column], names=["a", "b"])
    elif nested == "map":
        column = pa.MapArray.from_arrays(pa.array([0, 1, 2, 3], pa.int32()), pa.array(["k"] * 3), column)
    path = write(tmp_path / "t.parquet", column)
    with qe.Session() as session:
        session.register("t", path)
        for table in ("t", "{f}"):
            assert sql(session, f"SELECT sum(i) AS n, count(*) AS c FROM {table}", f=path) == [{"n": 6, "c": 3}]
            assert sql(session, f"SELECT s FROM {table} WHERE i > 1 AND s IS NOT NULL", f=path) == [{"s": "b"}]
            assert sql(session, f"SELECT * EXCLUDE (x) FROM {table} LIMIT 1", f=path) == [{"i": 1, "s": "a"}]
            for query in ("SELECT x FROM", "SELECT i, X IS NULL AS n FROM", "SELECT * FROM", "SELECT count(x) AS n FROM"):
                with pytest.raises(NotImplementedError, match=f"cannot read the Parquet column 'x': .*{kind}"):
                    sql(session, f"{query} {table}", f=path)
        assert rows(session.scan_parquet(path, columns=["s", "i"])) == [{"s": "a", "i": 1}, {"s": "b", "i": 2}, {"s": None, "i": 3}]
        # Here is no name to wait for.
        with pytest.raises(NotImplementedError, match=f"cannot read the Parquet column 'x': .*{kind}.* Choose the columns to read"):
            session.scan_parquet(path)
        with pytest.raises(NotImplementedError, match=f"cannot read the Parquet column 'x': .*{kind}"):
            session.scan_parquet(path, columns=["i", "x"])


def test_a_file_without_any_column_that_can_be_read(tmp_path):
    pq.write_table(pa.table({"x": UNREAD["time"][0]}), tmp_path / "t.parquet")
    with qe.Session() as session, pytest.raises(NotImplementedError, match="cannot read the Parquet column 'x'"):
        sql(session, "SELECT count(*) AS n FROM {f}", f=tmp_path / "t.parquet")


def test_no_star_leaves_a_column_out(path):
    unread = "cannot read the Parquet column 'x'"
    with qe.Session() as session:
        session.register("t", path)
        session.execute("CREATE TABLE u AS SELECT 1::BIGINT AS i, 7 AS other")
        for query in ("SELECT * FROM t", "SELECT t.* FROM t", "SELECT * FROM t AS a JOIN u USING (i)", "SELECT a.* FROM t AS a, u",
                      "SELECT * EXCLUDE (i) FROM t", "WITH c AS (SELECT * FROM t) SELECT count(*) AS n FROM c",
                      "SELECT count(*) AS n FROM (SELECT * FROM t) AS q", "TABLE t", "SELECT i, other FROM u UNION ALL SELECT * FROM t",
                      "SELECT * REPLACE (0 AS i) FROM t", "SELECT * FROM t AS a(p, q)", "SELECT * EXCLUDE (a.x) FROM t AS a, t AS b"):
            with pytest.raises(NotImplementedError, match=unread):
                sql(session, query)
        for statement in ("CREATE TABLE c AS SELECT * FROM t", "CREATE VIEW c AS SELECT * FROM t", "INSERT INTO u SELECT * FROM t"):
            with pytest.raises(NotImplementedError, match=unread):
                session.execute(statement)
        columns = [(row["column_name"], row["column_type"]) for row in sql(session, "DESCRIBE t")]
        assert columns == [("i", "int64"), ("s", "utf8"), ("x", "cannot be read")]
        assert sql(session, "SELECT u.* FROM t JOIN u USING (i)") == [{"i": 1, "other": 7}]
        assert sql(session, "SELECT * EXCLUDE (x, s) FROM t JOIN u USING (i)") == [{"i": 1, "other": 7}]
        assert sql(session, "SELECT * EXCLUDE (a.x, b.x, s) FROM t AS a, t AS b WHERE a.i + b.i = 6") == [{"i": 3, "i_1": 3}]


def test_what_a_query_makes_of_the_file_has_its_own_columns(path):
    with qe.Session() as session:
        session.register("t", path)
        for query in ("SELECT * FROM (SELECT i FROM t) AS q", "WITH q AS (SELECT i FROM t) SELECT * FROM q", "SELECT * FROM (SELECT i FROM t GROUP BY i) AS q",
                      "SELECT * FROM (SELECT i FROM t UNION SELECT i FROM t) AS q", "SELECT * FROM (SELECT DISTINCT i FROM t) AS q",
                      "SELECT * FROM (SELECT i FROM t ORDER BY i LIMIT 9) AS q"):
            assert sorted(row["i"] for row in sql(session, query)) == [1, 2, 3]
        session.execute("CREATE VIEW v AS SELECT i, s FROM t")
        assert sql(session, "SELECT * FROM v WHERE i = 1") == [{"i": 1, "s": "a"}]
        with pytest.raises(ValueError, match="unknown column: x"):
            sql(session, "SELECT x FROM (SELECT i FROM t) AS q")
        # An alias is not the column of the file.
        assert sql(session, "SELECT -i AS x FROM t ORDER BY x LIMIT 1") == [{"x": -3}]


def test_no_other_column_stands_in_for_it(path):
    unread = "cannot read the Parquet column 'x'"
    with qe.Session() as session:
        session.register("t", path)
        session.execute("CREATE TABLE u AS SELECT 1::BIGINT AS i, 7::BIGINT AS x")
        with pytest.raises(ValueError, match="ambiguous column reference: x"):
            sql(session, "SELECT x FROM u JOIN t ON u.i = t.i")
        with pytest.raises(ValueError, match="ambiguous column reference: x"):
            sql(session, "SELECT t.i FROM u, t WHERE x = 7")
        assert sql(session, "SELECT u.x FROM u JOIN t ON u.i = t.i") == [{"x": 7}]
        for query in ("SELECT i FROM u WHERE i IN (SELECT x FROM t)", "SELECT (SELECT max(x) FROM t) AS m FROM u", "SELECT i AS x FROM t WHERE x = 1",
                      "SELECT i AS x FROM t GROUP BY x", "SELECT u.i FROM u JOIN t ON x = 7 AND t.i = 1", "SELECT x.a FROM t", "SELECT x.* FROM t",
                      "SELECT i FROM u WHERE i = (SELECT count(*) FROM t WHERE t.x IS NULL)", "SELECT i FROM u WHERE EXISTS (SELECT 1 FROM t WHERE x = 7)", "SELECT u.i FROM u JOIN t USING (x)",
                      "SELECT i FROM u NATURAL JOIN t", "SELECT i FROM t NATURAL JOIN u", "SELECT a.i FROM t AS a NATURAL JOIN t AS b"):
            with pytest.raises(NotImplementedError, match=unread):
                sql(session, query)


def test_all_files_have_the_same_columns(tmp_path, path):
    """Also those that cannot be read."""
    same = write(tmp_path / "same.parquet", UNREAD["time"][0])
    without = str(tmp_path / "without.parquet")
    pq.write_table(pq.read_table(path).drop_columns("x"), without)
    another = write(tmp_path / "another.parquet", pa.array([1, 2, 3]))
    more = write(tmp_path / "more.parquet", UNREAD["time"][0], y=UNREAD["half"][0])
    files = lambda *paths: "read_parquet([" + ", ".join(f"'{p}'" for p in paths) + "])"
    with qe.Session() as session:
        assert sql(session, f"SELECT sum(i) AS n FROM {files(path, same)}") == [{"n": 12}]
        with pytest.raises(NotImplementedError, match="cannot read the Parquet column 'x'"):
            sql(session, f"SELECT x FROM {files(path, same)}")
        for others in ((path, without), (without, path), (path, more), (more, path)):
            with pytest.raises(ValueError, match="Parquet column: [xy]"):
                sql(session, f"SELECT sum(i) AS n FROM {files(*others)}")
        # Only the first file decides what is left out.
        with pytest.raises(NotImplementedError, match="cannot read the Parquet column 'x'"):
            sql(session, f"SELECT sum(i) AS n FROM {files(another, path)}")


def test_a_registered_file_that_changes(path):
    with qe.Session() as session:
        session.register("t", path)
        for _ in range(2):
            assert sql(session, "SELECT sum(i) AS n FROM t") == [{"n": 6}]
            with pytest.raises(NotImplementedError, match="cannot read the Parquet column 'x'"):
                sql(session, "SELECT * FROM t")
        write(path, pa.array([4, 5, 6]))
        assert sql(session, "SELECT * FROM t WHERE i = 2") == [{"i": 2, "x": 5, "s": "b"}]
