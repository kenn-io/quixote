"""The bundled ADBC driver through adbc_driver_manager's DB-API layer."""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import importlib.metadata
import os

import pyarrow as pa
import pytest

adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
import adbc_driver_manager  # noqa: E402
import quixote.adbc as qadbc  # noqa: E402


@pytest.fixture
def conn():
    with qadbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as c:
        yield c


def test_driver_exports_only_adbc_entry_points():
    import ctypes

    library = ctypes.CDLL(str(qadbc.driver_path()))
    assert hasattr(library, "AdbcDriverInit") and hasattr(library, "QuixoteAdbcDriverInit")
    # Driver-manager names must not be exported, or loading beside a manager could interpose them.
    assert not hasattr(library, "AdbcDatabaseNew") and not hasattr(library, "AdbcStatementExecuteQuery")


def test_query_returns_arrow(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT x, x * 2 AS y FROM (VALUES (1), (2)) t(x) ORDER BY x")
        assert cur.fetch_arrow_table().to_pydict() == {"x": [1, 2], "y": [2, 4]}


def test_parameters_and_ddl(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base AS SELECT x FROM (VALUES (1), (2), (3)) t(x)")
        cur.execute("SELECT sum(x) AS s FROM base WHERE x >= ?", (2,))
        assert cur.fetchall() == [(5,)]


def test_cancel_reaches_the_schema_of_a_view(conn):
    # Each view reads the one before it twice, so that planning the last one takes a while.
    with conn.cursor() as cur:
        cur.execute("CREATE VIEW v0 AS SELECT 1 AS x")
        for i in range(1, 11):
            cur.execute(f"CREATE VIEW v{i} AS SELECT a.x FROM v{i - 1} a JOIN v{i - 1} b ON a.x = b.x")
    raw = conn.adbc_connection
    with ThreadPoolExecutor(1) as pool:
        # A cancel can come before the lookup begins or after it has decided. Then another one follows.
        for _ in range(200):
            lookup = pool.submit(lambda: raw.get_table_schema(catalog=None, db_schema=None, table_name="v10"))
            accepted = 0
            while not lookup.done():
                try:
                    raw.cancel()
                    accepted += 1
                except adbc_driver_manager.ProgrammingError as error:
                    assert "no operation to cancel" in str(error)
            if error := lookup.exception():
                assert isinstance(error, adbc_driver_manager.OperationalError) and "cancelled" in str(error) and accepted
                break
        else:
            pytest.fail("no lookup was cancelled")
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="no operation to cancel"):
        raw.cancel()


def test_cancel_ends_the_planning_of_its_own_statement(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE VIEW v0 AS SELECT 1 AS x")
        for i in range(1, 11):
            cur.execute(f"CREATE VIEW v{i} AS SELECT a.x FROM v{i - 1} a JOIN v{i - 1} b ON a.x = b.x")
    with unread_stream(conn) as rows, conn.cursor() as cur, ThreadPoolExecutor(1) as pool:
        statement = cur.adbc_statement
        statement.set_sql_query("SELECT x FROM v10")
        # A cancel can come before the planning begins or after it has ended. Then another one follows.
        for _ in range(200):
            planning = pool.submit(statement.execute_schema)
            cancel_until_done(statement, planning)
            if error := planning.exception():
                assert isinstance(error, adbc_driver_manager.OperationalError) and "cancelled" in str(error)
                break
        else:
            pytest.fail("no planning was cancelled")
        assert sum(batch.num_rows for batch in rows) == UNREAD


def test_cancel_ends_only_the_statement_that_writes(conn):
    with unread_stream(conn) as rows, conn.cursor() as cur, ThreadPoolExecutor(1) as pool:
        statement = cur.adbc_statement
        # Without a cancel it would run for years.
        statement.set_sql_query("CREATE TABLE big AS SELECT sum(a.x * b.x * c.x) AS x FROM range(100000) a(x), range(100000) b(x), range(100000) c(x)")
        writing = pool.submit(statement.execute_update)
        try:
            with qadbc.connect() as elsewhere, elsewhere.cursor() as queries:
                for _ in range(20):  # Meanwhile it has got to its rows. If it has not, the cancel ends it earlier.
                    queries.execute("SELECT 1")
        finally:
            cancel_until_done(statement, writing)
        error = writing.exception()
        assert isinstance(error, adbc_driver_manager.OperationalError) and "cancelled" in str(error)
        assert sum(batch.num_rows for batch in rows) == UNREAD


UNREAD = 1_000_000  # Far more rows than a stream makes before somebody reads them. As Arrow batches they cost next to nothing.


@contextlib.contextmanager
def unread_stream(conn):
    """The result of another statement, which has not ended yet, because nobody has read anything."""
    with contextlib.closing(adbc_driver_manager.AdbcStatement(conn.adbc_connection)) as statement:
        statement.set_sql_query(f"SELECT x FROM range({UNREAD}) t(x)")
        handle, _ = statement.execute_query()
        yield pa.RecordBatchReader._import_from_c(handle.address)


def cancel_until_done(statement, running):
    while not running.done():
        with contextlib.suppress(adbc_driver_manager.ProgrammingError):  # There is no operation to cancel.
            statement.cancel()


def test_ingest_and_metadata(conn):
    data = pa.table({"k": [1, 2, 3], "name": ["a", "b", "c"]})
    with conn.cursor() as cur:
        assert cur.adbc_ingest("people", data, mode="create") == 3
        cur.execute("SELECT name FROM people WHERE k > 1 ORDER BY k")
        assert cur.fetchall() == [("b",), ("c",)]
    assert conn.adbc_get_table_schema("people") == data.schema
    objects = conn.adbc_get_objects(depth="tables").read_all().to_pylist()
    tables = [t["table_name"] for c in objects for s in c["catalog_db_schemas"] for t in (s["db_schema_tables"] or [])]
    assert "people" in tables
    info = conn.adbc_get_info()
    assert info["vendor_name"] == "Quixote"


def test_declared_primary_key_through_sql(conn):
    # A connection has no register(); the statement is how it declares a key.
    people = pa.table({"k": [1, 2, 3], "name": ["a", "b", "a"]})
    visits = pa.table({"person": [1, 1, 2, 3, 3], "minutes": [5, 6, 7, 8, 9]})
    query = "SELECT k, name, sum(minutes) AS total FROM people JOIN visits ON k = person GROUP BY k, name ORDER BY k"

    def group_keys(cur):
        cur.execute("EXPLAIN " + query)
        (plan,), = cur.fetchall()
        group = next(stage for stage in plan.split(" -> ") if stage.startswith("group ["))
        return len(group[len("group ["):].partition("; ")[0].split(", "))

    with conn.cursor() as cur:
        cur.adbc_ingest("people", people, mode="create")
        cur.adbc_ingest("visits", visits, mode="create")
        cur.execute(query)
        plain = cur.fetch_arrow_table()
        assert group_keys(cur) == 2
        cur.execute("ALTER TABLE people ADD PRIMARY KEY (k) NOT ENFORCED")
        cur.execute("DESCRIBE people")
        assert [(row[0], row[3]) for row in cur.fetchall()] == [("k", "PRI"), ("name", "")]
        assert group_keys(cur) == 1
        cur.execute(query)
        assert cur.fetch_arrow_table().equals(plain)
        assert plain.to_pydict() == {"k": [1, 2, 3], "name": ["a", "b", "a"], "total": [11, 7, 17]}
        # Rows added later are not checked against the key, so it no longer holds.
        cur.adbc_ingest("people", pa.table({"k": [1], "name": ["twin"]}), mode="append")
        assert group_keys(cur) == 2
        cur.execute(query)
        assert cur.fetch_arrow_table().num_rows == 4
        with pytest.raises(adbc_dbapi.NotSupportedError, match="NOT ENFORCED"):
            cur.execute("ALTER TABLE people ADD PRIMARY KEY (k)")


def test_errors_map_to_dbapi(conn):
    with conn.cursor() as cur:
        with pytest.raises(adbc_dbapi.ProgrammingError):
            cur.execute("SELECT * FROM missing")
        with pytest.raises(adbc_dbapi.NotSupportedError):
            cur.execute("WITH RECURSIVE r(n) USING KEY (n) AS (SELECT 1) SELECT * FROM r")


def test_connections_share_the_database():
    import adbc_driver_manager

    with adbc_driver_manager.AdbcDatabase(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as db:
        with adbc_driver_manager.AdbcConnection(db) as first, adbc_driver_manager.AdbcConnection(db) as second:
            with adbc_driver_manager.AdbcStatement(first) as stmt:
                stmt.set_sql_query("CREATE TABLE shared AS SELECT 7 AS v")
                stmt.execute_update()
            with adbc_driver_manager.AdbcStatement(second) as stmt:
                stmt.set_sql_query("SELECT v FROM shared")
                handle, _ = stmt.execute_query()
                assert pa.RecordBatchReader._import_from_c(handle.address).read_all().to_pydict() == {"v": [7]}


def test_installed_manifest_loads_by_name_and_uri(tmp_path, monkeypatch):
    import tomllib

    path = qadbc.install_manifest(tmp_path)
    assert path == tmp_path / "quixote.toml"
    manifest = tomllib.loads(path.read_text())
    assert manifest["Driver"]["shared"] == str(qadbc.driver_path())
    assert manifest["Driver"]["entrypoint"] == "AdbcDriverInit"
    # Tools show these to people, so they must agree with the installed package.
    package = importlib.metadata.metadata("quixote-engine")
    assert (manifest["license"], manifest["version"]) == (package["License-Expression"], package["Version"])
    # ADBC driver managers (and tools such as databow) find quixote.toml by name.
    monkeypatch.setenv("ADBC_DRIVER_PATH", str(tmp_path))
    for kwargs in [dict(driver="quixote"), dict(uri="quixote://")]:
        with adbc_dbapi.connect(autocommit=True, **kwargs) as conn, conn.cursor() as cur:
            cur.execute("SELECT 42 AS answer")
            assert cur.fetchall() == [(42,)]


def test_statements_without_rows_report_a_count(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE t AS SELECT x FROM (VALUES (1), (2)) v(x)")
        assert cur.fetch_arrow_table().to_pydict() == {"Count": [2]}
        assert cur.rowcount == 2


def test_module_cli_prints_paths(capsys, tmp_path):
    assert qadbc._main(["path"]) == 0
    assert capsys.readouterr().out.strip() == str(qadbc.driver_path())
    assert qadbc._main(["install", "--dir", str(tmp_path)]) == 0
    assert (tmp_path / "quixote.toml").is_file()


def test_parameters_are_positional_and_exact(conn):
    with conn.cursor() as cur:
        # Python None binds as an Arrow null column and takes the placeholder's type.
        cur.execute("SELECT CAST(? AS BIGINT) AS a, CAST(? AS BIGINT) AS b", (None, 5))
        assert cur.fetchall() == [(None, 5)]
        # The driver's own parameter schema has anonymous fields; binding a batch with it works.
        schema = cur.adbc_prepare("SELECT CAST(? AS BIGINT) AS a, CAST(? AS BIGINT) AS b")
        assert [f.name for f in schema] == ["", ""]
        cur.execute("SELECT CAST(? AS BIGINT) AS a, CAST(? AS BIGINT) AS b",
                    pa.record_batch([pa.array([1]), pa.array([2])], schema=schema))
        assert cur.fetchall() == [(1, 2)]
        with pytest.raises(adbc_dbapi.ProgrammingError):
            cur.execute("SELECT ? AS v", (45, 70))
        # Rows from executemany do not leak into the next query on the cursor.
        cur.executemany("CREATE OR REPLACE TABLE many AS SELECT CAST(? AS BIGINT) AS v", [(1,), (2,)])
        cur.execute("SELECT v FROM many")
        assert cur.fetchall() == [(2,)]
        with pytest.raises(adbc_dbapi.ProgrammingError, match="view definition cannot use parameters"):
            cur.execute("CREATE VIEW pv AS SELECT ? AS id", (73,))
        with pytest.raises(adbc_dbapi.NotSupportedError):
            cur.execute("CREATE TABLE b AS SELECT ? AS x; SELECT x, ? FROM b", (10, 20))


def test_streams_ingest_across_connections():
    import adbc_driver_manager

    with adbc_driver_manager.AdbcDatabase(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as db:
        with adbc_driver_manager.AdbcConnection(db) as a, adbc_driver_manager.AdbcConnection(db) as b:
            with adbc_driver_manager.AdbcStatement(a) as source:
                source.set_sql_query("SELECT 5 AS v")
                handle, _ = source.execute_query()
                with adbc_driver_manager.AdbcStatement(b) as sink:
                    sink.set_options(**{"adbc.ingest.target_table": "copied"})
                    sink.bind_stream(handle)
                    assert sink.execute_update() == 1
            with adbc_driver_manager.AdbcStatement(b) as check:
                check.set_sql_query("SELECT v FROM copied")
                handle, _ = check.execute_query()
                assert pa.RecordBatchReader._import_from_c(handle.address).read_all().to_pydict() == {"v": [5]}


def test_metadata_follows_sql_visibility(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE shadow AS SELECT 1 AS main_id")
        cur.execute("CREATE TEMP TABLE shadow AS SELECT 2 AS tmp")
        assert conn.adbc_get_table_schema("shadow").names == ["tmp"]
        cur.execute("CREATE TABLE \"é\" AS SELECT 1 AS x")
        cur.execute("CREATE TABLE \"%abc\" AS SELECT 1 AS x")
        cur.execute("CREATE TABLE abc AS SELECT 1 AS x")

    def tables(pattern):
        objects = conn.adbc_get_objects(depth="tables", table_name_filter=pattern).read_all().to_pylist()
        return sorted(t["table_name"] for c in objects for s in c["catalog_db_schemas"] for t in (s["db_schema_tables"] or []))

    assert tables("_") == ["é"]
    assert tables("%abc") == ["%abc", "abc"]
    with conn.cursor() as cur:
        assert cur.adbc_execute_schema("EXPLAIN ANALYZE SELECT 1").names == ["plan"]


def test_a_parameter_beside_a_date_is_a_number_of_days(conn):
    import datetime

    with conn.cursor() as cur:
        day = datetime.date(2024, 1, 10)
        cases = [("SELECT DATE '2024-01-10' + ?", pa.int64(), 3, day + datetime.timedelta(days=3)),
                 ("SELECT ? + DATE '2024-01-10'", pa.int64(), 3, day + datetime.timedelta(days=3)),
                 ("SELECT DATE '2024-01-10' - ?", pa.int64(), 3, day - datetime.timedelta(days=3)),
                 # Only a date can have a date subtracted from it.
                 ("SELECT ? - DATE '2024-01-10'", pa.date32(), day + datetime.timedelta(days=3), 3)]
        for sql, typ, value, want in cases:
            schema = cur.adbc_prepare(sql)
            assert schema.field(0).type == typ, sql
            # A batch bound with the discovered schema runs.
            cur.execute(sql, pa.record_batch([pa.array([value], typ)], schema=schema))
            assert cur.fetchall() == [(want,)], sql
        # A bound date still subtracts as a date where the parameter would be taken for days.
        cur.execute("SELECT DATE '2024-01-10' - ?", (datetime.date(2024, 1, 1),))
        assert cur.fetchall() == [(9,)]
        # Arithmetic without a date keeps its integer parameter.
        assert cur.adbc_prepare("SELECT 1 + ?").field(0).type == pa.int64()
        assert cur.adbc_prepare("SELECT 1::SMALLINT BETWEEN ? AND 10").field(0).type == pa.int64()


def test_a_parameter_added_to_a_timestamp_is_a_length_of_time(conn):
    import datetime

    hour = datetime.timedelta(hours=1)
    with conn.cursor() as cur:
        for sql in ("SELECT TIMESTAMP '2024-01-10' + ?", "SELECT ? + TIMESTAMP '2024-01-10'"):
            schema = cur.adbc_prepare(sql)
            assert schema.field(0).type == pa.duration("us"), sql
            cur.execute(sql, pa.record_batch([pa.array([hour, None], pa.duration("us"))], schema=schema))
            assert cur.fetchall() == [(datetime.datetime(2024, 1, 10, 1),), (None,)], sql
            cur.execute(sql, (None,))
            assert cur.fetch_arrow_table().column(0).combine_chunks().equals(pa.array([None], pa.timestamp("us"))), sql


def test_a_datetime_beside_a_timestamp_of_another_unit(conn):
    import datetime

    with conn.cursor() as cur:
        for unit in ("ms", "ns"):
            cur.adbc_ingest(f"t_{unit}", pa.table({"i": [0, 1, 2], "t": pa.array([0, 1, 2], pa.timestamp(unit))}))
        late, between = datetime.datetime(9999, 12, 31), datetime.datetime(1970, 1, 1, 0, 0, 0, 1500)  # A tick and a half of ms.
        for table, condition, value, expected in (("t_ns", "t < ?", late, [0, 1, 2]), ("t_ns", "? <= t", late, []), ("t_ns", "t NOT IN (?)", late, [0, 1, 2]),
                                                  ("t_ms", "t < ?", between, [0, 1]), ("t_ms", "t = ?", between, [])):
            cur.execute(f"SELECT i FROM {table} WHERE {condition} ORDER BY i", (value,))
            assert [i for i, in cur.fetchall()] == expected, condition


def test_typed_parameters_need_no_inference(conn):
    import datetime

    with conn.cursor() as cur:
        # The placeholder's type comes from the bound date, not from the expression.
        cur.execute("SELECT ? + INTERVAL '1' DAY AS d", (datetime.date(2024, 1, 31),))
        assert cur.fetchall() == [(datetime.date(2024, 2, 1),)]
        # Timestamp and time parameters keep their unit and zone.
        for typ in [pa.timestamp("s"), pa.timestamp("ns", "Asia/Tokyo"), pa.time32("ms"), pa.time64("ns")]:
            cur.execute("SELECT ? AS t", pa.record_batch([pa.array([7], typ)], names=["t"]))
            out = cur.fetch_arrow_table()
            storage = pa.int32() if typ == pa.time32("ms") else pa.int64()
            assert out.schema.field("t").type == typ and out["t"].cast(storage).to_pylist() == [7]


def test_manifest_keeps_non_bmp_paths(tmp_path, monkeypatch):
    import tomllib

    driver = tmp_path / "drivers \U0001F600" / "libquixote_adbc.so"
    monkeypatch.setattr(qadbc, "driver_path", lambda: driver)
    path = qadbc.install_manifest(tmp_path)
    assert tomllib.loads(path.read_text(encoding="utf-8"))["Driver"]["shared"] == str(driver)


def test_adbc_view_metadata_tracks_replaced_base_table(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE vt AS SELECT 1 AS a")
        cur.execute("CREATE VIEW vv AS SELECT * FROM vt")
        assert [(f.name, f.type) for f in conn.adbc_get_table_schema("vv")] == [("a", pa.int64())]
        cur.execute("CREATE OR REPLACE TABLE vt AS SELECT 'hi' AS a, 2.5e0 AS b")
        expected = [("a", pa.string()), ("b", pa.float64())]
        assert [(f.name, f.type) for f in conn.adbc_get_table_schema("vv")] == expected
        assert [(f.name, f.type) for f in conn.adbc_get_table_schema("vv", db_schema_filter="main")] == expected
        objects = conn.adbc_get_objects(depth="all", table_name_filter="vv").read_all().to_pylist()
        cols = [
            (col["column_name"], col["xdbc_type_name"])
            for c in objects
            for s in c["catalog_db_schemas"]
            for t in (s["db_schema_tables"] or [])
            for col in (t["table_columns"] or [])
        ]
        assert cols == [("a", "utf8"), ("b", "float64")]


def test_lengths_of_time(conn):
    import datetime

    lengths = pa.array([5, None, -7], pa.duration("ms"))
    with conn.cursor() as cur:
        cur.adbc_ingest("waits", pa.table({"i": [1, 2, 3], "x": lengths}))
        cur.execute("SELECT x FROM waits ORDER BY i")
        assert cur.fetch_arrow_table()["x"].combine_chunks().equals(lengths)
        for unit in ("s", "ms", "us", "ns"):
            second = pa.array([{"s": 1, "ms": 10**3, "us": 10**6, "ns": 10**9}[unit]], pa.duration(unit))
            cur.execute("SELECT ? AS given, x + ? AS later FROM waits WHERE x < ? AND x > INTERVAL 0 DAY", pa.record_batch([second] * 3, names=["a", "b", "c"]))
            assert cur.fetch_arrow_table().to_pylist() == [{"given": datetime.timedelta(seconds=1), "later": datetime.timedelta(seconds=1, milliseconds=5)}]


def test_parameters_in_rows_of_values(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE p (a INTEGER, b VARCHAR)")
        assert cur.adbc_prepare("INSERT INTO p VALUES (?, ?), (?, 'x')").types == [pa.int32(), pa.string(), pa.int32()]
        cur.execute("INSERT INTO p VALUES (?, ?), (?, 'x'), (3, ?)", (1, "a", 2, None))
        cur.executemany("INSERT INTO p VALUES (?, ?), (0, 'z')", [(4, "d"), (5, "e")])
        cur.execute("SELECT * FROM p")
        assert cur.fetchall() == [(1, "a"), (2, "x"), (3, None), (4, "d"), (0, "z"), (5, "e"), (0, "z")]
        assert cur.adbc_prepare("SELECT * FROM (VALUES (?, 1), (2.5, ?)) v").types == [pa.decimal128(2, 1), pa.int64()]


def test_adbc_rejects_extension_parameters(conn):
    class UuidLike(pa.ExtensionType):
        def __init__(self):
            super().__init__(pa.int64(), "quixote.test.ext")

        def __arrow_ext_serialize__(self):
            return b""

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type, serialized):
            return cls()

    arr = pa.ExtensionArray.from_storage(UuidLike(), pa.array([7], type=pa.int64()))
    batch = pa.record_batch([arr], names=["p"])
    with conn.cursor() as cur:
        with pytest.raises(adbc_dbapi.NotSupportedError, match="extension"):
            cur.execute("SELECT ? AS x", batch)


def test_adbc_materialized_streams_invalidate_on_prepare(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE inv_src AS SELECT 1 AS x")
        cur.execute("EXPLAIN ANALYZE SELECT sum(x) AS s FROM inv_src")
        # Preparing the same statement invalidates the unread EXPLAIN ANALYZE stream.
        cur._stmt.prepare()
        with pytest.raises(adbc_dbapi.OperationalError):
            cur.fetch_arrow_table()


def test_dml_accepts_untyped_null_parameters(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE dml (d DATE, s VARCHAR)")
        cur.execute("INSERT INTO dml VALUES (DATE '2024-01-01', 'a')")
        # Python None binds as an Arrow null column; it takes the compared column's type.
        cur.execute("DELETE FROM dml WHERE d = ?", (None,))
        assert cur.rowcount == 0
        cur.execute("UPDATE dml SET s = 'b' WHERE s = ?", (None,))
        assert cur.rowcount == 0
        cur.execute("SELECT s FROM dml")
        assert cur.fetchall() == [("a",)]


def test_dictionary_expansion_counts_against_the_memory_limit():
    import adbc_driver_manager

    big = pa.DictionaryArray.from_arrays(pa.array([0] * 1000, pa.int32()), pa.array(["x" * 1_000_000]))
    reader = pa.RecordBatchReader.from_batches(pa.schema([("v", big.type)]), [pa.record_batch([big], names=["v"])])
    with adbc_driver_manager.AdbcDatabase(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit",
                                          **{"quixote.query_memory_limit": str(64 << 20)}) as db, \
            adbc_driver_manager.AdbcConnection(db) as conn, adbc_driver_manager.AdbcStatement(conn) as stmt:
        stmt.set_options(**{"adbc.ingest.target_table": "big"})
        with pytest.raises(adbc_driver_manager.Error, match="memory limit"):
            stmt.bind_stream(reader)


def test_constant_strings_convert_like_literals(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE times (t TIME)")
        cur.execute("INSERT INTO times VALUES (?)", ("00:00:01",))
        cur.execute("SELECT from_hex(?) AS b", ("4142",))
        assert cur.fetchall() == [(b"AB",)]
        cur.execute("SELECT CAST(t AS TIME) AS t FROM times")
        assert cur.fetch_arrow_table()["t"].cast(pa.int64()).to_pylist() == [1_000_000]


def test_execute_schema_matches_execution(conn):
    with conn.cursor() as cur:
        stmt = cur.adbc_statement
        stmt.set_sql_query("SELECT ? AS v")
        stmt.bind(pa.record_batch([pa.array([1, None], pa.int32())], names=["p"]))
        schema_handle = stmt.execute_schema()
        planned = pa.Schema._import_from_c(schema_handle.address)
        handle, _ = stmt.execute_query()
        result = pa.RecordBatchReader._import_from_c(handle.address).read_all()
        assert planned.field("v").nullable and result.schema.field("v").nullable
        assert result["v"].to_pylist() == [1, None]
        with pytest.raises(adbc_dbapi.ProgrammingError, match="does not exist"):
            cur.adbc_execute_schema("UPDATE never_created SET x = 1")


def test_update_reports_rows_changed_with_subquery_predicates(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE u (id INT, v INT)")
        cur.execute("INSERT INTO u VALUES (1, 10), (2, 20), (3, 30)")
        cur.execute("CREATE TABLE ref (id INT)")
        cur.execute("INSERT INTO ref VALUES (1), (3)")
        cur.execute("UPDATE u SET v = (SELECT max(id) FROM ref) WHERE id IN (SELECT id FROM ref)")
        assert cur.rowcount == 2
        cur.execute("DELETE FROM u WHERE id = (SELECT min(id) FROM ref)")
        assert cur.rowcount == 1
        cur.execute("SELECT id, v FROM u ORDER BY id")
        assert cur.fetchall() == [(2, 20), (3, 3)]


def test_prepared_insert_follows_the_current_table():
    with qadbc.connect() as conn, conn.cursor() as cur, conn.cursor() as ddl:
        stmt = cur.adbc_statement
        ddl.execute("CREATE TABLE r (v INTEGER)")
        stmt.set_sql_query("INSERT INTO r SELECT 1.9 UNION ALL SELECT 2.9")
        stmt.prepare()
        assert stmt.execute_update() == 2
        ddl.execute("CREATE OR REPLACE TABLE r (v DOUBLE)")
        assert stmt.execute_update() == 2  # the prepared statement was not rewritten in place
        ddl.execute("SELECT v FROM r")
        assert ddl.fetchall() == [(1.9,), (2.9,)]
        ddl.execute("CREATE TABLE b (x BLOB)")
        stmt.set_sql_query("INSERT INTO b VALUES (from_hex(?))")
        stmt.bind(pa.record_batch([pa.array(["4142"])], names=["p"]))
        schema_handle = stmt.execute_schema()
        assert pa.Schema._import_from_c(schema_handle.address).names == ["Count"]


def test_insert_parameters_take_destination_types(conn):
    import datetime

    with conn.cursor() as cur:
        cur.execute("CREATE TABLE days (d DATE)")
        assert cur.adbc_prepare("INSERT INTO days SELECT ?").field(0).type == pa.date32()
        # A use inside the source constrains the parameter before the column does.
        cur.execute("CREATE TABLE s (v VARCHAR)")
        assert cur.adbc_prepare("INSERT INTO s SELECT $1 WHERE $1 > 0").field(0).type == pa.int64()
        cur.execute("INSERT INTO s SELECT $1 WHERE $1 > 0", pa.record_batch([pa.nulls(1)], names=["p"]))
        assert cur.rowcount == 0
        # Null checks do not claim generic integer defaults over destination types
        # or typed comparisons.
        assert cur.adbc_prepare("INSERT INTO days SELECT $1 WHERE $1 IS NULL").field(0).type == pa.date32()
        cur.execute("INSERT INTO days SELECT $1 WHERE $1 IS NULL", pa.record_batch([pa.nulls(1)], names=["p"]))
        assert cur.rowcount == 1
        assert cur.adbc_prepare("INSERT INTO days SELECT $1 WHERE $1 IS NOT NULL").field(0).type == pa.date32()
        cur.execute("INSERT INTO days SELECT $1 WHERE $1 IS NOT NULL", pa.record_batch([pa.nulls(1)], names=["p"]))
        assert cur.rowcount == 0
        or_sql = "INSERT INTO days SELECT $1 WHERE $1 IS NULL OR $1 > DATE '2024-01-01'"
        assert cur.adbc_prepare(or_sql).field(0).type == pa.date32()
        cur.execute(or_sql, pa.record_batch([pa.nulls(1)], names=["p"]))
        assert cur.rowcount == 1
        and_sql = "INSERT INTO days SELECT $1 WHERE $1 IS NULL AND $1 = DATE '2024-01-01'"
        assert cur.adbc_prepare(and_sql).field(0).type == pa.date32()
        cur.execute(and_sql, pa.record_batch([pa.nulls(1)], names=["p"]))
        assert cur.rowcount == 0
        for sql, expected_rows in [
            ("INSERT INTO days SELECT $1 WHERE COALESCE($1, NULL) IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT $1 WHERE COALESCE(COALESCE($1, NULL), $1) IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT $1 WHERE COALESCE($1, COALESCE($1, NULL)) IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT $1 WHERE CASE WHEN TRUE THEN $1 ELSE NULL END IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT $1 WHERE CASE WHEN TRUE THEN COALESCE($1, NULL) ELSE $1 END IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT $1 WHERE $1 IN ($1) OR $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 WHERE $1 BETWEEN NULL AND NULL OR $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 FROM (SELECT LAG($1, 1, $1) OVER () AS w) WHERE $1 IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT $1 FROM (SELECT LEAD($1, 1, $1) OVER () AS w) WHERE $1 IS NULL AND $1 = DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT LAG($1, 1, $1) OVER ()", 1),
            ("INSERT INTO days SELECT CASE WHEN TRUE THEN $1 ELSE $1 END", 1),
            ("INSERT INTO days SELECT CASE $1 WHEN NULL THEN $1 ELSE $1 END", 1),
            ("INSERT INTO days SELECT IF(TRUE, $1, $1)", 1),
            ("INSERT INTO days SELECT x FROM (VALUES (CASE WHEN TRUE THEN $1 ELSE $1 END)) AS t(x)", 1),
            ("INSERT INTO days SELECT x FROM (SELECT $1 AS x) WHERE COALESCE(x, $1) IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT x FROM (SELECT $1 AS x) WHERE x > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT x FROM (VALUES ($1)) AS t(x) WHERE COALESCE(x, $1) IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT $1 HAVING MIN($1) = $1 OR $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT MIN($1)", 1),
            ("INSERT INTO days SELECT $1 GROUP BY $1 HAVING $1 IS NULL OR $1 > DATE '2024-01-01'", 1),
            ("INSERT INTO days SELECT $1 UNION ALL SELECT NULL", 2),
            ("INSERT INTO days SELECT $1 WHERE $1 IN (SELECT $1) AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 WHERE struct_extract(struct_pack(a := $1), 'a') = $1 AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 FROM (SELECT struct_pack(a := $1) AS s) WHERE s.a = $1 AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 WHERE struct_extract(COALESCE(struct_pack(a := $1), struct_pack(a := $1)), 'a') = $1 AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 FROM (VALUES (struct_pack(a := $1)), (struct_pack(a := $1))) t(s) WHERE s.a = $1 AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 FROM (SELECT struct_pack(a := $1) AS s UNION ALL SELECT struct_pack(a := $1)) t WHERE s.a = $1 AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 HAVING struct_extract(ANY_VALUE(struct_pack(a := $1)), 'a') = $1 AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 FROM (SELECT LAG(struct_pack(a := $1)) OVER () AS s) t WHERE s.a = $1 AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 FROM (SELECT LAG(struct_pack(a := $1), 1, NULL) OVER () AS s) t WHERE s.a = $1 AND $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 FROM (SELECT $1 AS k) a FULL JOIN (SELECT $1 AS k) b USING (k) WHERE k IS NULL OR $1 > DATE '2024-01-01'", 2),
            ("INSERT INTO days SELECT k FROM (SELECT $1 AS k) a FULL JOIN (SELECT $1 AS k) b USING (k) WHERE k IS NULL OR $1 > DATE '2024-01-01'", 2),
            ("INSERT INTO days SELECT k FROM (SELECT $1 AS k) a FULL JOIN (SELECT $1 AS k) b USING (k)", 2),
            ("INSERT INTO days SELECT $1 FROM (SELECT $1 AS k) a FULL JOIN (SELECT $1 AS k) b USING (k) WHERE k = $1 OR $1 > DATE '2024-01-01'", 0),
            ("INSERT INTO days SELECT $1 FROM (SELECT $1 AS k) a FULL JOIN (SELECT $1 AS k) b USING (k)", 2),
            ("INSERT INTO days SELECT $1 WHERE struct_extract(struct_pack(a := $1), 'a') = $1 AND $1 > DATE '2024-01-01' AND COALESCE(struct_pack(a := NULL), struct_pack(a := CAST(NULL AS INTEGER))) IS NULL", 0),
        ]:
            assert cur.adbc_prepare(sql).field(0).type == pa.date32()
            cur.execute(sql, pa.record_batch([pa.nulls(1)], names=["p"]))
            assert cur.rowcount == expected_rows
        # Deeply nested COALESCE(x, x) chains deduplicate tracked parameter indices (no O(2^n) blowup).
        ctes = ["c0 AS (SELECT $1 AS x)"] + [f"c{i} AS (SELECT COALESCE(x, x) AS x FROM c{i - 1})" for i in range(1, 31)]
        deep_sql = f"INSERT INTO days WITH {', '.join(ctes)} SELECT x FROM c30"
        assert cur.adbc_prepare(deep_sql).field(0).type == pa.date32()
        # Unbound execute_schema still validates destination casts after parameter inference.
        bad_stmt = cur.adbc_statement
        bad_stmt.set_sql_query("INSERT INTO days SELECT 1 WHERE $1 IS NULL")
        with pytest.raises(adbc_dbapi.ProgrammingError):
            bad_stmt.execute_schema()
        # Real Int32 constraints are preserved and still beat destination defaults.
        assert cur.adbc_prepare("INSERT INTO s SELECT $1 WHERE $1 = CAST(1 AS INTEGER)").field(0).type == pa.int32()
        assert cur.adbc_prepare("SELECT struct_extract(struct_pack(a := ?), 'a')").field(0).type == pa.int32()
        assert cur.adbc_prepare("SELECT 1 WHERE $1 IN (SELECT $1)").field(0).type == pa.int32()
        assert cur.adbc_prepare("SELECT COALESCE(?, NULL)").field(0).type == pa.int32()
        assert cur.adbc_prepare("SELECT COALESCE(COALESCE($1, NULL), $1)").field(0).type == pa.int32()
        assert cur.adbc_prepare("SELECT COALESCE(COALESCE($1, NULL), DATE '2024-01-01')").field(0).type == pa.date32()
        assert cur.adbc_prepare("SELECT LAG(?, 1, ?) OVER ()").field(0).type == pa.int32()
        assert cur.adbc_prepare("SELECT LAG(DATE '2024-01-01', 1, ?) OVER ()").field(0).type == pa.date32()
        assert cur.adbc_prepare("SELECT LAG(?, 1, DATE '2024-01-01') OVER ()").field(0).type == pa.date32()
        assert cur.adbc_prepare("SELECT COALESCE(ARG_MAX(?, 1) OVER (), DATE '2024-01-01')").field(0).type == pa.date32()
        assert cur.adbc_prepare("SELECT x FROM (SELECT ? AS x)").field(0).type == pa.int32()
        assert cur.adbc_prepare("SELECT MIN(?)").field(0).type == pa.int32()
        # Ordinary query parameter inference still falls back to generic defaults,
        # while typed comparisons override preceding null checks.
        assert cur.adbc_prepare("SELECT ?").field(0).type == pa.int32()
        assert cur.adbc_prepare("SELECT ? IS NULL").field(0).type == pa.int32()
        sel_sql = "SELECT $1 WHERE $1 IS NULL OR $1 > DATE '2024-01-01'"
        assert cur.adbc_prepare(sel_sql).field(0).type == pa.date32()
        cur.execute(sel_sql, pa.record_batch([pa.nulls(1)], names=["p"]))
        assert cur.fetchall() == [(None,)]
        stmt = cur.adbc_statement
        stmt.set_sql_query("INSERT INTO days VALUES (? + INTERVAL '1' DAY)")
        stmt.bind(pa.record_batch([pa.array([datetime.date(2024, 1, 1)])], names=["p"]))
        schema_handle = stmt.execute_schema()
        assert pa.Schema._import_from_c(schema_handle.address).names == ["Count"]
        assert stmt.execute_update() == 1
def test_a_parameter_inside_of_a_value_takes_its_type_from_the_other_query_of_a_union():
    with qadbc.connect() as connection, connection.cursor() as cur:
        for sql, kind, value, rows in (
                ("SELECT [?] AS l UNION ALL SELECT ['x']", pa.string(), "p", [(["p"],), (["x"],)]),
                ("SELECT {'a': 1.5::DOUBLE} AS r UNION ALL SELECT r FROM (SELECT {'a': ?} AS r) q", pa.float64(), 2.0, [({"a": 1.5},), ({"a": 2.0},)]),
                ("SELECT [?] AS l UNION ALL SELECT [NULL]", pa.int32(), 3, [([3],), ([None],)])):
            assert cur.adbc_prepare(sql).types == [kind], sql
            cur.execute(sql, (value,))
            assert cur.fetchall() == rows, sql
        # Beside another parameter, whose type is known from the start.
        for sql, kinds in (("SELECT [?] AS l, CAST(? AS INTEGER) AS i UNION ALL SELECT ['x'], 1", [pa.string(), pa.int32()]),
                           ("SELECT {'a': ?, 'b': ?} AS r, CAST(? AS INTEGER) AS i UNION ALL SELECT {'a': 'x', 'b': NULL}, 1", [pa.string(), pa.int32(), pa.int32()])):
            assert cur.adbc_prepare(sql).types == kinds, sql
        # A parameter that is a list itself. What is in it turns out only later.
        texts, points = pa.list_(pa.field("item", pa.string())), pa.list_(pa.field("item", pa.struct([("a", pa.date32())])))
        for first in ("SELECT [?] AS l UNION ALL SELECT [[]]", "SELECT CASE WHEN true THEN [?] ELSE [[]] END AS l", "SELECT coalesce([?], [[]]) AS l", "VALUES ([?]), ([[]])"):
            assert cur.adbc_prepare(f"({first}) UNION ALL SELECT [['x']]").types == [texts], first
            cur.execute(f"({first}) UNION ALL SELECT [['x']]", (None,))
            assert cur.fetchall()[0] == ([None],), first
        for sql, kinds in (("SELECT [[{'a': NULL}], ?, [{'a': DATE '2024-01-01'}]] AS l", [points]),
                           ("SELECT IF(true, [?], ['x']) AS l, CAST(? AS INTEGER) AS i", [pa.string(), pa.int32()]),
                           ("SELECT [?] = ['x'] AS e, CAST(? AS INTEGER) AS i", [pa.string(), pa.int32()]),
                           ("SELECT IF(true, [?], [[]]) AS l UNION ALL SELECT [['x']]", [texts]),
                           # Nothing says what the lists hold, but how deep they are.
                           ("(SELECT [?] AS l UNION ALL SELECT [[]]) UNION ALL SELECT [[[]]]", [pa.list_(pa.field("item", pa.list_(pa.field("item", pa.int32()))))]),
                           # The whole map is a parameter, and not one of its entries.
                           ("SELECT map_entries(coalesce(?, MAP {'k': NULL}))::STRUCT(key TEXT, value TEXT)[] AS e", [pa.map_(pa.string(), pa.int32())]),
                           # A cast says only what nothing else has said.
                           ("SELECT coalesce(?, {'a': 1, 'b': NULL})::STRUCT(a TEXT, b TEXT) AS r", [pa.struct([("a", pa.int64()), ("b", pa.string())])]),
                           # One parameter in two places. The place that takes only a list decides, and not the one that takes a text, too.
                           ("SELECT coalesce($1, [NULL]) AS l, len($1) AS n, $1[1] AS e, $1::TEXT AS t", [pa.list_(pa.field("item", pa.int32()))]),
                           ("SELECT $1::TEXT[] AS l, coalesce($1, {'a': NULL}) AS r", [pa.struct([("a", pa.int32())])]),
                           ("SELECT coalesce($1, [NULL]) AS l, $1 = ['x'] AS e", [texts]),
                           ("SELECT len($1) AS n, coalesce($1, [NULL]) AS l, $1 = ['x'] AS e", [texts]),
                           ("SELECT coalesce($1, [[NULL]]) AS l, $1::TEXT[] AS t, array_length($1) AS n", [pa.list_(pa.field("item", pa.list_(pa.field("item", pa.int32()))))]),
                           # Nor what b is, but what a is.
                           ("(SELECT ? AS r UNION ALL SELECT {'a': NULL, 'b': NULL}) UNION ALL SELECT {'a': 'x', 'b': NULL}", [pa.struct([("a", pa.string()), ("b", pa.int32())])])):
            assert cur.adbc_prepare(sql).types == kinds, sql


def test_parameter_inference_with_folded_constants_and_case_unions(conn):
    with conn.cursor() as cur:
        # Unresolved CASE/VALUES parameter branches keep their untyped status during
        # inference so UNION ALL adopts the sibling arm's type.
        for sql in [
            "SELECT CASE WHEN TRUE THEN $1 ELSE NULL END AS a UNION ALL SELECT 'ok' AS a",
            "SELECT x AS a FROM (VALUES (CASE WHEN TRUE THEN $1 ELSE NULL END)) AS t(x) UNION ALL SELECT 'ok' AS a",
        ]:
            assert cur.adbc_prepare(sql).field(0).type == pa.string()
            stmt = cur.adbc_statement
            stmt.set_sql_query(sql)
            schema_handle = stmt.execute_schema()
            unbound_schema = pa.Schema._import_from_c(schema_handle.address)
            assert unbound_schema == pa.schema([("a", pa.string())])
            cur.execute(sql, pa.record_batch([pa.array(["hi"])], names=["p"]))
            assert cur.fetchall() == [("hi",), ("ok",)]

        # Two bare NULLs beside || have no type, also if the statement has a parameter elsewhere. A parameter there is a text.
        for sql, types, value in (("SELECT coalesce(NULL || NULL, 3) AS a, CAST($1 AS INTEGER) AS b", [pa.int64(), pa.int32()], 7),
                                  ("SELECT $1 || NULL AS a, coalesce($1 || NULL, 'x') AS b", [pa.string(), pa.string()], None)):
            stmt = cur.adbc_statement
            stmt.set_sql_query(sql)
            schema_handle = stmt.execute_schema()
            assert [f.type for f in pa.Schema._import_from_c(schema_handle.address)] == types
            assert cur.adbc_prepare(sql).field(0).type == (pa.string() if value is None else pa.int32())
            cur.execute(sql, pa.record_batch([pa.array([value], pa.string() if value is None else pa.int32())], names=["p"]))
            assert [f.type for f in cur.fetch_arrow_table().schema] == types

        # Parameter-free constants still fold during inference so unbound schemas
        # match bound execution, while parameter-dependent expressions stay unfolded.
        folded_sql = "SELECT CAST(LOWER('TRUE') AS BOOLEAN) AS flag, CAST($1 AS INT) AS n"
        assert cur.adbc_prepare(folded_sql).field(0).type == pa.int32()
        stmt = cur.adbc_statement
        stmt.set_sql_query(folded_sql)
        schema_handle = stmt.execute_schema()
        unbound_schema = pa.Schema._import_from_c(schema_handle.address)
        assert [(f.name, f.type) for f in unbound_schema] == [("flag", pa.bool_()), ("n", pa.int32())]
        cur.execute(folded_sql, pa.record_batch([pa.array([7], type=pa.int32())], names=["p"]))
        table = cur.fetch_arrow_table()
        assert [(f.name, f.type) for f in table.schema] == [("flag", pa.bool_()), ("n", pa.int32())]
        assert table.to_pydict() == {"flag": [True], "n": [7]}

        # Parameter-dependent LOWER($1) must not fold to a typed NULL during inference.
        bad_stmt = cur.adbc_statement
        bad_stmt.set_sql_query("SELECT CAST(ENCODE(LOWER($1)) AS INT)")
        with pytest.raises(adbc_dbapi.ProgrammingError):
            bad_stmt.execute_schema()

        # Non-inference execution still preserves potentially throwing CASE conditions.
        for throwing_sql in [
            "SELECT CASE WHEN 1 % 0 = 0 THEN NULL ELSE NULL END",
            "SELECT x FROM (VALUES (CASE WHEN 1 % 0 = 0 THEN NULL ELSE NULL END)) AS t(x)",
            "SELECT CASE WHEN 1 % 0 = 0 THEN NULL ELSE NULL END AS a UNION ALL SELECT 1 AS a",
        ]:
            with pytest.raises(adbc_dbapi.ProgrammingError):
                cur.execute(throwing_sql)
                cur.fetchall()


def test_parameters_of_operators_and_functions(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT ? & 6, 1 << ?, ? ^ 2, sin(?), ~?", (5, 3, 3.0, 0.0, 0))
        assert cur.fetchall() == [(4, 8, 9.0, 0.0, -1)]
        # Without values yet, a parameter takes the type of the column beside it, or the one that a function computes in.
        cur.execute("CREATE TABLE b (u UBIGINT, s TINYINT, m DECIMAL(9, 2))")
        assert cur.adbc_prepare("SELECT xor(?, u), s & ?, ? + u, s * ?, m - ? FROM b").types == [pa.uint64(), pa.int8(), pa.uint64(), pa.int8(), pa.decimal128(9, 2)]
        assert cur.adbc_prepare("SELECT ? | ?, ~?, sin(?), power(2, ?)").types == [pa.int64()] * 3 + [pa.float64()] * 2


def test_adbc_try_cast_parameters(conn):
    from datetime import date
    from decimal import Decimal

    with conn.cursor() as cur:
        cur.execute(
            "SELECT TRY_CAST($1 AS INT) AS i, TRY_CAST($2 AS DATE) AS d, TRY_CAST($3 AS DECIMAL(4,2)) AS dec",
            pa.record_batch([pa.array(["42"]), pa.array(["2024-02-29"]), pa.array(["12.34"])], names=["a", "b", "c"]),
        )
        assert cur.fetchall() == [(42, date(2024, 2, 29), Decimal("12.34"))]

        cur.execute(
            "SELECT TRY_CAST($1 AS INT) AS i, TRY_CAST($2 AS DATE) AS d, TRY_CAST($3 AS DECIMAL(4,2)) AS dec",
            pa.record_batch([pa.array(["abc"]), pa.array(["2024-02-30"]), pa.array(["999.99"])], names=["a", "b", "c"]),
        )
        assert cur.fetchall() == [(None, None, None)]

        # Bound parameters in TRY_CAST(...) + INTERVAL fold cleanly for valid, failing, and NULL inputs.
        from datetime import datetime

        assert cur.adbc_prepare("SELECT TRY_CAST(? AS DATE) + INTERVAL 1 MONTH").field(0).type == pa.date32()
        cur.execute(
            "SELECT TRY_CAST(? AS DATE) + INTERVAL 1 MONTH",
            pa.record_batch([pa.array(["2024-01-15"])], names=["p"]),
        )
        assert cur.fetchall() == [(date(2024, 2, 15),)]
        cur.execute(
            "SELECT TRY_CAST(? AS DATE) + INTERVAL 1 MONTH",
            pa.record_batch([pa.array(["2024-02-30"])], names=["p"]),
        )
        assert cur.fetchall() == [(None,)]
        cur.execute(
            "SELECT TRY_CAST(? AS DATE) + INTERVAL 1 MONTH",
            pa.record_batch([pa.nulls(1)], names=["p"]),
        )
        assert cur.fetchall() == [(None,)]
        cur.execute(
            "SELECT TRY_CAST(? AS TIMESTAMP) + INTERVAL 1 DAY",
            pa.record_batch([pa.array(["2024-01-01 12:30:00"])], names=["p"]),
        )
        assert cur.fetchall() == [(datetime(2024, 1, 2, 12, 30),)]
        cur.execute(
            "SELECT TRY_CAST(? AS TIMESTAMP) + INTERVAL 1 DAY",
            pa.record_batch([pa.array(["not-a-ts"])], names=["p"]),
        )
        assert cur.fetchall() == [(None,)]


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")
def test_read_parquet_parameters_and_globs(conn, tmp_path):
    import pyarrow.parquet as pq

    (tmp_path / "sub").mkdir()
    p1 = tmp_path / "a.parquet"
    p2 = tmp_path / "sub" / "b.parquet"
    pq.write_table(pa.table({"id": [1, 2], "v": [10, 20], "name": ["alice", "bob"]}), p1)
    pq.write_table(pa.table({"id": [3], "v": [30], "name": ["carol"]}), p2)

    with conn.cursor() as cur:
        # Parameter schema inference reports Utf8 for read_parquet(?) and list params
        assert cur.adbc_prepare("SELECT * FROM read_parquet(?)").field(0).type == pa.string()
        list_schema = cur.adbc_prepare("SELECT * FROM read_parquet([?, ?])")
        assert [list_schema.field(i).type for i in range(2)] == [pa.string(), pa.string()]
        multi_join = cur.adbc_prepare("SELECT * FROM read_parquet(?) a JOIN read_parquet(?) b ON a.id = b.id")
        assert [multi_join.field(i).type for i in range(2)] == [pa.string(), pa.string()]
        multi_union = cur.adbc_prepare("SELECT * FROM read_parquet(?) UNION ALL SELECT * FROM read_parquet(?)")
        assert [multi_union.field(i).type for i in range(2)] == [pa.string(), pa.string()]
        indep = cur.adbc_prepare("SELECT COALESCE(?, 'fallback') FROM read_parquet(?) WHERE ? = DATE '2024-01-01'")
        assert [indep.field(i).type for i in range(3)] == [pa.string(), pa.string(), pa.date32()]
        element = cur.adbc_prepare("SELECT unnest([?, 1::SMALLINT]) FROM read_parquet(?)")
        assert [element.field(i).type for i in range(2)] == [pa.int16(), pa.string()]
        beside = cur.adbc_prepare("SELECT * FROM read_parquet(?), unnest([?, 1::SMALLINT]) AS u(x)")
        assert [beside.field(i).type for i in range(2)] == [pa.string(), pa.int16()]

        # Bound single file, recursive glob, and list of parameters
        cur.execute("SELECT sum(v) FROM read_parquet(?)", (str(p1),))
        assert cur.fetchall() == [(30,)]
        cur.execute("SELECT sum(v) FROM read_parquet(?)", (str(tmp_path / "**" / "*.parquet"),))
        assert cur.fetchall() == [(60,)]
        cur.execute("SELECT sum(v) FROM read_parquet([?, ?])", (str(p1), str(p2)))
        assert cur.fetchall() == [(60,)]
        cur.execute("SELECT id FROM read_parquet(?) WHERE v > ? ORDER BY id", (str(tmp_path / "**" / "*.parquet"), 15))
        assert cur.fetchall() == [(2,), (3,)]

        # Bound paths infer untyped Arrow NULL filter and fallback parameters from the file schema
        cur.execute(
            "SELECT name FROM read_parquet(?) WHERE name = ?",
            pa.record_batch([pa.array([str(p1)]), pa.nulls(1)], names=["p", "name"]),
        )
        assert cur.fetchall() == []
        cur.execute(
            "SELECT COALESCE(?, name) FROM read_parquet(?) ORDER BY id",
            pa.record_batch([pa.nulls(1), pa.array([str(p1)])], names=["fb", "p"]),
        )
        assert cur.fetchall() == [("alice",), ("bob",)]
        cur.execute(
            "SELECT COALESCE(?, 'fallback') FROM read_parquet(?) LIMIT 1",
            pa.record_batch([pa.nulls(1), pa.array([str(p1)])], names=["fb", "p"]),
        )
        assert cur.fetchall() == [("fallback",)]

        # DESCRIBE queries also infer read_parquet(?) paths and resolve bound schemas
        assert cur.adbc_prepare("DESCRIBE SELECT * FROM read_parquet(?)").field(0).type == pa.string()
        cur.execute(
            "DESCRIBE SELECT COALESCE(?, name) AS label FROM read_parquet(?)",
            pa.record_batch([pa.nulls(1), pa.array([str(p1)])], names=["fb", "p"]),
        )
        assert [(r[0], r[1]) for r in cur.fetchall()] == [("label", "utf8")]

        # Bare string literal FROM with glob over ADBC
        cur.execute(f"SELECT sum(v) FROM '{tmp_path / '**' / '*.parquet'}'")
        assert cur.fetchall() == [(60,)]

        # Prepared INSERT FROM read_parquet(?) infers Utf8 and preserves destination types
        cur.execute("CREATE TABLE dst (id BIGINT, v BIGINT, name VARCHAR)")
        assert cur.adbc_prepare("INSERT INTO dst SELECT * FROM read_parquet(?)").field(0).type == pa.string()
        cur.execute("INSERT INTO dst SELECT * FROM read_parquet(?)", (str(tmp_path / "**" / "*.parquet"),))
        assert cur.rowcount == 3

        cur.execute("CREATE TABLE dst_dates (d DATE)")
        date_ins = cur.adbc_prepare("INSERT INTO dst_dates SELECT ? FROM read_parquet(?)")
        assert [date_ins.field(i).type for i in range(2)] == [pa.date32(), pa.string()]
        # Stronger source-expression constraints still take precedence over the destination column type.
        override_ins = cur.adbc_prepare("INSERT INTO dst_dates SELECT $1 FROM read_parquet($2) WHERE $1 = '2024-01-01'")
        assert [override_ins.field(i).type for i in range(2)] == [pa.string(), pa.string()]

        # Error cases: NULL parameter, non-string parameter, unmatched glob
        with pytest.raises(Exception, match="NULL"):
            cur.execute("SELECT * FROM read_parquet(?)", pa.record_batch([pa.nulls(1)], names=["p"]))
        with pytest.raises(Exception, match="NULL"):
            cur.execute(
                "SELECT * FROM read_parquet(?) WHERE name = ?",
                pa.record_batch([pa.nulls(1), pa.nulls(1)], names=["p", "name"]),
            )
        with pytest.raises(Exception, match="string"):
            cur.execute("SELECT * FROM read_parquet(?)", (123,))
        with pytest.raises(Exception, match="no files matched"):
            cur.execute("SELECT * FROM read_parquet(?)", (str(tmp_path / "nope-*.parquet"),))
        with pytest.raises(Exception, match="nope.parquet"):
            cur.execute("SELECT * FROM read_parquet(?)", (str(tmp_path / "nope.parquet"),))
