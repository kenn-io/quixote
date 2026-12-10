"""Timestamps at every Arrow unit and zone, times of day, and other Arrow layouts."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        yield s


def table(session, sql):
    return pa.table(session.sql(sql).collect())


@pytest.mark.parametrize("typ", [
    pa.timestamp("s"), pa.timestamp("ms", "UTC"), pa.timestamp("us", "Asia/Tokyo"), pa.timestamp("ns"),
    pa.time32("s"), pa.time32("ms"), pa.time64("us"), pa.time64("ns"),
])
def test_values_round_trip_and_sort(session, typ):
    # Compare ticks through each type's integer storage; pyarrow cannot make Python
    # datetimes from every unit.
    storage = pa.int32() if typ in (pa.time32("s"), pa.time32("ms")) else pa.int64()
    values = pa.array([30, None, 10, 20], storage).cast(typ)
    ticks = lambda column: column.cast(storage).to_pylist()
    session.register("t", pa.table({"k": [1, 2, 3, 4], "v": values}))
    out = table(session, "SELECT v FROM t ORDER BY v")
    assert out.schema.field("v").type == typ
    assert ticks(out["v"]) == [10, 20, 30, None]
    assert table(session, "SELECT k FROM t WHERE v = (SELECT max(v) FROM t)")["k"].to_pylist() == [1]


def test_date_parts_and_truncation_use_the_unit(session):
    # 1970-01-02 03:04:05.678 in each unit.
    seconds = 86400 + 3 * 3600 + 4 * 60 + 5
    session.register("t", pa.table({
        "s": pa.array([seconds], pa.timestamp("s")),
        "ms": pa.array([seconds * 1000 + 678], pa.timestamp("ms")),
        "ns": pa.array([(seconds * 1000 + 678) * 1_000_000], pa.timestamp("ns")),
    }))
    for col in ["s", "ms", "ns"]:
        row = table(session, f"SELECT day({col}) AS d, hour({col}) AS h, minute({col}) AS m, second({col}) AS sec, "
                             f"date_trunc('hour', {col}) AS tr FROM t").to_pylist()[0]
        assert (row["d"], row["h"], row["m"], row["sec"]) == (2, 3, 4, 5)
        assert row["tr"].isoformat() == "1970-01-02T03:00:00"


def test_mixed_units_compare_at_the_finer_unit(session):
    session.register("t", pa.table({
        "ms": pa.array([1001], pa.timestamp("ms")),
        "ns": pa.array([1_001_000_001], pa.timestamp("ns")),
    }))
    row = table(session, "SELECT ms < ns AS lt, CAST(ns AS TIMESTAMP(3)) = ms AS eq FROM t").to_pylist()[0]
    assert row == {"lt": True, "eq": True}


def test_sql_temporal_types_and_literals(session):
    session.execute("CREATE TABLE ts (s TIMESTAMP(0), ms TIMESTAMP(3), ns TIMESTAMP(9), tz TIMESTAMP(6) WITH TIME ZONE,"
                    " t TIME, t3 TIME(3))")
    session.execute("INSERT INTO ts VALUES (TIMESTAMP '2023-05-15 13:45:30', '2023-05-15 13:45:30.123',"
                    " TIMESTAMP '1677-09-21 00:12:43.145224192', '2023-05-15 13:45:30+05:30',"
                    " TIME '13:45:31.123456', '12:30:45.500')")
    out = table(session, "SELECT * FROM ts")
    assert [f.type for f in out.schema] == [pa.timestamp("s"), pa.timestamp("ms"), pa.timestamp("ns"),
                                            pa.timestamp("us", "UTC"), pa.time64("us"), pa.time32("ms")]
    ints = {name: out[name].cast(pa.int32() if name == "t3" else pa.int64())[0].as_py() for name in out.column_names}
    assert ints == {"s": 1684158330, "ms": 1684158330123, "ns": -9223372036854775808,
                    "tz": 1684138530000000, "t": 49531123456, "t3": 45045500}
    assert table(session, "SELECT CAST('13:45:31.123456' AS TIME) AS t")["t"].type == pa.time64("us")


def test_out_of_range_and_unsupported_outputs(session, tmp_path):
    with pytest.raises(ValueError, match="out of range"):
        session.execute("SELECT TIMESTAMP '0001-01-01 00:00:00.000000001' AS t")
    session.register("t", pa.table({"v": pa.array([1], pa.timestamp("ms"))}))
    with pytest.raises(NotImplementedError, match="Parquet output does not support timestamp\\(ms\\)"):
        session.execute(f"COPY (SELECT v FROM t) TO '{tmp_path / 'x.parquet'}' (FORMAT PARQUET)")


@pytest.mark.parametrize("values, expected_type", [
    (pa.array(["a", None, "a much longer string than twelve bytes"], pa.string_view()), pa.string()),
    (pa.array([b"\x00", None, b"bytes beyond the inline twelve"], pa.binary_view()), pa.binary()),
    (pa.array([b"abc", None, b"xyz"], pa.binary(3)), pa.binary()),
    (pa.array([1.5, None, -2.0], pa.float16()), pa.float32()),
    (pa.array(["x", None, "y"]).dictionary_encode(), pa.string()),
    (pa.DictionaryArray.from_arrays(pa.array([1, None, 0], pa.int8()), pa.array([7, None], pa.int64())), pa.int64()),
])
def test_other_layouts_import_as_engine_types(session, values, expected_type):
    session.register("t", pa.table({"k": [1, 2, 3], "v": values}))
    out = table(session, "SELECT v FROM t ORDER BY k")
    assert out.schema.field("v").type == expected_type
    assert out["v"].to_pylist() == values.cast(expected_type).to_pylist()


def test_update_and_delete_rewrite_matching_rows(session):
    session.execute("CREATE TABLE t (id INT, v VARCHAR, n BIGINT NOT NULL)")
    session.execute("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, NULL, 30), (NULL, 'd', 40)")
    session.execute("UPDATE t SET id = id + 10, v = 'u' WHERE id = 1")  # a NULL id never matches
    session.execute("DELETE FROM t WHERE v IS NULL")
    assert table(session, "SELECT id, v, n FROM t ORDER BY n").to_pylist() == [
        {"id": 11, "v": "u", "n": 10}, {"id": 2, "v": "b", "n": 20}, {"id": None, "v": "d", "n": 40}]
    with pytest.raises(ValueError, match="non-nullable"):
        session.execute("UPDATE t SET n = NULL WHERE id = 2")
    with pytest.raises(ValueError, match="unknown column in UPDATE"):
        session.execute("UPDATE t SET nope = 1")
    session.execute("DELETE FROM t")
    assert table(session, "SELECT count(*) AS c FROM t").to_pylist() == [{"c": 0}]


def test_hex_byte_literals(session):
    out = table(session, "SELECT X'deadbeef' AS a, from_hex('00ff') AS b, X'' AS c, CAST(X'41' AS VARBINARY(4)) AS d")
    assert out.to_pylist() == [{"a": b"\xde\xad\xbe\xef", "b": b"\x00\xff", "c": b"", "d": b"A"}]
    with pytest.raises(ValueError, match="even number"):
        table(session, "SELECT X'abc' AS a")


def test_negative_decimal_scales_are_rejected(session):
    # Decimal arithmetic assumes a scale of at least zero.
    with pytest.raises(NotImplementedError, match="decimal scale"):
        session.register("t", pa.table({"v": pa.array([None], pa.decimal128(2, -2))}))


def test_decimal_dictionaries_decode_their_values(session):
    import decimal
    values = pa.array([decimal.Decimal("1.25"), decimal.Decimal("-3.50")], pa.decimal128(5, 2))
    column = pa.DictionaryArray.from_arrays(pa.array([1, None, 0], pa.int32()), values)
    session.register("t", pa.table({"k": [1, 2, 3], "v": column}))
    out = table(session, "SELECT v FROM t ORDER BY k")
    assert out.schema.field("v").type == pa.decimal128(5, 2)
    assert out["v"].to_pylist() == [decimal.Decimal("-3.50"), None, decimal.Decimal("1.25")]


def test_timestamp_to_date_overflow_fails(session):
    session.register("t", pa.table({"v": pa.array([2**62], pa.timestamp("s"))}))
    with pytest.raises(ValueError, match="overflow|out of range"):
        table(session, "SELECT CAST(v AS DATE64) AS d FROM t")


def test_time_values_compare(session):
    session.register("t", pa.table({"k": [1, 2, 3], "v": pa.array([1, 2, 3], pa.int64()).cast(pa.time64("us"))}))
    row = table(session, "SELECT TIME '01:00:00' < TIME '02:00:00' AS lt,"
                         " TIME '01:00:00' BETWEEN '00:00:00' AND '02:00:00' AS between_quoted").to_pylist()[0]
    assert row == {"lt": True, "between_quoted": True}
    assert table(session, "SELECT k FROM t WHERE v > TIME '00:00:00.000001' ORDER BY k")["k"].to_pylist() == [2, 3]


def test_insert_values_convert_each_row_to_the_column(session):
    session.execute("CREATE TABLE ints (v INTEGER)")
    session.execute("INSERT INTO ints VALUES (1), ('2')")
    session.execute("CREATE TABLE days (d DATE)")
    session.execute("INSERT INTO days VALUES ('2024-01-01'), (DATE '2024-01-02')")
    assert table(session, "SELECT v FROM ints ORDER BY v")["v"].to_pylist() == [1, 2]
    assert [d.isoformat() for d in table(session, "SELECT d FROM days ORDER BY d")["d"].to_pylist()] == \
        ["2024-01-01", "2024-01-02"]


def test_update_reads_user_tables_by_name(session):
    # The table being rewritten is read by reference, so no user table name can stand in for it.
    session.execute("CREATE TABLE __rewrite_target (v BIGINT)")
    session.execute("INSERT INTO __rewrite_target VALUES (100)")
    session.execute("CREATE TABLE t (v BIGINT)")
    session.execute("INSERT INTO t VALUES (1)")
    session.execute("UPDATE t SET v = (SELECT max(v) FROM __rewrite_target)")
    assert table(session, "SELECT v FROM t")["v"].to_pylist() == [100]


def test_float16_subnormals_convert_exactly(session):
    values = pa.array([2**-24, -(2**-24), 2**-14, None, 65504.0], pa.float16())
    session.register("t", pa.table({"k": [1, 2, 3, 4, 5], "v": values}))
    assert table(session, "SELECT v FROM t ORDER BY k")["v"].to_pylist() == values.cast(pa.float32()).to_pylist()


def test_nested_dictionary_values_are_not_implemented(session):
    column = pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int32()), pa.array([[1], [2]]))
    with pytest.raises(NotImplementedError, match="nested, null or dictionary-encoded dictionary values"):
        session.register("t", pa.table({"v": column}))


def test_update_rejects_aggregates_and_handles_subquery_predicates(session):
    session.execute("CREATE TABLE t (v BIGINT)")
    session.execute("INSERT INTO t VALUES (2), (3), (4)")
    for statement in ["UPDATE t SET v = sum(v)", "UPDATE t SET v = row_number() OVER ()"]:
        with pytest.raises(ValueError, match="aggregate or window"):
            session.execute(statement)
    session.execute("CREATE TABLE o (id BIGINT, v BIGINT)")
    session.execute("INSERT INTO o VALUES (1, 2), (2, 3), (3, 4), (4, 5)")
    session.execute("UPDATE o SET v = (SELECT max(v) FROM o) WHERE id = 1")
    session.execute("DELETE FROM o WHERE id IN (SELECT id FROM o WHERE v = 3)")
    session.execute("UPDATE o SET v = v + 10 WHERE id IN (SELECT max(id) FROM o)")
    # Rows keep their original order through UPDATE and DELETE.
    assert table(session, "SELECT id, v FROM o").to_pylist() == [
        {"id": 1, "v": 5}, {"id": 3, "v": 4}, {"id": 4, "v": 15}]


def test_timestamp_qualifiers_offsets_and_precision(session):
    row = table(session, "SELECT TIMESTAMP WITHOUT TIME ZONE '2000-01-01 00:00:00+01:00' AS naive,"
                         " CAST(TIMESTAMP '1970-01-01 00:00:00.000000001' + INTERVAL '1' SECOND AS BIGINT) AS ns")
    assert row.schema.field("naive").type == pa.timestamp("us")
    assert row.to_pylist()[0]["naive"].isoformat() == "2000-01-01T00:00:00"
    assert row.to_pylist()[0]["ns"] == 1_000_000_001
    with pytest.raises(ValueError, match="UTC offset"):
        table(session, "SELECT CAST('1970-01-01 00:00:00+-1' AS TIMESTAMPTZ) AS t")
    session.execute("CREATE TABLE tm (t TIME(9))")
    session.execute("INSERT INTO tm VALUES (TIME '00:00:00.000000001')")
    assert table(session, "SELECT t FROM tm")["t"].cast(pa.int64()).to_pylist() == [1]
    with pytest.raises(ValueError, match="at most one length"):
        session.execute("CREATE TABLE b (x BLOB(1, 2))")


def test_dictionary_layout_edge_cases(session):
    inner = pa.DictionaryArray.from_arrays(pa.array([1, 0], pa.int32()), pa.array(["zero", "one"]))
    nested = pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], pa.int32()), inner)
    null_values = pa.DictionaryArray.from_arrays(pa.array([0, None], pa.int32()), pa.array([None], pa.null()))
    struct_values = pa.DictionaryArray.from_arrays(pa.array([0], pa.int32()),
                                                   pa.StructArray.from_arrays([pa.array([1])], names=["a"]))
    for column in [nested, null_values, struct_values]:
        with pytest.raises(NotImplementedError):
            session.register("bad", pa.table({"v": column}))
    # A non-null dictionary field whose values include null yields nulls.
    values = pa.DictionaryArray.from_arrays(pa.array([0, 1], pa.int32()), pa.array(["a", None]))
    batch = pa.RecordBatch.from_arrays([values], schema=pa.schema([pa.field("v", values.type, nullable=False)]))
    session.register("t", pa.table(batch))
    assert table(session, "SELECT v FROM t")["v"].to_pylist() == ["a", None]


def test_malformed_clock_and_offset_fields_fail(session):
    for literal in ["TIME '-0:-0:-0'", "TIMESTAMP WITH TIME ZONE '2024-01-01 00:00:00+01:-5'", "DATE '-001-01-01'"]:
        with pytest.raises(ValueError):
            table(session, f"SELECT {literal} AS v")
    naive = table(session, "SELECT TIMESTAMP WITHOUT TIME ZONE '2024-01-01 00:00:00Z' AS v")
    assert naive.schema.field("v").type == pa.timestamp("us")


def test_insert_sources_with_limits_unions_and_parentheses(session):
    session.execute("CREATE TABLE d (d DATE)")
    session.execute("INSERT INTO d VALUES ('2024-01-01') LIMIT 1")
    session.execute("INSERT INTO d VALUES (NULL) LIMIT 1")
    session.execute("INSERT INTO d SELECT DATE '2024-01-02' UNION ALL SELECT DATE '2024-01-03'")
    session.execute("INSERT INTO d ((SELECT '2024-01-04'))")
    days = table(session, "SELECT d FROM d")["d"].to_pylist()  # append order
    assert [x.isoformat() if x else None for x in days] == ["2024-01-01", None, "2024-01-02", "2024-01-03", "2024-01-04"]
    # As in PostgreSQL, set operations combine their arms before the column conversion:
    # UNION removes duplicates first, so distinct text spellings survive into the DATE cast.
    session.execute("CREATE TABLE ints2 (v INTEGER)")
    session.execute("INSERT INTO ints2 SELECT 1.1 UNION SELECT 1.2")
    assert table(session, "SELECT count(*) AS c FROM ints2").to_pylist() == [{"c": 2}]
    session.execute("CREATE TABLE d2 (d DATE)")
    session.execute("INSERT INTO d2 SELECT '2024-01-05' UNION SELECT ' 2024-01-05 '")
    assert [x.isoformat() for x in table(session, "SELECT d FROM d2")["d"].to_pylist()] == ["2024-01-05", "2024-01-05"]


def test_casts_with_precision_fold_with_intervals(session):
    out = table(session, "SELECT CAST('2024-01-01 00:00:00' AS TIMESTAMP(0)) + INTERVAL '1' DAY AS v")
    assert out.schema.field("v").type == pa.timestamp("s")
    assert out["v"].to_pylist()[0].isoformat() == "2024-01-02T00:00:00"


def test_insert_values_order_before_converting(session):
    # VALUES take their column type unless the source orders them.
    session.execute("CREATE TABLE v (s VARCHAR)")
    session.execute("INSERT INTO v VALUES (2), (10) ORDER BY 1 LIMIT 1")
    session.execute("INSERT INTO v (VALUES (2), (10) ORDER BY 1 LIMIT 1)")
    assert table(session, "SELECT s FROM v")["s"].to_pylist() == ["2", "2"]


def test_casts_to_a_unit_must_fit_before_intervals(session):
    with pytest.raises(ValueError, match="out of range"):
        table(session, "SELECT CAST('1600-01-01' AS TIMESTAMP(9)) + INTERVAL '100' YEAR AS t")
