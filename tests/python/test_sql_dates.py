"""SQL date and time semantics compared against DuckDB."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_temporal_casts_and_comparisons_match_duckdb():
    import datetime
    import duckdb

    table = pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6], pa.int32()),
        "d": pa.array([
            datetime.date(2024, 3, 1),
            datetime.date(1970, 1, 1),
            datetime.date(1969, 12, 31),
            datetime.date(1999, 12, 31),
            datetime.date(2000, 2, 29),
            None,
        ], pa.date32()),
        "ts": pa.array([
            datetime.datetime(2024, 3, 1, 0, 0, 0),
            datetime.datetime(1970, 1, 1, 12, 34, 56, 789000),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 999999),
            datetime.datetime(1999, 12, 31, 0, 0, 0, 1),
            datetime.datetime(2000, 2, 28, 23, 59, 59, 999999),
            None,
        ], pa.timestamp("us")),
        "ts_s": pa.array([
            datetime.datetime(2024, 3, 1, 12, 34, 56),
            datetime.datetime(1970, 1, 1, 0, 0, 0),
            datetime.datetime(1969, 12, 31, 23, 59, 59),
            datetime.datetime(2000, 1, 1, 0, 0, 0),
            datetime.datetime(2000, 2, 29, 0, 0, 0),
            None,
        ], pa.timestamp("s")),
        "ts_ms": pa.array([
            datetime.datetime(2024, 3, 1, 12, 34, 56, 780000),
            datetime.datetime(1970, 1, 1, 0, 0, 0, 100000),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 999000),
            datetime.datetime(1999, 12, 31, 0, 0, 0, 0),
            datetime.datetime(2000, 2, 29, 0, 0, 0, 500000),
            None,
        ], pa.timestamp("ms")),
        "ts_ns": pa.array([
            1709296496789000001,
            0,
            -1000,
            946684799999999000,
            951782400000000000,
            None,
        ], pa.timestamp("ns")),
        "ts_tz": pa.array([
            datetime.datetime(2024, 3, 1, 0, 0, 0, tzinfo=datetime.timezone.utc),
            datetime.datetime(1970, 1, 1, 12, 34, 56, 789000, tzinfo=datetime.timezone.utc),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=datetime.timezone.utc),
            datetime.datetime(1999, 12, 31, 0, 0, 0, tzinfo=datetime.timezone.utc),
            datetime.datetime(2000, 2, 29, 1, 2, 3, tzinfo=datetime.timezone.utc),
            None,
        ], pa.timestamp("us", tz="UTC")),
        "tm": pa.array([0, 3661500000, 86399999999, 32701000000, 45296000001, None], pa.time64("us")),
        "s_date": pa.array([
            "2024-03-01",
            " 1970-01-01 ",
            "1969-12-31",
            "2024-3-1",
            "2024-03-01 12:34:56",
            None,
        ], pa.string()),
        "s_ts": pa.array([
            "2024-03-01 12:34:56.789",
            "2024-03-01T12:34:56",
            "2024-03-01",
            "1969-12-31 23:59:59.999999",
            " 2024-03-01 09:05 ",
            None,
        ], pa.string()),
        "s_tz": pa.array([
            "2024-03-01 12:34:56+02:00",
            "2024-03-01 12:34:56Z",
            "2024-03-01 00:00:00-05:30",
            "1970-01-01 00:00:00+00",
            "2024-03-01 12:34:56.123456+00",
            None,
        ], pa.string()),
        "s_time": pa.array([
            "00:00:00",
            "01:01:01.5",
            "23:59:59.999999",
            "09:05",
            " 12:34:56.000001 ",
            None,
        ], pa.string()),
    })
    queries = [
        # Timestamp -> Date and Date -> Timestamp across units and zones
        "SELECT CAST(ts AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_s AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_ms AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_ns AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_tz AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMP) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMP(0)) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMP(3)) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMP(9)) AS r FROM t ORDER BY id",
        "SELECT CAST(d AS TIMESTAMPTZ) AS r FROM t ORDER BY id",
        "SELECT CAST(ts AS TIME) AS r FROM t ORDER BY id",
        # Temporal -> VARCHAR
        "SELECT CAST(d AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_s AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_ms AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_ns AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(ts_tz AS VARCHAR) AS r FROM t ORDER BY id",
        "SELECT CAST(tm AS VARCHAR) AS r FROM t ORDER BY id",
        # VARCHAR -> Temporal
        "SELECT CAST(s_date AS DATE) AS r FROM t ORDER BY id",
        "SELECT CAST(s_ts AS TIMESTAMP) AS r FROM t ORDER BY id",
        "SELECT CAST(s_tz AS TIMESTAMPTZ) AS r FROM t ORDER BY id",
        "SELECT CAST(s_tz AS TIMESTAMP) AS r FROM t ORDER BY id",
        "SELECT CAST(s_time AS TIME) AS r FROM t ORDER BY id",
        # Date / Timestamp comparisons across all units and zones
        "SELECT d > ts AS gt, d >= ts AS ge, d < ts AS lt, d <= ts AS le, d = ts AS eq, d != ts AS ne FROM t ORDER BY id",
        "SELECT ts > d AS gt, ts = d AS eq, d IS DISTINCT FROM ts AS df FROM t ORDER BY id",
        "SELECT d > ts_s AS s, d > ts_ms AS ms, d > ts_ns AS ns, d > ts_tz AS tz FROM t ORDER BY id",
        "SELECT id FROM t WHERE d >= ts ORDER BY id",
        "SELECT id FROM t WHERE d > TIMESTAMP '1999-12-31 00:00:00' ORDER BY id",
        # BETWEEN, IN, COALESCE, CASE, NULLIF, set ops, JOIN
        "SELECT d BETWEEN TIMESTAMP '1970-01-01 00:00:00' AND TIMESTAMP '2000-02-29 00:00:00' AS r FROM t ORDER BY id",
        "SELECT d IN (TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '1970-01-01 12:00:00', NULL) AS r FROM t ORDER BY id",
        "SELECT COALESCE(d, ts) AS r FROM t ORDER BY id",
        "SELECT CASE WHEN id % 2 = 0 THEN d ELSE ts END AS r FROM t ORDER BY id",
        "SELECT NULLIF(ts, d) AS r FROM t ORDER BY id",
        "SELECT d AS v FROM t UNION ALL SELECT ts AS v FROM t ORDER BY v NULLS LAST",
        "SELECT a.id FROM t a JOIN t b ON a.d = b.ts ORDER BY a.id",
        # Constant / boundary dates including BC and >4-digit years
        "SELECT CAST(DATE '0001-01-01' AS VARCHAR) AS a, CAST(DATE '9999-12-31' AS VARCHAR) AS b,"
        " CAST(DATE '9999-12-31' + 1 AS VARCHAR) AS c, CAST(DATE '0001-01-01' - 1 AS VARCHAR) AS d,"
        " CAST(DATE '0001-01-01' - 367 AS VARCHAR) AS e",
        "SELECT CAST(TIMESTAMP '0000-01-01 12:34:56' AS VARCHAR) AS a,"
        " CAST(TIMESTAMP '2024-03-01 12:34:56.100000' AS VARCHAR) AS b,"
        " CAST(TIMESTAMP '2024-03-01 12:34:56.000000' AS VARCHAR) AS c",
        "SELECT CAST(CAST('0001-12-31 (BC)' AS DATE) AS VARCHAR) AS r",
    ]
    duckdb_unit_map = {
        "TIMESTAMP(0)": "TIMESTAMP_S",
        "TIMESTAMP(3)": "TIMESTAMP_MS",
        "TIMESTAMP(9)": "TIMESTAMP_NS",
    }
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        db.register("t", table)
        session.register("t", table)
        for sql in queries:
            duck_sql = sql
            for qx_t, duck_t in duckdb_unit_map.items():
                duck_sql = duck_sql.replace(qx_t, duck_t)
            got, want = pa.table(session.sql(sql).collect()), db.sql(duck_sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql

        # Sub-microsecond nanosecond timestamps near midnight floor to the UTC day and time
        # (DuckDB rounds through microsecond TIMESTAMP, turning both into the next day/midnight).
        session.register("near_midnight_ns", pa.table({"ns": pa.array([-1, 946684799999999999], pa.timestamp("ns"))}))
        ns_out = pa.table(session.sql(
            "SELECT CAST(ns AS DATE) AS d, CAST(ns AS TIME) AS tm, CAST(ns AS VARCHAR) AS s FROM near_midnight_ns"
        ).collect())
        assert ns_out.to_pydict() == {
            "d": [datetime.date(1969, 12, 31), datetime.date(1999, 12, 31)],
            "tm": [datetime.time(23, 59, 59, 999999), datetime.time(23, 59, 59, 999999)],
            "s": ["1969-12-31 23:59:59.999999999", "1999-12-31 23:59:59.999999999"],
        }

        # Named non-UTC timezone is preserved through unification and casts (UTC calendar semantics).
        session.register("named_tz", pa.table({
            "d": pa.array([datetime.date(1970, 1, 1), datetime.date(2024, 3, 1), None], pa.date32()),
            "ts_ny": pa.array([0, 1709296496789000, None], pa.timestamp("us", tz="America/New_York")),
        }))
        ny_out = pa.table(session.sql(
            "SELECT d = ts_ny AS eq, COALESCE(d, ts_ny) AS coal, CAST(ts_ny AS DATE) AS d_out,"
            " CAST(ts_ny AS VARCHAR) AS s_out FROM named_tz"
        ).collect())
        assert ny_out.schema.field("coal").type == pa.timestamp("us", tz="America/New_York")
        assert ny_out["eq"].to_pylist() == [True, False, None]
        assert ny_out["d_out"].to_pylist() == [datetime.date(1970, 1, 1), datetime.date(2024, 3, 1), None]
        assert ny_out["s_out"].to_pylist() == ["1970-01-01 00:00:00+00", "2024-03-01 12:34:56.789+00", None]

        # Time32(s), Time32(ms), Time64(ns), Timestamp -> Time32, and date-prefixed text -> TIME.
        session.register("times_all", pa.table({
            "ts": pa.array([0, 3661500000, -1, None], pa.timestamp("us")),
            "t_s": pa.array([0, 3661, 86399, None], pa.time32("s")),
            "t_ms": pa.array([0, 3661500, 86399999, None], pa.time32("ms")),
            "t_ns": pa.array([0, 3661000000001, 86399999999999, None], pa.time64("ns")),
            "s_t": pa.array(["00:00:00", "01:01:01.5", "2024-03-01 23:59:59.999999", None], pa.large_string()),
            "s_ts": pa.array(["1970-01-01 00:00:00", "2024-03-01 01:02:03.456", "2024-03-01 1:2:3", None], pa.large_string()),
        }))
        t_out = pa.table(session.sql(
            "SELECT CAST(ts AS TIME(0)) AS ts_s, CAST(ts AS TIME(3)) AS ts_ms,"
            " CAST(t_s AS VARCHAR) AS s0, CAST(t_ms AS VARCHAR) AS s3, CAST(t_ns AS VARCHAR) AS s9,"
            " CAST(s_t AS TIME(0)) AS p0, CAST(s_t AS TIME(3)) AS p3, CAST(s_t AS TIME(9)) AS p9,"
            " CAST(CAST(ts AS VARCHAR) AS TIME) AS ts_rt,"
            " CAST(s_ts AS TIMESTAMP(0)) AS pts0, CAST(s_ts AS TIMESTAMP(3)) AS pts3,"
            " CAST(s_ts AS TIMESTAMP(9)) AS pts9 FROM times_all"
        ).collect())
        assert t_out.schema.types == [
            pa.time32("s"), pa.time32("ms"),
            pa.string(), pa.string(), pa.string(),
            pa.time32("s"), pa.time32("ms"), pa.time64("ns"),
            pa.time64("us"),
            pa.timestamp("s"), pa.timestamp("ms"), pa.timestamp("ns"),
        ]
        assert t_out["ts_s"].cast(pa.int32()).to_pylist() == [0, 3661, 86399, None]
        assert t_out["ts_ms"].cast(pa.int32()).to_pylist() == [0, 3661500, 86399999, None]
        assert t_out["s0"].to_pylist() == ["00:00:00", "01:01:01", "23:59:59", None]
        assert t_out["s3"].to_pylist() == ["00:00:00", "01:01:01.5", "23:59:59.999", None]
        assert t_out["s9"].to_pylist() == ["00:00:00", "01:01:01.000000001", "23:59:59.999999999", None]
        assert t_out["p0"].cast(pa.int32()).to_pylist() == [0, 3661, 86399, None]
        assert t_out["p3"].cast(pa.int32()).to_pylist() == [0, 3661500, 86399999, None]
        assert t_out["p9"].cast(pa.int64()).to_pylist() == [0, 3661500000000, 86399999999000, None]
        assert t_out["ts_rt"].cast(pa.int64()).to_pylist() == [0, 3661500000, 86399999999, None]
        assert t_out["pts0"].cast(pa.int64()).to_pylist() == [0, 1709254923, 1709254923, None]
        assert t_out["pts3"].cast(pa.int64()).to_pylist() == [0, 1709254923456, 1709254923000, None]
        assert t_out["pts9"].cast(pa.int64()).to_pylist() == [0, 1709254923456000000, 1709254923000000000, None]

        # Empty input preserves output types.
        empty = table.slice(0, 0)
        session.register("empty_t", empty)
        out = pa.table(session.sql(
            "SELECT CAST(ts AS DATE) AS a, CAST(d AS TIMESTAMP) AS b, CAST(d AS VARCHAR) AS c,"
            " CAST(s_date AS DATE) AS e, d > ts AS f FROM empty_t"
        ).collect())
        assert out.num_rows == 0
        assert out.schema.types == [pa.date32(), pa.timestamp("us"), pa.string(), pa.date32(), pa.bool_()]

        # Date64 and LargeUtf8 conversions (values asserted for every column).
        session.register("d64", pa.table({
            "d64": pa.array([0, -1, 86400000, None], pa.date64()),
            "ls": pa.array(["2024-03-01", "1969-12-31", "2000-02-29", None], pa.large_string()),
        }))
        out = pa.table(session.sql(
            "SELECT CAST(d64 AS VARCHAR) AS s, CAST(d64 AS LARGE_VARCHAR) AS ls_out,"
            " CAST(ls AS DATE) AS d32, CAST(ls AS DATE64) AS d64_out FROM d64"
        ).collect())
        assert out.schema.types == [pa.string(), pa.large_string(), pa.date32(), pa.date64()]
        assert out["s"].to_pylist() == ["1970-01-01", "1969-12-31", "1970-01-02", None]
        assert out["ls_out"].to_pylist() == ["1970-01-01", "1969-12-31", "1970-01-02", None]
        assert out["d32"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1969, 12, 31), datetime.date(2000, 2, 29), None]
        assert out["d64_out"].cast(pa.int64()).to_pylist() == [19783 * 86400000, -86400000, 11016 * 86400000, None]

        # Date64 compared with Timestamp(0) preserves Date64's millisecond precision.
        session.register("d64_cmp", pa.table({
            "d64": pa.array([1500], pa.date64()),
            "ts_s": pa.array([1], pa.timestamp("s")),
        }))
        assert pa.table(session.sql("SELECT d64 > ts_s AS gt, COALESCE(d64, ts_s) AS c FROM d64_cmp").collect()).to_pydict() == {
            "gt": [True],
            "c": [datetime.datetime(1970, 1, 1, 0, 0, 1, 500000)],
        }

        # Overflow and invalid-input errors: each bad string is tested individually.
        session.register("bad_range", pa.table({
            "d_far": pa.array([datetime.date(1, 1, 1)], pa.date32()),
            "d_max": pa.array([2**31 - 1], pa.int32()).cast(pa.date32()),
            "ts_huge_s": pa.array([2**62], pa.timestamp("s")),
        }))
        for bad_sql in [
            "SELECT CAST(d_far AS TIMESTAMP(9)) FROM bad_range",
            "SELECT CAST(d_max AS TIMESTAMP) FROM bad_range",
            "SELECT CAST(ts_huge_s AS DATE) FROM bad_range",
        ]:
            with pytest.raises(ValueError):
                session.sql(bad_sql).collect()

        for bad_val in ["2023-02-29", "not-a-date", "", "2024-03-01 garbage", "2024-03-01 25:00:00", "0000-01-01 (BC)"]:
            session.register("one_bad", pa.table({"s": pa.array([bad_val], pa.string())}))
            for target_t in ["DATE", "TIMESTAMP", "TIME"]:
                with pytest.raises(ValueError, match="invalid cast"):
                    session.sql(f"SELECT CAST(s AS {target_t}) FROM one_bad").collect()

        # Invalid strings in untaken CASE arms (both column and folded constant) or filtered rows do not fail.
        session.register("bad_deferred", pa.table({
            "s_ok_and_bad": pa.array(["2024-03-01", "not-a-date"], pa.string()),
            "keep": pa.array([True, False]),
        }))
        deferred = pa.table(session.sql(
            "SELECT CASE WHEN keep THEN CAST(s_ok_and_bad AS DATE) ELSE DATE '1970-01-01' END AS r,"
            " CASE WHEN NOT keep THEN DATE '1970-01-01' ELSE"
            "   CASE WHEN keep THEN DATE '2024-03-01' ELSE CAST(CAST(DATE '2024-01-01' AS VARCHAR) || 'y' AS DATE) END"
            " END AS folded_r FROM bad_deferred"
        ).collect())
        assert deferred["r"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1)]
        assert deferred["folded_r"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1)]
        filtered = pa.table(session.sql("SELECT CAST(s_ok_and_bad AS DATE) AS r FROM bad_deferred WHERE keep").collect())
        assert filtered["r"].to_pylist() == [datetime.date(2024, 3, 1)]

        # Incompatible DATE/VARCHAR mixing still raises a type error without an explicit cast.
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT d > s_date FROM t").collect()
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT COALESCE(d, s_date) FROM t").collect()
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT d + ts FROM t").collect()

        # Python expression API casts directly across units, Time32/Time64, and LargeUtf8.
        q = session.from_arrow(table.slice(0, 3))
        py_out = pa.table(q.select(
            qe.col("ts").cast(qe.Type.date32).alias("ts_to_d"),
            qe.col("ts_ns").cast(qe.Type.date32).alias("ns_to_d"),
            qe.col("d").cast(qe.Type.timestamp("s")).alias("d_to_s_ts"),
            qe.col("d").cast(qe.Type.timestamp("us", tz="UTC")).alias("d_to_tz"),
            qe.col("ts").cast(qe.Type.time("s")).alias("ts_to_t32"),
            qe.col("d").cast(qe.Type.large_utf8()).alias("d_to_ls"),
            qe.col("tm").cast(qe.Type.utf8).alias("tm_to_s"),
            qe.col("s_date").cast(qe.Type.large_utf8()).cast(qe.Type.date32).alias("ls_to_d"),
            qe.col("s_ts").cast(qe.Type.timestamp("ms")).alias("s_to_ts_ms"),
        ).collect())
        assert py_out["ts_to_d"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1), datetime.date(1969, 12, 31)]
        assert py_out["ns_to_d"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1), datetime.date(1969, 12, 31)]
        assert py_out["d_to_s_ts"].type == pa.timestamp("s")
        assert py_out["d_to_tz"].type == pa.timestamp("us", tz="UTC")
        assert py_out["ts_to_t32"].cast(pa.int32()).to_pylist() == [0, 45296, 86399]
        assert py_out["d_to_ls"].type == pa.large_string()
        assert py_out["d_to_ls"].to_pylist() == ["2024-03-01", "1970-01-01", "1969-12-31"]
        assert py_out["tm_to_s"].to_pylist() == ["00:00:00", "01:01:01.5", "23:59:59.999999"]
        assert py_out["ls_to_d"].to_pylist() == [datetime.date(2024, 3, 1), datetime.date(1970, 1, 1), datetime.date(1969, 12, 31)]
        assert py_out["s_to_ts_ms"].type == pa.timestamp("ms")
        assert py_out["s_to_ts_ms"].to_pylist() == [
            datetime.datetime(2024, 3, 1, 12, 34, 56, 789000),
            datetime.datetime(2024, 3, 1, 12, 34, 56),
            datetime.datetime(2024, 3, 1, 0, 0),
        ]

        # Constant timestamp cast from an offset string keeps destination timezone/offset rules
        # when combined with an interval, matching plain CAST and DuckDB.
        for cast_sql, want_type, want_val in [
            ("SELECT CAST('2024-03-01 12:00:00+02' AS TIMESTAMP) AS v",
             pa.timestamp("us"), datetime.datetime(2024, 3, 1, 12, 0, 0)),
            ("SELECT CAST('2024-03-01 12:00:00+02' AS TIMESTAMP) + INTERVAL '0' SECOND AS v",
             pa.timestamp("us"), datetime.datetime(2024, 3, 1, 12, 0, 0)),
            ("SELECT CAST('2024-03-01 12:00:00+02' AS TIMESTAMP(0)) + INTERVAL 1 HOUR AS v",
             pa.timestamp("s"), datetime.datetime(2024, 3, 1, 13, 0, 0)),
            ("SELECT CAST('2024-03-01 12:00:00+02' AS TIMESTAMPTZ) + INTERVAL '0' SECOND AS v",
             pa.timestamp("us", tz="UTC"), datetime.datetime(2024, 3, 1, 10, 0, 0, tzinfo=datetime.timezone.utc)),
            ("SELECT CAST('2024-03-01 12:00:00+02' AS TIMESTAMP WITH TIME ZONE) + INTERVAL 1 HOUR AS v",
             pa.timestamp("us", tz="UTC"), datetime.datetime(2024, 3, 1, 11, 0, 0, tzinfo=datetime.timezone.utc)),
        ]:
            got_c = pa.table(session.sql(cast_sql).collect())
            assert got_c["v"].type == want_type, cast_sql
            assert got_c["v"].to_pylist() == [want_val], cast_sql


def test_current_date_and_timestamp():
    import datetime
    import duckdb

    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        before = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0) - datetime.timedelta(seconds=1)
        out = pa.table(session.sql(
            "SELECT current_date AS cd, today() AS td, current_date() AS cd2,"
            " current_timestamp AS ct, now() AS nw,"
            " current_date = today() AS d_eq, current_timestamp = now() AS ts_eq"
        ).collect())
        after = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=1)

        duck_types = db.sql(
            "SELECT current_date AS cd, today() AS td, current_date() AS cd2,"
            " current_timestamp AS ct, now() AS nw"
        ).to_arrow_table().schema.types
        assert out.schema.types[:5] == duck_types
        row = out.to_pylist()[0]
        assert row["d_eq"] is True and row["ts_eq"] is True
        assert row["cd"] == row["td"] == row["cd2"] == row["ct"].date()
        assert row["ct"] == row["nw"]
        assert before <= row["ct"] <= after

        # Statement consistency across batches, CTEs, subqueries, UNION, and views.
        b1 = pa.record_batch({"k": pa.array([1, 2, 3], pa.int32())})
        b2 = pa.record_batch({"k": pa.array([4, 5, 6], pa.int32())})
        session.register("nums", pa.Table.from_batches([b1, b2]))
        session.execute("CREATE VIEW v_now AS SELECT now() AS ts, current_date AS d")
        cons = pa.table(session.sql("""
            WITH c AS (SELECT now() AS cts, current_date AS cd)
            SELECT
                count(DISTINCT now()) AS distinct_now,
                count(DISTINCT current_date) AS distinct_cd,
                sum(CASE WHEN now() = current_timestamp THEN 1 ELSE 0 END) AS all_ts_eq,
                sum(CASE WHEN current_date = today() THEN 1 ELSE 0 END) AS all_d_eq,
                sum(CASE WHEN now() = c.cts THEN 1 ELSE 0 END) AS cte_eq,
                sum(CASE WHEN now() = v_now.ts THEN 1 ELSE 0 END) AS view_ts_eq,
                sum(CASE WHEN current_date = v_now.d THEN 1 ELSE 0 END) AS view_d_eq,
                sum(CASE WHEN year(now()) = year(current_date)
                              AND month(now()) = month(current_date)
                              AND day(now()) = day(current_date) THEN 1 ELSE 0 END) AS utc_parts_eq
            FROM nums CROSS JOIN c CROSS JOIN v_now
        """).collect()).to_pylist()[0]
        assert cons == {
            "distinct_now": 1,
            "distinct_cd": 1,
            "all_ts_eq": 6,
            "all_d_eq": 6,
            "cte_eq": 6,
            "view_ts_eq": 6,
            "view_d_eq": 6,
            "utc_parts_eq": 6,
        }
        # Scalar subquery and UNION ALL also see the exact same statement instant.
        sub_eq = pa.table(session.sql(
            "SELECT now() = (SELECT now()) AS sq_eq,"
            " (SELECT count(DISTINCT ts) FROM (SELECT now() AS ts UNION ALL SELECT current_timestamp AS ts) u) AS u_cnt"
        ).collect()).to_pylist()[0]
        assert sub_eq == {"sq_eq": True, "u_cnt": 1}

        # Works with intervals (including month/year folding), arithmetic, aggregates, and empty input.
        arith = pa.table(session.sql(
            "SELECT (current_date + INTERVAL '1' MONTH) AS next_m,"
            " (INTERVAL '1' YEAR + today()) AS next_y,"
            " (current_date + 7) - today() AS int_delta,"
            " (now() + INTERVAL '1' HOUR) - INTERVAL '1' HOUR = current_timestamp AS ts_rt,"
            " count(*) AS cnt, current_date AS cd, now() AS nw FROM nums"
        ).collect()).to_pylist()[0]
        expected_m = db.sql(f"SELECT CAST(DATE '{arith['cd']}' + INTERVAL '1' MONTH AS DATE)").fetchall()[0][0]
        expected_y = db.sql(f"SELECT CAST(DATE '{arith['cd']}' + INTERVAL '1' YEAR AS DATE)").fetchall()[0][0]
        assert arith["next_m"] == expected_m
        assert arith["next_y"] == expected_y
        assert arith["int_delta"] == 7
        assert arith["ts_rt"] is True
        assert arith["cnt"] == 6

        session.register("empty_nums", pa.table({"k": pa.array([], pa.int32())}))
        empty_out = pa.table(session.sql("SELECT current_date AS d, now() AS ts FROM empty_nums").collect())
        assert empty_out.num_rows == 0
        assert empty_out.schema.types == [pa.date32(), pa.timestamp("us", tz="UTC")]

        # Columns and aliases named current_date / current_timestamp take precedence over niladic functions, matching DuckDB.
        shadow_tbl = pa.table({
            "current_date": pa.array([42], pa.int64()),
            "current_timestamp": pa.array([99], pa.int64()),
        })
        order_tbl = pa.table({"a": pa.array([3, 1, 2], pa.int64())})
        session.register("shadow", shadow_tbl)
        session.register("ord_t", order_tbl)
        db.register("shadow", shadow_tbl)
        db.register("ord_t", order_tbl)
        for sql in [
            "SELECT current_date, current_timestamp FROM shadow",
            "SELECT current_date + 1 AS v FROM shadow",
            "SELECT current_date FROM shadow WHERE current_date = 42",
            "SELECT current_date FROM (SELECT CAST(5 AS BIGINT) AS current_date) sub",
            "SELECT a AS current_date FROM ord_t ORDER BY current_date",
            "SELECT a % 2 AS current_date, count(*) AS c FROM ord_t GROUP BY current_date ORDER BY current_date",
        ]:
            got, want = pa.table(session.sql(sql).collect()), db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql

        # Quoted "current_date" never falls back to the niladic function when no column exists.
        with pytest.raises(ValueError, match="unknown"):
            session.sql('SELECT "current_date" FROM ord_t').collect()

        # DML (CREATE TABLE AS, INSERT, UPDATE, DELETE), EXPLAIN, DESCRIBE, and repeated Query.collect().
        session.execute("CREATE TABLE log (id INT, d DATE, ts TIMESTAMPTZ)")
        session.execute("INSERT INTO log VALUES (1, current_date, now()), (2, today(), current_timestamp)")
        session.execute("UPDATE log SET d = current_date, ts = now() WHERE id = 2")
        session.execute("DELETE FROM log WHERE d > current_date")
        logged = pa.table(session.sql("SELECT id, d, ts FROM log ORDER BY id").collect()).to_pylist()
        assert len(logged) == 2
        assert logged[0]["d"] == logged[0]["ts"].date() and logged[1]["d"] == logged[1]["ts"].date()
        assert logged[1]["ts"] >= logged[0]["ts"]
        session.execute("CREATE TABLE snap AS SELECT current_date AS d, now() AS ts FROM nums")
        assert pa.table(session.sql("SELECT count(DISTINCT ts) AS n FROM snap").collect())["n"].to_pylist() == [1]
        assert pa.table(session.sql("EXPLAIN SELECT current_date, now()").collect()).num_rows >= 1
        assert pa.table(session.sql("DESCRIBE snap").collect()).num_rows == 2

        lazy_q = session.sql("SELECT now() AS ts")
        assert pa.table(lazy_q.collect())["ts"].to_pylist() == pa.table(lazy_q.collect())["ts"].to_pylist()

        # Quoted vs unquoted ordinary columns remain structurally equal in GROUP BY and DISTINCT ORDER BY.
        for eq_sql in [
            'SELECT a + 1 AS v FROM ord_t GROUP BY "a" + 1 ORDER BY 1',
            'SELECT DISTINCT a + 1 AS v FROM ord_t ORDER BY "a" + 1',
        ]:
            got_e, want_e = pa.table(session.sql(eq_sql).collect()), db.sql(eq_sql).to_arrow_table()
            assert got_e.schema.types == want_e.schema.types, eq_sql
            assert got_e.to_pylist() == want_e.to_pylist(), eq_sql

        # Multi-row ADBC bound INSERT shares one statement timestamp across all bound rows.
        adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
        import quixote.adbc as qadbc
        _ = adbc_dbapi
        with qadbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE adbc_log (id INT, ts TIMESTAMPTZ)")
            cur.executemany("INSERT INTO adbc_log VALUES (?, now())", [(i,) for i in range(50)])
            cur.execute("SELECT count(DISTINCT ts) AS n, count(*) AS c FROM adbc_log")
            assert cur.fetch_arrow_table().to_pydict() == {"n": [1], "c": [50]}

        # Passing arguments or calling current_timestamp() with parens is rejected (matches DuckDB).
        for bad in ["SELECT now(1)", "SELECT today(1)", "SELECT current_date(1)"]:
            with pytest.raises(ValueError):
                session.sql(bad).collect()
        with pytest.raises(NotImplementedError):
            session.sql("SELECT current_timestamp()").collect()


def test_extract_parts_and_date_trunc_units_match_duckdb():
    import datetime
    import duckdb

    table = pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6, 7, 8, 9], pa.int32()),
        "d": pa.array([
            datetime.date(2024, 1, 1),    # Mon, Q1, doy=1, ISO week 1
            datetime.date(2024, 1, 7),    # Sun, Q1, doy=7, ISO week 1, dow=0, isodow=7
            datetime.date(2024, 2, 29),   # Thu leap day, Q1, doy=60, ISO week 9
            datetime.date(2024, 12, 31),  # Tue, Q4, doy=366, ISO week 1 of 2025
            datetime.date(2023, 1, 1),    # Sun, Q1, doy=1, ISO week 52 of 2022
            datetime.date(2020, 12, 31),  # Thu, Q4, doy=366, ISO week 53 of 2020
            datetime.date(1970, 1, 1),    # Thu, epoch=0
            datetime.date(1969, 12, 31),  # Wed, pre-epoch, ISO week 1 of 1970
            None,
        ], pa.date32()),
        "ts": pa.array([
            datetime.datetime(2024, 1, 1, 0, 0, 0),
            datetime.datetime(2024, 1, 7, 12, 30, 45, 500000),
            datetime.datetime(2024, 2, 29, 23, 59, 59, 999999),
            datetime.datetime(2024, 12, 31, 6, 0, 0),
            datetime.datetime(2023, 1, 1, 0, 0, 0),
            datetime.datetime(2020, 12, 31, 12, 0, 0),
            datetime.datetime(1970, 1, 1, 0, 0, 0),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 500000),
            None,
        ], pa.timestamp("us")),
        "ts_ms": pa.array([
            datetime.datetime(2024, 4, 15, 3, 4, 5, 250000),
            datetime.datetime(2024, 7, 1, 0, 0, 0),
            datetime.datetime(2024, 10, 31, 23, 59, 59, 999000),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 500000),
            datetime.datetime(2000, 3, 1, 0, 0, 0),
            datetime.datetime(1900, 3, 1, 0, 0, 0),
            datetime.datetime(1970, 1, 1, 0, 0, 0),
            datetime.datetime(2023, 1, 1, 0, 0, 0),
            None,
        ], pa.timestamp("ms")),
        "ts_tz": pa.array([
            datetime.datetime(2024, 1, 7, 12, 30, 45, 500000, tzinfo=datetime.timezone.utc),
            datetime.datetime(2024, 12, 31, 6, 0, 0, tzinfo=datetime.timezone.utc),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 500000, tzinfo=datetime.timezone.utc),
            None, None, None, None, None, None,
        ], pa.timestamp("us", tz="UTC")),
        "tm": pa.array([0, 3723500000, 86399999999, None, None, None, None, None, None], pa.time64("us")),
    })
    queries = [
        "SELECT extract(dow FROM d) AS dow, extract(isodow FROM d) AS isodow,"
        " extract(doy FROM d) AS doy, extract(week FROM d) AS wk,"
        " extract(quarter FROM d) AS q, extract(epoch FROM d) AS ep FROM t ORDER BY id",
        "SELECT dayofweek(d) AS dow, isodow(d) AS isodow, dayofyear(d) AS doy,"
        " week(d) AS wk, quarter(d) AS q, epoch(d) AS ep FROM t ORDER BY id",
        "SELECT date_part('dow', d) AS dow, date_part('doy', d) AS doy,"
        " date_part('week', d) AS wk, date_part('quarter', d) AS q,"
        " date_part('epoch', ts) AS ep FROM t ORDER BY id",
        "SELECT extract(dow FROM ts) AS dow, extract(isodow FROM ts) AS isodow,"
        " extract(doy FROM ts) AS doy, extract(week FROM ts) AS wk,"
        " extract(quarter FROM ts) AS q, extract(epoch FROM ts) AS ep,"
        " epoch(ts) AS ep2 FROM t ORDER BY id",
        "SELECT extract(dow FROM ts_ms) AS dow, extract(doy FROM ts_ms) AS doy,"
        " extract(week FROM ts_ms) AS wk, extract(quarter FROM ts_ms) AS q,"
        " extract(epoch FROM ts_ms) AS ep FROM t ORDER BY id",
        "SELECT extract(dow FROM ts_tz) AS dow, extract(week FROM ts_tz) AS wk,"
        " extract(quarter FROM ts_tz) AS q, extract(epoch FROM ts_tz) AS ep FROM t ORDER BY id",
        "SELECT extract(epoch FROM tm) AS ep, epoch(tm) AS ep2 FROM t ORDER BY id",
        "SELECT date_trunc('week', ts) AS w, date_trunc('quarter', ts) AS q FROM t ORDER BY id",
        "SELECT date_trunc('week', ts_tz) AS w, date_trunc('quarter', ts_tz) AS q FROM t ORDER BY id",
        "SELECT extract(week FROM DATE '0001-01-01') AS w1, extract(dow FROM DATE '0001-01-01') AS d1,"
        " dayofweek(CAST(NULL AS DATE)) AS n1, extract(epoch FROM CAST(NULL AS TIMESTAMP)) AS n2",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        db.register("t", table)
        session.register("t", table)
        for sql in queries:
            got, want = pa.table(session.sql(sql).collect()), db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql

        null_out = pa.table(session.sql(
            "SELECT extract(dow FROM NULL) AS n1, extract(dow FROM CAST(NULL AS DATE)) AS n2,"
            " extract(epoch FROM NULL) AS n3"
        ).collect())
        assert null_out.schema.types == [pa.int64(), pa.int64(), pa.float64()]
        assert null_out.to_pylist() == [{"n1": None, "n2": None, "n3": None}]

        # date_trunc on millisecond timestamp preserves millisecond precision (DuckDB widens to us).
        ms_sql = "SELECT date_trunc('weeks', ts_ms) AS w, date_trunc('quarters', ts_ms) AS q FROM t ORDER BY id"
        got_ms, want_ms = pa.table(session.sql(ms_sql).collect()), db.sql(ms_sql).to_arrow_table()
        assert got_ms.schema.types == [pa.timestamp("ms"), pa.timestamp("ms")]
        assert got_ms.to_pylist() == want_ms.to_pylist()

        # date_trunc on DATE preserves DATE type (DuckDB returns TIMESTAMP); verify calendar dates match.
        got_dt = pa.table(session.sql(
            "SELECT date_trunc('week', d) AS w, date_trunc('quarter', d) AS q,"
            " date_trunc('weeks', d) AS ws, date_trunc('quarters', d) AS qs FROM t ORDER BY id"
        ).collect())
        want_dt = db.sql("SELECT date_trunc('week', d) AS w, date_trunc('quarter', d) AS q FROM t ORDER BY id").to_arrow_table()
        assert got_dt.schema.types == [pa.date32(), pa.date32(), pa.date32(), pa.date32()]
        assert got_dt["w"].to_pylist() == [None if x is None else x.date() for x in want_dt["w"].to_pylist()]
        assert got_dt["q"].to_pylist() == [None if x is None else x.date() for x in want_dt["q"].to_pylist()]
        assert got_dt["ws"].to_pylist() == got_dt["w"].to_pylist()
        assert got_dt["qs"].to_pylist() == got_dt["q"].to_pylist()

        # Date64 support.
        session.register("d64", pa.table({"d": pa.array([0, -1, 19723 * 86400000 + 500, None], pa.date64())}))
        d64_out = pa.table(session.sql(
            "SELECT dayofweek(d) AS dow, week(d) AS wk, quarter(d) AS q, epoch(d) AS ep,"
            " date_trunc('week', d) AS tw, date_trunc('quarter', d) AS tq FROM d64"
        ).collect())
        assert d64_out["dow"].to_pylist() == [4, 3, 1, None]
        assert d64_out["wk"].to_pylist() == [1, 1, 1, None]
        assert d64_out["q"].to_pylist() == [1, 4, 1, None]
        assert d64_out["ep"].to_pylist() == [0.0, -0.001, 19723 * 86400.0 + 0.5, None]
        assert d64_out["tw"].type == pa.date64() and d64_out["tq"].type == pa.date64()
        assert d64_out["tw"].cast(pa.int64()).to_pylist() == [-3 * 86400000, -3 * 86400000, 19723 * 86400000, None]
        assert d64_out["tq"].cast(pa.int64()).to_pylist() == [0, -92 * 86400000, 19723 * 86400000, None]

        # Empty input preserves types.
        session.register("empty_t", table.slice(0, 0))
        empty_out = pa.table(session.sql(
            "SELECT dayofweek(d) AS a, dayofyear(d) AS b, week(d) AS c, quarter(d) AS q,"
            " epoch(ts) AS e, date_trunc('week', d) AS tw, date_trunc('quarter', d) AS tq FROM empty_t"
        ).collect())
        assert empty_out.num_rows == 0
        assert empty_out.schema.types == [pa.int64(), pa.int64(), pa.int64(), pa.int64(), pa.float64(), pa.date32(), pa.date32()]

        # Plural/synonym extract and date_part units match DuckDB.
        for alias_sql in [
            "SELECT extract(weeks FROM d) AS w, extract(quarters FROM d) AS q,"
            " extract(weekday FROM d) AS wd, extract(weekofyear FROM d) AS woy FROM t ORDER BY id",
            "SELECT date_part('weeks', d) AS w, date_part('quarters', d) AS q,"
            " date_part('weekday', d) AS wd, date_part('weekofyear', d) AS woy FROM t ORDER BY id",
            "SELECT weekday(d) AS wd, weekofyear(d) AS woy FROM t ORDER BY id",
            "SELECT id FROM t WHERE epoch(DATE '1970-01-02') = 86400.0 AND id = 1",
        ]:
            got_a, want_a = pa.table(session.sql(alias_sql).collect()), db.sql(alias_sql).to_arrow_table()
            assert got_a.schema.types == want_a.schema.types, alias_sql
            assert got_a.to_pylist() == want_a.to_pylist(), alias_sql

        # Reject arbitrary non-temporal unit names in extract/date_part.
        for bad_unit in [
            "SELECT extract(upper FROM 'abc')",
            "SELECT date_part('length', 'abcd')",
            "SELECT extract(bogus FROM DATE '2024-01-01')",
        ]:
            with pytest.raises(ValueError, match="unsupported DATE_PART/EXTRACT unit"):
                session.sql(bad_unit).collect()

        # Time32 (s, ms) and Time64 (ns) epoch, plus Timestamp(ns) parts and epoch.
        session.register("sub_t", pa.table({
            "t32s": pa.array([0, 3723, None, None], pa.time32("s")),
            "t32ms": pa.array([0, 3723500, None, None], pa.time32("ms")),
            "t64ns": pa.array([0, 1, 3723500000000, None], pa.time64("ns")),
            "ts_ns": pa.array([
                0,
                1,
                # 2024-02-29 23:59:59.999999999 UTC (Thursday; floored, not rounded to Friday).
                1709251199_999_999_999,
                None,
            ], pa.timestamp("ns")),
            "ts_ny": pa.array([
                datetime.datetime(2024, 1, 8, 2, 0, 0, tzinfo=datetime.timezone.utc),  # Mon UTC / Sun 21:00 NY
                None, None, None,
            ], pa.timestamp("us", tz="America/New_York")),
        }))
        sub_out = pa.table(session.sql(
            "SELECT epoch(t32s) AS es, epoch(t32ms) AS ems, epoch(t64ns) AS ens,"
            " dayofweek(ts_ns) AS ns_dow, epoch(ts_ns) AS ns_ep FROM sub_t"
        ).collect())
        assert sub_out["es"].to_pylist()[:3] == [0.0, 3723.0, None]
        assert sub_out["ems"].to_pylist()[:3] == [0.0, 3723.5, None]
        assert sub_out["ens"].to_pylist() == [0.0, 1e-9, 3723.5, None]
        assert sub_out["ns_dow"].to_pylist() == [4, 4, 4, None]
        assert sub_out["ns_ep"].to_pylist()[0:2] == [0.0, 1e-9]

        # Non-UTC zoned timestamp computes parts and truncation in UTC while preserving timezone.
        ny_out = pa.table(session.sql(
            "SELECT dayofweek(ts_ny) AS dow, date_trunc('week', ts_ny) AS tw FROM sub_t"
        ).collect())
        assert ny_out["dow"].to_pylist()[:2] == [1, None]
        assert ny_out["tw"].type == pa.timestamp("us", tz="America/New_York")
        assert ny_out["tw"].cast(pa.int64()).to_pylist()[:2] == [1704672000 * 1_000_000, None]

        # Overflow on Date32 INT32_MIN and Timestamp(ns) INT64_MIN for date_trunc('week'/'quarter'),
        # plus CASE deferral when the overflowing row is skipped.
        session.register("min_vals", pa.table({
            "flag": pa.array([0, 1], pa.int32()),
            "d": pa.array([-(2**31), 0], pa.int32()).cast(pa.date32()),
            "ns": pa.array([-(2**63), 0], pa.int64()).cast(pa.timestamp("ns")),
        }))
        for bad_sql in [
            "SELECT date_trunc('week', d) FROM min_vals",
            "SELECT date_trunc('quarter', d) FROM min_vals",
            "SELECT date_trunc('week', ns) FROM min_vals",
            "SELECT date_trunc('quarter', ns) FROM min_vals",
        ]:
            with pytest.raises(ValueError, match="overflow"):
                session.sql(bad_sql).collect()
        case_out = pa.table(session.sql(
            "SELECT CASE WHEN flag = 1 THEN date_trunc('week', d) ELSE DATE '2024-01-01' END AS w,"
            " date_trunc('hour', NULL) AS nh FROM min_vals ORDER BY flag"
        ).collect())
        assert case_out["w"].to_pylist() == [datetime.date(2024, 1, 1), datetime.date(1969, 12, 29)]
        assert case_out["nh"].type == pa.timestamp("us") and case_out["nh"].to_pylist() == [None, None]

        # Type errors on non-temporal columns.
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT dayofweek(id) FROM t").collect()
        with pytest.raises((TypeError, ValueError)):
            session.sql("SELECT epoch(id) FROM t").collect()

        # Python expression API.
        q = session.from_arrow(table.slice(0, 4))
        py_out = pa.table(q.select(
            qe.col("d").day_of_week().alias("dow"),
            qe.col("d").iso_day_of_week().alias("isodow"),
            qe.col("d").day_of_year().alias("doy"),
            qe.col("d").week().alias("wk"),
            qe.col("d").quarter().alias("q"),
            qe.col("ts").epoch().alias("ep"),
            qe.col("d").date_trunc("week").alias("tw"),
            qe.col("d").date_trunc("quarter").alias("tq"),
        ).collect())
        assert py_out["dow"].to_pylist() == [1, 0, 4, 2]
        assert py_out["isodow"].to_pylist() == [1, 7, 4, 2]
        assert py_out["doy"].to_pylist() == [1, 7, 60, 366]
        assert py_out["wk"].to_pylist() == [1, 1, 9, 1]
        assert py_out["q"].to_pylist() == [1, 1, 1, 4]
        assert py_out["ep"].to_pylist() == [1704067200.0, 1704630645.5, 1709251199.999999, 1735624800.0]
        assert py_out["tw"].to_pylist() == [
            datetime.date(2024, 1, 1), datetime.date(2024, 1, 1),
            datetime.date(2024, 2, 26), datetime.date(2024, 12, 30),
        ]
        assert py_out["tq"].to_pylist() == [
            datetime.date(2024, 1, 1), datetime.date(2024, 1, 1),
            datetime.date(2024, 1, 1), datetime.date(2024, 10, 1),
        ]

        # Mixing EXTRACT and scalar function spellings in GROUP BY remains interchangeable.
        for gb_sql, want_vals in [
            ("SELECT year(d) AS y FROM t GROUP BY EXTRACT(year FROM d) ORDER BY y NULLS LAST",
             [1969, 1970, 2020, 2023, 2024, None]),
            ("SELECT EXTRACT(year FROM d) AS y FROM t GROUP BY year(d) ORDER BY y NULLS LAST",
             [1969, 1970, 2020, 2023, 2024, None]),
            ("SELECT week(d) AS w FROM t GROUP BY EXTRACT(week FROM d) ORDER BY w NULLS LAST",
             [1, 9, 52, 53, None]),
            ("SELECT EXTRACT(dow FROM d) AS dw FROM t GROUP BY dayofweek(d) ORDER BY dw NULLS LAST",
             [0, 1, 2, 3, 4, None]),
        ]:
            assert pa.table(session.sql(gb_sql).collect())[0].to_pylist() == want_vals, gb_sql


def test_runtime_intervals_and_date_diff_match_duckdb():
    import datetime
    import duckdb

    table = pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6, 7], pa.int32()),
        "d": pa.array([
            datetime.date(2024, 1, 31),   # leap-year Jan 31 -> Feb 29
            datetime.date(2023, 1, 31),   # non-leap Jan 31 -> Feb 28
            datetime.date(2024, 2, 29),   # leap day + 1 year -> 2025-02-28
            datetime.date(2024, 3, 31),   # Mar 31 - 1 month -> Feb 29
            datetime.date(1969, 12, 31),  # pre-epoch
            datetime.date(1970, 1, 1),    # epoch
            None,
        ], pa.date32()),
        "d2": pa.array([
            datetime.date(2024, 2, 1),
            datetime.date(2024, 2, 7),
            datetime.date(2025, 2, 28),
            datetime.date(2024, 3, 24),
            datetime.date(1970, 1, 7),
            datetime.date(1969, 12, 25),
            None,
        ], pa.date32()),
        "ts": pa.array([
            datetime.datetime(2024, 1, 31, 12, 30, 45, 123456),
            datetime.datetime(2023, 1, 31, 23, 15, 0, 500000),
            datetime.datetime(2024, 2, 29, 0, 0, 0, 999999),
            datetime.datetime(2024, 3, 31, 10, 0, 0, 0),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 500000),
            datetime.datetime(1970, 1, 1, 0, 0, 0, 500000),
            None,
        ], pa.timestamp("us")),
        "ts2": pa.array([
            datetime.datetime(2024, 2, 1, 0, 0, 0, 0),
            datetime.datetime(2024, 2, 7, 1, 45, 30, 750000),
            datetime.datetime(2024, 2, 28, 23, 59, 59, 0),
            datetime.datetime(2024, 4, 1, 10, 0, 0, 0),
            datetime.datetime(1970, 1, 1, 0, 0, 0, 500000),
            datetime.datetime(1969, 12, 31, 23, 59, 59, 500000),
            None,
        ], pa.timestamp("us")),
        "ts_tz": pa.array([
            datetime.datetime(2024, 1, 31, 12, 30, 0, tzinfo=datetime.timezone.utc),
            datetime.datetime(1969, 12, 31, 23, 0, 0, tzinfo=datetime.timezone.utc),
            None, None, None, None, None,
        ], pa.timestamp("us", tz="UTC")),
        "tm1": pa.array([0, 3600000000, 86399999999, None, None, None, None], pa.time64("us")),
        "tm2": pa.array([5400500000, 1800000000, 0, None, None, None, None], pa.time64("us")),
    })
    exact_queries = [
        # Timestamp +/- INTERVAL (exact schema + values match DuckDB)
        "SELECT ts + INTERVAL '1 month' AS a, ts - INTERVAL '1 month' AS b,"
        " ts + INTERVAL 1 YEAR AS c, ts + INTERVAL '1 quarter' AS d,"
        " ts + INTERVAL 90 MINUTE AS e, ts - INTERVAL '90 minutes' AS f,"
        " ts + INTERVAL '1 day' AS g, ts + INTERVAL '2 weeks' AS h,"
        " ts + INTERVAL '500 millisecond' AS ms, ts + INTERVAL '250 microsecond' AS us,"
        " INTERVAL '1 month' + ts AS comm_m, INTERVAL 90 MINUTE + ts AS comm_min"
        " FROM t ORDER BY id",
        "SELECT ts_tz + INTERVAL '1 month' AS m, ts_tz + INTERVAL 90 MINUTE AS mn FROM t ORDER BY id",
        # DATE +/- sub-day INTERVAL promotes to TIMESTAMP(us) (matches DuckDB)
        "SELECT d + INTERVAL 90 MINUTE AS a, d - INTERVAL '30 seconds' AS b,"
        " INTERVAL '2 hours' + d AS c, DATE '2024-01-31' + INTERVAL 90 MINUTE AS k FROM t ORDER BY id",
        # date_diff / datediff across all 10 units on DATE, TIMESTAMP, mixed, TIMESTAMPTZ, TIME
        "SELECT date_diff('year', d, d2) AS y, date_diff('quarter', d, d2) AS q,"
        " date_diff('month', d, d2) AS m, date_diff('week', d, d2) AS w,"
        " date_diff('day', d, d2) AS dy, date_diff('hour', d, d2) AS h,"
        " date_diff('minute', d, d2) AS mn, date_diff('second', d, d2) AS s,"
        " date_diff('millisecond', d, d2) AS ms, date_diff('microsecond', d, d2) AS us FROM t ORDER BY id",
        "SELECT datediff('years', ts, ts2) AS y, datediff('quarters', ts, ts2) AS q,"
        " datediff('months', ts, ts2) AS m, datediff('weeks', ts, ts2) AS w,"
        " datediff('days', ts, ts2) AS dy, datediff('hours', ts, ts2) AS h,"
        " datediff('minutes', ts, ts2) AS mn, datediff('seconds', ts, ts2) AS s,"
        " datediff('milliseconds', ts, ts2) AS ms, datediff('microseconds', ts, ts2) AS us FROM t ORDER BY id",
        "SELECT date_diff('day', d, ts2) AS dd, date_diff('hour', d, ts2) AS dh,"
        " date_diff('month', ts, d2) AS dm, date_diff('microsecond', d, ts2) AS dus FROM t ORDER BY id",
        "SELECT date_diff('hour', tm1, tm2) AS h, date_diff('minute', tm1, tm2) AS m,"
        " date_diff('second', tm1, tm2) AS s, date_diff('millisecond', tm1, tm2) AS ms,"
        " date_diff('microsecond', tm1, tm2) AS us FROM t ORDER BY id",
        "SELECT date_diff('month', ts_tz, TIMESTAMP WITH TIME ZONE '2024-06-01 00:00:00+00') AS m FROM t ORDER BY id",
        # Constant intervals with whitespace and quarters
        "SELECT TIMESTAMP '2024-01-31 12:00:00' + INTERVAL ' 1 month ' AS a,"
        " TIMESTAMP '2024-01-31 12:00:00' + INTERVAL '1 quarter' AS b,"
        " TIMESTAMP '2024-01-31 12:00:00' + INTERVAL '500 milliseconds' AS c,"
        " TIMESTAMP '2024-01-31 12:00:00' + INTERVAL '250 microseconds' AS d",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        db.register("t", table)
        session.register("t", table)
        for sql in exact_queries:
            got, want = pa.table(session.sql(sql).collect()), db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql

        # DATE +/- (day|week|month|quarter|year) INTERVAL preserves DATE type (DuckDB returns TIMESTAMP).
        date_sql = (
            "SELECT d + INTERVAL '1 month' AS m1, d - INTERVAL '1 month' AS mm1,"
            " d + INTERVAL 1 YEAR AS y1, d + INTERVAL '1 quarter' AS q1,"
            " d + INTERVAL '1 week' AS w1, INTERVAL ' 1 month ' + d AS cm,"
            " DATE '2024-01-31' + INTERVAL '1 month' AS km,"
            " DATE '2024-01-31' + INTERVAL '1 quarter' AS kq FROM t ORDER BY id"
        )
        got_d = pa.table(session.sql(date_sql).collect())
        want_d = db.sql(date_sql).to_arrow_table()
        assert got_d.schema.types == [pa.date32()] * 8
        for name in got_d.column_names:
            assert got_d[name].to_pylist() == [None if x is None else x.date() for x in want_d[name].to_pylist()], name

        # Precision widening on coarser Timestamp units, plus nanosecond preservation on month shifts.
        session.register("units", pa.table({
            "ts_s": pa.array([0, 1706659200, None], pa.timestamp("s")),
            "ts_ms": pa.array([0, 1706659200500, None], pa.timestamp("ms")),
            "ts_ns": pa.array([1706659200_000_000_123, -1, None], pa.timestamp("ns")),
            "ts_ns2": pa.array([1706659200_000_001_500, 1, None], pa.timestamp("ns")),
            "d64": pa.array([19753 * 86400000, -86400000, None], pa.date64()),
            "d64_2": pa.array([19782 * 86400000, 0, None], pa.date64()),
            "t32s": pa.array([0, 3600, None], pa.time32("s")),
            "t32ms": pa.array([1500, 5400500, None], pa.time32("ms")),
            "ts_ny": pa.array([
                datetime.datetime(2024, 3, 10, 6, 30, 0, tzinfo=datetime.timezone.utc),
                None, None,
            ], pa.timestamp("us", tz="America/New_York")),
        }))
        u_out = pa.table(session.sql(
            "SELECT ts_s + INTERVAL '500 millisecond' AS s_ms,"
            " ts_s + INTERVAL '250 microsecond' AS s_us,"
            " ts_ms + INTERVAL '250 microsecond' AS ms_us,"
            " ts_ns + INTERVAL '1 month' AS ns_m,"
            " d64 + INTERVAL '1 month' AS d64_m,"
            " date_diff('millisecond', ts_s, ts_ms) AS d_sms,"
            " date_diff('month', d64, d64_2) AS d_d64,"
            " date_diff('millisecond', t32s, t32ms) AS d_t32,"
            " date_diff('microsecond', ts_ns, ts_ns2) AS d_ns_us,"
            " date_diff('second', ts_ns, ts_ns2) AS d_ns_s,"
            " ts_ny + INTERVAL '1 day' AS ny_d FROM units"
        ).collect())
        assert u_out["s_ms"].type == pa.timestamp("ms")
        assert u_out["s_ms"].cast(pa.int64()).to_pylist() == [500, 1706659200500, None]
        assert u_out["s_us"].type == pa.timestamp("us")
        assert u_out["s_us"].cast(pa.int64()).to_pylist() == [250, 1706659200000250, None]
        assert u_out["ms_us"].type == pa.timestamp("us")
        assert u_out["ms_us"].cast(pa.int64()).to_pylist() == [250, 1706659200500250, None]
        assert u_out["ns_m"].type == pa.timestamp("ns")
        assert u_out["ns_m"].cast(pa.int64()).to_pylist()[0] == 1709164800_000_000_123  # 2024-02-29 + 123 ns
        assert u_out["d64_m"].type == pa.date64()
        assert u_out["d64_m"].cast(pa.int64()).to_pylist() == [19782 * 86400000, 30 * 86400000, None]
        assert u_out["d_sms"].to_pylist() == [0, 500, None]
        assert u_out["d_d64"].to_pylist() == [1, 1, None]
        assert u_out["d_t32"].to_pylist() == [1500, 1800500, None]
        # Nanosecond date_diff floors nanoseconds to the target unit: -1 ns floors to -1 us / -1 s.
        assert u_out["d_ns_us"].to_pylist() == [1, 1, None]
        assert u_out["d_ns_s"].to_pylist() == [0, 1, None]
        assert u_out["ny_d"].type == pa.timestamp("us", tz="America/New_York")
        assert u_out["ny_d"].cast(pa.int64()).to_pylist()[0] == (
            int(datetime.datetime(2024, 3, 11, 6, 30, 0, tzinfo=datetime.timezone.utc).timestamp()) * 1_000_000
        )

        # Constant CAST(... AS TIMESTAMP(p)) + finer INTERVAL floors to p before adding.
        const_p = pa.table(session.sql(
            "SELECT CAST('2024-01-01 00:00:00.7' AS TIMESTAMP(0)) + INTERVAL 500 MILLISECOND AS a,"
            " CAST('2024-01-01 00:00:00.0007' AS TIMESTAMP(3)) + INTERVAL 500 MICROSECOND AS b,"
            " CAST('1969-12-31 23:59:59.7' AS TIMESTAMP(0)) + INTERVAL 1 MILLISECOND AS c"
        ).collect())
        assert const_p.schema.types == [pa.timestamp("ms"), pa.timestamp("us"), pa.timestamp("ms")]
        assert const_p.to_pylist() == [{
            "a": datetime.datetime(2024, 1, 1, 0, 0, 0, 500000),
            "b": datetime.datetime(2024, 1, 1, 0, 0, 0, 500),
            "c": datetime.datetime(1969, 12, 31, 23, 59, 59, 1000),
        }]

        # String timestamp literal paired with DATE in sub-day date_diff keeps its time component
        # (matching TIMESTAMP '2024-01-31 10:00:00'; DuckDB coerces bare string to DATE and drops 10:00:00).
        str_got = pa.table(session.sql("SELECT date_diff('hour', d, '2024-01-31 10:00:00') AS h FROM t ORDER BY id").collect())
        str_want = db.sql("SELECT date_diff('hour', d, TIMESTAMP '2024-01-31 10:00:00') AS h FROM t ORDER BY id").to_arrow_table()
        assert str_got.to_pylist() == str_want.to_pylist()
        assert str_got["h"].to_pylist()[0] == 10

        # Coarser TIME peers keep fractional seconds from time strings, and zoned timestamp
        # peers apply explicit UTC offsets in string operands (matching DuckDB).
        str_peer = pa.table(session.sql(
            "SELECT date_diff('millisecond', t32s, '00:00:00.500') AS ms_s,"
            " date_diff('millisecond', '00:00:00.500', t32s) AS ms_s_rev,"
            " date_diff('microsecond', t32s, '00:00:00.500001') AS us_s,"
            " date_diff('microsecond', t32ms, '00:00:01.500500') AS us_ms,"
            " date_diff('hour', ts_ny, '2024-03-10 08:30:00+02:00') AS ny_off,"
            " date_diff('hour', TIMESTAMPTZ '2024-01-01 00:00:00+00:00', '2024-01-01 02:00:00+02:00') AS utc_off,"
            " date_diff('hour', '2024-01-01 02:00:00+02:00', TIMESTAMPTZ '2024-01-01 00:00:00+00:00') AS utc_off_rev,"
            " date_diff('hour', TIMESTAMP '2024-01-01 00:00:00', '2024-01-01 02:00:00+02:00') AS naive_off"
            " FROM units"
        ).collect())
        assert str_peer["ms_s"].to_pylist() == [500, -3599500, None]
        assert str_peer["ms_s_rev"].to_pylist() == [-500, 3599500, None]
        assert str_peer["us_s"].to_pylist() == [500001, -3599499999, None]
        assert str_peer["us_ms"].to_pylist() == [500, -5398999500, None]
        assert str_peer["ny_off"].to_pylist() == [0, None, None]
        want_off = db.sql(
            "SELECT date_diff('hour', TIMESTAMPTZ '2024-01-01 00:00:00+00:00', '2024-01-01 02:00:00+02:00') AS utc_off,"
            " date_diff('hour', '2024-01-01 02:00:00+02:00', TIMESTAMPTZ '2024-01-01 00:00:00+00:00') AS utc_off_rev,"
            " date_diff('hour', TIMESTAMP '2024-01-01 00:00:00', '2024-01-01 02:00:00+02:00') AS naive_off"
        ).to_arrow_table().to_pylist()[0]
        assert str_peer["utc_off"].to_pylist()[0] == want_off["utc_off"] == 0
        assert str_peer["utc_off_rev"].to_pylist()[0] == want_off["utc_off_rev"] == 0
        assert str_peer["naive_off"].to_pylist()[0] == want_off["naive_off"] == 2

        # Untyped NULL paired with TIME in date_diff infers TIME in either operand order (matching DuckDB).
        null_tm = pa.table(session.sql(
            "SELECT date_diff('hour', tm1, NULL) AS a, date_diff('hour', NULL, tm1) AS b FROM t ORDER BY id"
        ).collect())
        want_null_tm = db.sql(
            "SELECT date_diff('hour', tm1, NULL) AS a, date_diff('hour', NULL, tm1) AS b FROM t ORDER BY id"
        ).to_arrow_table()
        assert null_tm.to_pylist() == want_null_tm.to_pylist()

        # Unbound parameter paired with TIME infers TIME instead of prematurely defaulting to TIMESTAMP.
        adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
        import quixote.adbc as qadbc
        _ = adbc_dbapi
        with qadbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as conn, conn.cursor() as cur:
            cur.adbc_ingest("t_time", pa.table({"tm": pa.array([3600_000_000], pa.time64("us"))}), mode="create")
            assert cur.adbc_prepare("SELECT date_diff('hour', tm, ?) FROM t_time").field(0).type == pa.time64("us")
            assert cur.adbc_prepare("SELECT date_diff('hour', ?, tm) FROM t_time").field(0).type == pa.time64("us")
            cur.execute("SELECT date_diff('hour', tm, ?) AS d FROM t_time", parameters=(datetime.time(4, 0, 0),))
            assert cur.fetchall() == [(3,)]

        # Mixing Date and Time in date_diff reports incompatible temporal operands regardless of order.
        with pytest.raises(TypeError, match="compatible temporal"):
            session.sql("SELECT date_diff('day', d, tm1) FROM t").collect()
        with pytest.raises(TypeError, match="compatible temporal"):
            session.sql("SELECT date_diff('day', tm1, d) FROM t").collect()

        # Empty input preserves types.
        session.register("empty_t", table.slice(0, 0))
        empty_out = pa.table(session.sql(
            "SELECT d + INTERVAL '1 month' AS dm, d + INTERVAL 90 MINUTE AS dmin,"
            " ts + INTERVAL '1 day' AS td, date_diff('month', d, d2) AS diff FROM empty_t"
        ).collect())
        assert empty_out.num_rows == 0
        assert empty_out.schema.types == [pa.date32(), pa.timestamp("us"), pa.timestamp("us"), pa.int64()]

        # Overflow checks and CASE deferral on runtime intervals and date_diff.
        session.register("extreme", pa.table({
            "flag": pa.array([0, 1], pa.int32()),
            "d": pa.array([2**31 - 1, 0], pa.int32()).cast(pa.date32()),
            "ts_min": pa.array([-(2**63), 0], pa.int64()).cast(pa.timestamp("ns")),
        }))
        with pytest.raises(ValueError, match="overflow"):
            session.sql("SELECT d + INTERVAL '1 month' FROM extreme").collect()
        with pytest.raises(ValueError, match="overflow"):
            session.sql("SELECT ts_min - INTERVAL '1 month' FROM extreme").collect()
        deferred = pa.table(session.sql(
            "SELECT CASE WHEN flag = 1 THEN d + INTERVAL '1 month' ELSE DATE '2024-01-01' END AS dm,"
            " CASE WHEN flag = 1 THEN ts_min - INTERVAL '1 month' ELSE TIMESTAMP '1970-01-01 00:00:00' END AS tn"
            " FROM extreme ORDER BY flag"
        ).collect())
        assert deferred["dm"].to_pylist() == [datetime.date(2024, 1, 1), datetime.date(1970, 2, 1)]
        assert deferred["tn"].to_pylist() == [datetime.datetime(1970, 1, 1), datetime.datetime(1969, 12, 1)]

        # ts - ts raises NotImplementedError cleanly (no INTERVAL column type yet).
        with pytest.raises(NotImplementedError, match="date_diff"):
            session.sql("SELECT ts2 - ts FROM t").collect()
        with pytest.raises(NotImplementedError, match="date_diff"):
            session.sql("SELECT ts - TIMESTAMP '2024-01-01 00:00:00' FROM t").collect()

        # Invalid units and types fail cleanly.
        with pytest.raises(ValueError):
            session.sql("SELECT date_diff('bogus', d, d2) FROM t").collect()
        with pytest.raises(ValueError):
            session.sql("SELECT date_diff('day', tm1, tm2) FROM t").collect()
        with pytest.raises(ValueError):
            session.sql("SELECT INTERVAL '1 month' - d FROM t").collect()

        # Python expression API.
        q = session.from_arrow(table.slice(0, 4))
        py_out = pa.table(q.select(
            qe.col("d").date_add_interval("month", 1).alias("m1"),
            qe.col("d").date_add_interval("minute", 90).alias("dmin"),
            qe.col("ts").date_add_interval("minute", 90).alias("tmin"),
            qe.col("d2").date_diff("month", qe.col("d")).alias("dm"),
            qe.col("ts2").date_diff("minute", qe.col("ts")).alias("dmin2"),
        ).collect())
        assert py_out["m1"].to_pylist() == [
            datetime.date(2024, 2, 29), datetime.date(2023, 2, 28),
            datetime.date(2024, 3, 29), datetime.date(2024, 4, 30),
        ]
        assert py_out["dmin"].type == pa.timestamp("us")
        assert py_out["dmin"].to_pylist()[0] == datetime.datetime(2024, 1, 31, 1, 30)
        assert py_out["tmin"].to_pylist()[0] == datetime.datetime(2024, 1, 31, 14, 0, 45, 123456)
        assert py_out["dm"].to_pylist() == [1, 13, 12, 0]
        assert py_out["dmin2"].to_pylist() == [690, 534390, -1, 1440]
