"""Dates and times, against DuckDB: casts and comparisons, the current time, parts and truncation, intervals and date_diff. times.py has times beside constants
and buckets, and functions.py other functions of dates. tests/python/test_sql_dates.py has time zones with a name, parameters and the Python API."""
import datetime as dt

import pyarrow as pa

ONE = "CREATE TABLE one AS SELECT 1::BIGINT AS nr"  # For constants, which take another way than columns.
DAY = 86_400
UTC = pa.timestamp("us", tz="UTC")


def table(**columns):
    return pa.table({name: pa.array(values, kind) for name, (kind, values) in columns.items()})


def at(text):
    return None if text is None else dt.datetime.fromisoformat(text)


def zoned(text):
    return None if text is None else dt.datetime.fromisoformat(text).replace(tzinfo=dt.timezone.utc)


def days(*texts):
    return pa.date32(), [text and dt.date.fromisoformat(text) for text in texts]


def times(unit, *texts):
    return pa.timestamp(unit), [at(text) for text in texts]


def refuse(file, errors):
    for (kind, message), statements in errors.items():
        file.refused(kind, message, *statements, form="SELECT {}")


def answers(file, source, *rows):
    """Expressions that DuckDB computes otherwise: each with its type and its values."""
    file.answer(f"SELECT nr, {', '.join(f'{sql} AS x{k}' for k, (sql, *_) in enumerate(rows))} FROM {source} ORDER BY nr", [("nr", "int64"), *((f"x{k}", kind) for k, (_, kind, *_) in enumerate(rows))],
                [[str(nr), *("NULL" if value is None else str(value).lower() if isinstance(value, bool) else str(value) for value in values)] for nr, values in enumerate(zip(*(values for _, _, *values in rows)))])


def casts(file):
    file.statement(ONE)
    file.arrow("t", table(
        d=days("2024-03-01", "1970-01-01", "1969-12-31", "1999-12-31", "2000-02-29", None),
        ts=times("us", "2024-03-01", "1970-01-01 12:34:56.789", "1969-12-31 23:59:59.999999", "1999-12-31 00:00:00.000001", "2000-02-28 23:59:59.999999", None),
        ts_s=times("s", "2024-03-01 12:34:56", "1970-01-01", "1969-12-31 23:59:59", "2000-01-01", "2000-02-29", None),
        ts_ms=times("ms", "2024-03-01 12:34:56.780", "1970-01-01 00:00:00.100", "1969-12-31 23:59:59.999", "1999-12-31", "2000-02-29 00:00:00.500", None),
        ts_ns=(pa.timestamp("ns"), [1709296496789000001, 0, -1000, 946684799999999000, 951782400000000000, None]),
        ts_tz=(UTC, [zoned(text) for text in ("2024-03-01", "1970-01-01 12:34:56.789", "1969-12-31 23:59:59.999999", "1999-12-31", "2000-02-29 01:02:03", None)]),
        tm=(pa.time64("us"), [0, 3661500000, 86399999999, 32701000000, 45296000001, None]),
        s_date=(pa.string(), ["2024-03-01", " 1970-01-01 ", "1969-12-31", "2024-3-1", "2024-03-01 12:34:56", None]),
        s_ts=(pa.string(), ["2024-03-01 12:34:56.789", "2024-03-01T12:34:56", "2024-03-01", "1969-12-31 23:59:59.999999", " 2024-03-01 09:05 ", None]),
        s_tz=(pa.string(), ["2024-03-01 12:34:56+02:00", "2024-03-01 12:34:56Z", "2024-03-01 00:00:00-05:30", "1970-01-01 00:00:00+00", "2024-03-01 12:34:56.123456+00", None]),
        s_time=(pa.string(), ["00:00:00", "01:01:01.5", "23:59:59.999999", "09:05", " 12:34:56.000001 ", None])))
    of_columns = [f"CAST({name} AS DATE)" for name in ("ts", "ts_s", "ts_ms", "ts_ns", "ts_tz", "s_date")] + [f"CAST(d AS {kind})" for kind in ("TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMPTZ")]
    of_columns += [f"CAST({name} AS VARCHAR)" for name in ("d", "ts", "ts_s", "ts_ms", "ts_ns", "ts_tz", "tm")] + ["CAST(ts AS TIME)", "CAST(s_ts AS TIMESTAMP)", "CAST(s_tz AS TIMESTAMPTZ)", "CAST(s_tz AS TIMESTAMP)", "CAST(s_time AS TIME)"]
    of_columns += [f"d {operator} {name}" for operator in (">", ">=", "<", "<=", "=", "<>", "IS DISTINCT FROM") for name in ("ts", "ts_s", "ts_ms", "ts_ns", "ts_tz")] + ["ts > d", "ts = d"]
    of_columns += ["d BETWEEN TIMESTAMP '1970-01-01 00:00:00' AND TIMESTAMP '2000-02-29 00:00:00'", "d IN (TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '1970-01-01 12:00:00', NULL)", "d > TIMESTAMP '1999-12-31 00:00:00'",
                   "COALESCE(d, ts)", "CASE WHEN nr % 2 = 0 THEN d ELSE ts END", "NULLIF(ts, d)"]
    file.compare("t", of_columns)
    file.compare("(SELECT * FROM t WHERE false) e", of_columns, rows="")
    for sql in ("SELECT nr FROM t WHERE d >= ts ORDER BY nr", "SELECT nr FROM t WHERE d > TIMESTAMP '1999-12-31 00:00:00' ORDER BY nr", "SELECT d AS v FROM t UNION ALL SELECT ts AS v FROM t ORDER BY v NULLS LAST",
                "SELECT a.nr FROM t a JOIN t b ON a.d = b.ts ORDER BY a.nr"):
        file.query(sql)
    file.compare("one", ["CAST(DATE '0001-01-01' AS VARCHAR)", "CAST(DATE '9999-12-31' AS VARCHAR)", "CAST(DATE '9999-12-31' + 1 AS VARCHAR)", "CAST(DATE '0001-01-01' - 1 AS VARCHAR)", "CAST(DATE '0001-01-01' - 367 AS VARCHAR)",
                         "CAST(TIMESTAMP '0000-01-01 12:34:56' AS VARCHAR)", "CAST(TIMESTAMP '2024-03-01 12:34:56.100000' AS VARCHAR)", "CAST(TIMESTAMP '2024-03-01 12:34:56.000000' AS VARCHAR)",
                         "CAST(CAST('0001-12-31 (BC)' AS DATE) AS VARCHAR)",
                         # The offset in a text counts for a type with a time zone.
                         *(f"CAST('2024-03-01 12:00:00+02' AS {kind}){interval}" for kind in ("TIMESTAMP", "TIMESTAMP_S", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE") for interval in ("", " + INTERVAL '0' SECOND", " + INTERVAL 1 HOUR") if kind != "TIMESTAMP_S")], rows="")
    file.query("SELECT CAST('2024-03-01 12:00:00+02' AS TIMESTAMP(0)) + INTERVAL 1 HOUR AS v", ["v timestamp(s)"], [("2024-03-01 13:00:00",)])
    # The nanosecond before midnight belongs to the day before. DuckDB rounds it to a microsecond first.
    file.arrow("late", table(ns=(pa.timestamp("ns"), [-1, 946684799999999999])))
    answers(file, "late", ("CAST(ns AS DATE)", "date32", "1969-12-31", "1999-12-31"), ("CAST(ns AS TIME)", "time64(us)", *["23:59:59.999999"] * 2), ("CAST(ns AS VARCHAR)", "utf8", "1969-12-31 23:59:59.999999999", "1999-12-31 23:59:59.999999999"))
    # Types that DuckDB does not have.
    file.statement("""CREATE TABLE own AS SELECT nr, ts, t0::TIME(0) AS t0, t3::TIME(3) AS t3, t9::TIME(9) AS t9, clock::LARGE_VARCHAR AS clock, stamp::LARGE_VARCHAR AS stamp, day::DATE64 AS d64 FROM (VALUES
  (0, TIMESTAMP '1970-01-01', '00:00:00', '00:00:00', '00:00:00', '00:00:00', '1970-01-01 00:00:00', '1970-01-01'),
  (1, TIMESTAMP '1970-01-01 01:01:01.5', '01:01:01', '01:01:01.5', '01:01:01.000000001', '01:01:01.5', '2024-03-01 01:02:03.456', '1969-12-31'),
  (2, TIMESTAMP '1969-12-31 23:59:59.999999', '23:59:59', '23:59:59.999', '23:59:59.999999999', '2024-03-01 23:59:59.999999', '2024-03-01 1:2:3', '2000-02-29'),
  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL)) v(nr, ts, t0, t3, t9, clock, stamp, day)""", duckdb=False)
    answers(file, "own",
            ("CAST(ts AS TIME(0))", "time32(s)", "00:00:00", "01:01:01", "23:59:59", None), ("CAST(ts AS TIME(3))", "time32(ms)", "00:00:00", "01:01:01.5", "23:59:59.999", None),
            ("CAST(t0 AS VARCHAR)", "utf8", "00:00:00", "01:01:01", "23:59:59", None), ("CAST(t3 AS VARCHAR)", "utf8", "00:00:00", "01:01:01.5", "23:59:59.999", None),
            ("CAST(t9 AS VARCHAR)", "utf8", "00:00:00", "01:01:01.000000001", "23:59:59.999999999", None), ("CAST(CAST(ts AS VARCHAR) AS TIME)", "time64(us)", "00:00:00", "01:01:01.5", "23:59:59.999999", None),
            ("CAST(clock AS TIME(0))", "time32(s)", "00:00:00", "01:01:01", "23:59:59", None), ("CAST(clock AS TIME(3))", "time32(ms)", "00:00:00", "01:01:01.5", "23:59:59.999", None),
            ("CAST(clock AS TIME(9))", "time64(ns)", "00:00:00", "01:01:01.5", "23:59:59.999999", None), ("CAST(stamp AS TIMESTAMP(0))", "timestamp(s)", "1970-01-01 00:00:00", "2024-03-01 01:02:03", "2024-03-01 01:02:03", None),
            ("CAST(stamp AS TIMESTAMP(3))", "timestamp(ms)", "1970-01-01 00:00:00", "2024-03-01 01:02:03.456", "2024-03-01 01:02:03", None),
            ("CAST(stamp AS TIMESTAMP(9))", "timestamp(ns)", "1970-01-01 00:00:00", "2024-03-01 01:02:03.456", "2024-03-01 01:02:03", None))
    answers(file, "own", *((f"CAST(d64 AS {kind})", name, "1970-01-01", "1969-12-31", "2000-02-29", None) for kind, name in (("VARCHAR", "utf8"), ("LARGE_VARCHAR", "large_utf8"), ("DATE", "date32"))),
            *((f"CAST(stamp AS {kind})", name, "1970-01-01", "2024-03-01", "2024-03-01", None) for kind, name in (("DATE", "date32"), ("DATE64", "date64"))),
            ("d64 > CAST('1969-12-31 12:00:00' AS TIMESTAMP(0))", "boolean", True, False, True, None))
    # What does not fit, and what is no date or time. An offset or more text is not left out.
    file.statement("CREATE TABLE far AS SELECT DATE '0001-01-01' AS d, DATE '1970-01-01' + 2147483647 AS last, CAST(4611686018427387904 AS TIMESTAMP(0)) AS s", duckdb=False)
    file.table("bad", {"s": "VARCHAR"}, [("2024-03-01",), ("no date",)])
    refuse(file, {("Invalid", "a value does not fit timestamp(ns)"): ["CAST(d AS TIMESTAMP(9)) FROM far"], ("Invalid", "a value does not fit timestamp(us)"): ["CAST(last AS TIMESTAMP) FROM far"],
                  ("Invalid", "a value does not fit date32"): ["CAST(s AS DATE) FROM far"], ("Type", "incompatible SQL types: date32 and utf8"): ["d > s_date FROM t", "COALESCE(d, s_date) FROM t"],
                  ("Type", "a value of type timestamp(us) cannot be added to one of type timestamp(us)"): ["d + ts FROM t"]})
    for text in ("2023-02-29", "no date", "", "2024-03-01 garbage", "2024-03-01 25:00:00", "0000-01-01 (BC)"):
        for kind, name in {"DATE": "date32", "TIMESTAMP": "timestamp(us)", "TIME": "time64(us)"}.items():
            file.refused("Invalid", f"invalid cast: a string cannot be converted to {name}", f"SELECT CAST(s AS {kind}) FROM (SELECT '{text}' || left(s, 0) AS s FROM bad) q")
    # Unless nobody reads it.
    file.query("SELECT s, CASE WHEN s < 'a' THEN CAST(s AS DATE) ELSE DATE '1970-01-01' END AS a, CASE WHEN s > 'a' THEN DATE '1970-01-01' ELSE CASE WHEN s < 'a' THEN DATE '2024-03-01' "
               "ELSE CAST(CAST(DATE '2024-01-01' AS VARCHAR) || 'y' AS DATE) END END AS b FROM bad ORDER BY s", ["s utf8", "a date32", "b date32"], [("2024-03-01", "2024-03-01", "2024-03-01"), ("no date", "1970-01-01", "1970-01-01")])
    file.query("SELECT CAST(s AS DATE) AS a FROM bad WHERE s < 'a'", ["a date32"], [("2024-03-01",)])


def now(file):
    """The current time, which is the same one in a whole statement. The answers do not depend on it."""
    file.query("SELECT typeof(current_date) AS a, typeof(today()) AS b, typeof(current_date()) AS c, typeof(current_timestamp) AS d, typeof(now()) AS e, current_date = today() AS f, current_date = current_date() AS g, "
               "current_timestamp = now() AS h, current_date = CAST(now() AS DATE) AS i, now() > TIMESTAMPTZ '2026-01-01 00:00:00+00' AS j")
    # Other names, and the time without a zone. A session is always in UTC here, while DuckDB takes the zone of the computer.
    file.query("SELECT typeof(localtimestamp) AS a, typeof(current_localtimestamp()) AS b, typeof(get_current_timestamp()) AS c, typeof(transaction_timestamp()) AS d, localtimestamp = current_localtimestamp() AS e, "
               "now() = get_current_timestamp() AND now() = transaction_timestamp() AS f")
    file.query("SELECT localtimestamp = now() AT TIME ZONE 'UTC' AS a, localtimestamp::DATE = current_date AS b, count(DISTINCT localtimestamp) AS n, localtimestamp - INTERVAL 1 DAY < LOCALTIMESTAMP AS c FROM range(3)", ["a boolean", "b boolean", "n int64", "c boolean"], [("true", "true", 1, "true")])
    file.query("SELECT r.range AS n FROM range(3) r WHERE localtimestamp > TIMESTAMP '2026-01-01' AND EXISTS (SELECT 1 FROM range(2) s WHERE s.range = r.range AND localtimestamp IS NOT NULL) GROUP BY r.range, localtimestamp HAVING localtimestamp IS NOT NULL ORDER BY n")
    file.query("SELECT localtimestamp FROM (SELECT 5::BIGINT AS localtimestamp) s")
    file.statement("CREATE TABLE nums AS SELECT k FROM range(1, 7) t(k)")
    file.statement("CREATE VIEW v_now AS SELECT now() AS ts, current_date AS d")
    file.query("WITH c AS (SELECT now() AS ts, current_date AS d) SELECT count(DISTINCT now()) AS a, count(DISTINCT current_date) AS b, count(*) FILTER (WHERE now() = current_timestamp) AS c, count(*) FILTER (WHERE now() = c.ts) AS d, "
               "count(*) FILTER (WHERE now() = v_now.ts) AS e, count(*) FILTER (WHERE current_date = v_now.d) AS f, count(*) FILTER (WHERE year(now()) = year(current_date) AND month(now()) = month(current_date) AND day(now()) = day(current_date)) AS g "
               "FROM nums CROSS JOIN c CROSS JOIN v_now")
    file.query("SELECT now() = (SELECT now()) AS a, (SELECT count(DISTINCT ts) FROM (SELECT now() AS ts UNION ALL SELECT current_timestamp AS ts) u) AS b")
    # A month later is the same day or the last one of its month.
    file.query("SELECT (current_date + INTERVAL '1' MONTH)::DATE = (CAST(current_date AS VARCHAR)::DATE + INTERVAL '1' MONTH)::DATE AS a, (INTERVAL '1' YEAR + today())::DATE = (CAST(today() AS VARCHAR)::DATE + INTERVAL '1' YEAR)::DATE AS b, "
               "date_diff('day', today(), current_date + 7) AS c, (now() + INTERVAL '1' HOUR) - INTERVAL '1' HOUR = current_timestamp AS d, count(*) AS n FROM nums")
    file.query("SELECT current_date AS d, now() AS ts FROM nums WHERE false")
    # A column or an alias of that name comes first, but a quoted name is never the function.
    file.statement("CREATE TABLE shadow AS SELECT 42::BIGINT AS \"current_date\", 99::BIGINT AS \"current_timestamp\"")
    file.statement("CREATE TABLE o AS SELECT a::BIGINT AS a FROM (VALUES (3), (1), (2)) v(a)")
    for sql in ("SELECT current_date, current_timestamp FROM shadow", "SELECT current_date + 1 AS v FROM shadow", "SELECT current_date FROM shadow WHERE current_date = 42", "SELECT current_date FROM (SELECT CAST(5 AS BIGINT) AS current_date) sub",
                "SELECT a AS current_date FROM o ORDER BY current_date", "SELECT a % 2 AS current_date, count(*) AS c FROM o GROUP BY current_date ORDER BY current_date",
                "SELECT a + 1 AS v FROM o GROUP BY \"a\" + 1 ORDER BY 1", "SELECT DISTINCT a + 1 AS v FROM o ORDER BY \"a\" + 1"):
        file.query(sql)
    # In statements that change a table.
    file.statement("CREATE TABLE log (id INTEGER, d DATE, ts TIMESTAMPTZ)")
    file.statement("INSERT INTO log VALUES (1, current_date, now()), (2, today(), current_timestamp)")
    file.query("SELECT count(DISTINCT ts) AS n FROM log")
    file.statement("UPDATE log SET d = current_date, ts = now() WHERE id = 2")
    file.statement("DELETE FROM log WHERE d > current_date", 0)
    file.query("SELECT id, d = CAST(ts AS DATE) AS a, ts <= now() AS b, ts >= (SELECT ts FROM log WHERE id = 1) AS c FROM log ORDER BY id")
    file.statement("CREATE TABLE snap AS SELECT current_date AS d, now() AS ts FROM nums")
    file.query("SELECT count(DISTINCT ts) AS n, count(*) AS c FROM snap")
    refuse(file, {("Invalid", "unknown column: current_date"): ['"current_date" FROM o'], ("Invalid", "now takes no arguments"): ["now(1)"], ("Invalid", "today takes no arguments"): ["today(1)"],
                  ("Invalid", "current_date takes no arguments"): ["current_date(1)"], ("NotImplemented", "unknown SQL function: current_timestamp"): ["current_timestamp()"],
                  ("Invalid", "transaction_timestamp takes no arguments"): ["transaction_timestamp(1)"], ("Invalid", "current_localtimestamp takes no arguments"): ["current_localtimestamp(1)"], ("Invalid", "unknown column: localtimestamp"): ['"localtimestamp" FROM o']})


PARTS = ["dow", "isodow", "doy", "week", "quarter", "isoyear", "yearweek", "epoch"]


def parts(file):
    """extract, date_part and their short names, and date_trunc."""
    file.statement(ONE)
    file.arrow("t", table(
        # The first and the last week of a year can belong to the year beside it, and 1969 is before the first second.
        d=days("2024-01-01", "2024-01-07", "2024-02-29", "2024-12-31", "2023-01-01", "2020-12-31", "1970-01-01", "1969-12-31", None),
        ts=times("us", "2024-01-01", "2024-01-07 12:30:45.5", "2024-02-29 23:59:59.999999", "2024-12-31 06:00:00", "2023-01-01", "2020-12-31 12:00:00", "1970-01-01", "1969-12-31 23:59:59.5", None),
        ts_ms=times("ms", "2024-04-15 03:04:05.250", "2024-07-01", "2024-10-31 23:59:59.999", "1969-12-31 23:59:59.500", "2000-03-01", "1900-03-01", "1970-01-01", "2023-01-01", None),
        ts_tz=(UTC, [zoned(text) for text in ("2024-01-07 12:30:45.5", "2024-12-31 06:00:00", "1969-12-31 23:59:59.5", *[None] * 6)]),
        ts_ns=(pa.timestamp("ns"), [0, 1709251199_999_999_000, -1000, 951782400000000000, *[None] * 5]), tm=(pa.time64("us"), [0, 3723500000, 86399999999, *[None] * 6])))
    of_columns = [f"{call.format(part, column)}" for column in ("d", "ts", "ts_ms", "ts_tz", "ts_ns") for part in PARTS for call in ("extract({} FROM {})", "date_part('{}', {})")]
    of_columns += [f"{function}({column})" for column in ("d", "ts") for function in ("dayofweek", "isodow", "dayofyear", "week", "quarter", "isoyear", "yearweek", "epoch", "weekday", "weekofyear")]
    of_columns += [f"{function}({column})" for function in ("epoch_us", "epoch_ns") for column in ("d", "ts", "ts_ms", "ts_tz", "ts_ns", "tm", "ts - TIMESTAMP '2000-01-01'")]
    # A date at a time of the day, in both orders.
    of_columns += ["d + tm", "tm + d", "d + TIME '23:59:59.999999'", "TIME '00:00:01' + d", "DATE '1969-12-31' + tm", "d + NULL::TIME", "NULL::DATE + tm", "(d + tm)::DATE = d"]
    of_columns += [call.format(part) for part in ("weeks", "quarters", "weekday", "weekofyear") for call in ("extract({} FROM d)", "date_part('{}', d)")] + ["extract(epoch FROM tm)", "epoch(tm)"]
    of_columns += [f"date_trunc('{unit}', {column})" for unit in ("week", "quarter") for column in ("ts", "ts_tz")]
    file.compare("t", of_columns)
    file.compare("(SELECT * FROM t WHERE false) e", of_columns, rows="")
    # A date stays a date here, and a time keeps its unit.
    file.compare("t", [f"date_trunc('{unit}', {column})::TIMESTAMP" for unit in ("week", "weeks", "quarter", "quarters") for column in ("d", "ts_ms", "ts_ns")])
    file.query("SELECT typeof(date_trunc('week', d)) AS a, typeof(date_trunc('quarter', d)) AS b, typeof(date_trunc('week', ts_ms)) AS c, typeof(date_trunc('quarter', ts_ns)) AS d FROM t LIMIT 1",
               [f"{name} utf8" for name in "abcd"], [("DATE", "DATE", "TIMESTAMP_MS", "TIMESTAMP_NS")])
    file.compare("one", ["extract(week FROM DATE '0001-01-01')", "extract(dow FROM DATE '0001-01-01')", "dayofweek(CAST(NULL AS DATE))", "extract(epoch FROM CAST(NULL AS TIMESTAMP))"], rows="")
    # Before the year 1 the weeks count backwards, as years do.
    file.compare("one", [f"{function}(DATE '0001-01-01' {shift})" for function in ("isoyear", "yearweek") for shift in ("", "- 1", "+ 6", "- 200", "- 367", "- 800", "- 1100000", "+ 3652058", "+ 3652500")] + ["epoch_us(DATE '0001-01-01')", "epoch_us(DATE '9999-12-31')"], rows="")
    file.query("SELECT isoyear(NULL) AS a, yearweek(NULL) AS b, epoch_us(NULL) AS c, epoch_ns(NULL) AS d", [f"{name} int64" for name in "abcd"], [(None, None, None, None)])
    file.query("SELECT isoyear('2021-01-01') AS a, yearweek('2021-01-01') AS b, epoch_us('1970-01-02') AS c, epoch_ns('1970-01-01 00:00:00.000000001') AS d", ["a int64", "b int64", "c int64", "d int64"], [(2020, 202053, 86400000000, 1)])
    file.query("SELECT extract(dow FROM NULL) AS a, extract(epoch FROM NULL) AS b, date_trunc('hour', NULL) AS c", ["a int64", "b float64", "c timestamp(us)"], [(None, None, None)])
    file.query("SELECT nr FROM t WHERE epoch(DATE '1970-01-02') = 86400.0 AND nr = 1")
    # Two ways to write one key. DuckDB wants the same one twice.
    for one, other in (("year(d)", "EXTRACT(year FROM d)"), ("EXTRACT(year FROM d)", "year(d)"), ("week(d)", "EXTRACT(week FROM d)"), ("EXTRACT(dow FROM d)", "dayofweek(d)")):
        file.query(f"SELECT {one} AS k FROM t GROUP BY {other} ORDER BY k NULLS LAST", duckdb=f"SELECT {one} AS k FROM t GROUP BY {one} ORDER BY k NULLS LAST")
    # Types that DuckDB does not have. The last nanosecond of a day still belongs to it.
    file.statement("""CREATE TABLE own AS SELECT nr, d::DATE64 AS d64, t0::TIME(0) AS t0, t3::TIME(3) AS t3, t9::TIME(9) AS t9, ns::TIMESTAMP(9) AS ns FROM (VALUES
  (0, '1970-01-01', '00:00:00', '00:00:00', '00:00:00', '1970-01-01 00:00:00'), (1, '1969-12-31', '01:02:03', '01:02:03.5', '00:00:00.000000001', '1970-01-01 00:00:00.000000001'),
  (2, '2024-01-01', NULL, NULL, '01:02:03.5', '2024-02-29 23:59:59.999999999'), (3, NULL, NULL, NULL, NULL, NULL)) v(nr, d, t0, t3, t9, ns)""", duckdb=False)
    answers(file, "own", ("dayofweek(d64)", "int64", 4, 3, 1, None), ("week(d64)", "int64", 1, 1, 1, None), ("quarter(d64)", "int64", 1, 4, 1, None), ("epoch(d64)", "float64", 0.0, -86400.0, 1704067200.0, None),
            ("date_trunc('week', d64)", "date64", "1969-12-29", "1969-12-29", "2024-01-01", None), ("date_trunc('quarter', d64)", "date64", "1970-01-01", "1969-10-01", "2024-01-01", None),
            ("epoch(t0)", "float64", 0.0, 3723.0, None, None), ("epoch(t3)", "float64", 0.0, 3723.5, None, None), ("epoch(t9)", "float64", 0.0, 1e-9, 3723.5, None), ("dayofweek(ns)", "int64", 4, 4, 4, None),
            ("isoyear(d64)", "int64", 1970, 1970, 2024, None), ("yearweek(d64)", "int64", 197001, 197001, 202401, None), ("epoch_us(d64)", "int64", 0, -86400000000, 1704067200000000, None), ("epoch_ns(t0)", "int64", 0, 3723000000000, None, None),
            ("epoch_us(t3)", "int64", 0, 3723500000, None, None), ("epoch_us(t9)", "int64", 0, 0, 3723500000, None), ("epoch_ns(t9)", "int64", 0, 1, 3723500000000, None), ("epoch_us(ns)", "int64", 0, 0, 1709251199999999, None),
            ("epoch_ns(ns)", "int64", 0, 1, 1709251199999999999, None), ("d64::DATE + t3", "timestamp(us)", "1970-01-01 00:00:00", "1969-12-31 01:02:03.5", None, None),
            ("d64 + t9", "timestamp(ns)", "1970-01-01 00:00:00", "1969-12-31 00:00:00.000000001", "2024-01-01 01:02:03.5", None))
    # The first week and quarter begin before the first value of the type.
    file.statement("CREATE TABLE first AS SELECT nr, DATE '1970-01-01' + n AS d, ns::TIMESTAMP(9) AS ns FROM (VALUES (0, -2147483648, '1677-09-21 00:12:43.145224192'), (1, 0, '1970-01-01'), (2, 18630, '2021-01-03')) v(nr, n, ns)", duckdb=False)
    # A row beside such a value takes another way. 3 January 2021 is a Sunday, in the last week of 2020.
    answers(file, "first", ("CASE WHEN nr > 0 THEN date_trunc('week', d) ELSE DATE '2024-01-01' END", "date32", "2024-01-01", "1969-12-29", "2020-12-28"), ("CASE WHEN nr > 0 THEN week(d) END", "int64", None, 1, 53),
            *((f"{function}({column})", "int64", *values) for function, column, values in (("week", "d", (26, 1, 53)), ("isodow", "d", (2, 4, 7)), ("quarter", "d", (2, 1, 1)), ("dayofyear", "d", (174, 1, 3)),
                                                                                         ("week", "ns", (38, 1, 53)), ("isodow", "ns", (2, 4, 7)), ("dayofyear", "ns", (264, 1, 3)))))
    refuse(file, {("Invalid", "expression overflow"): [f"date_trunc('{unit}', {column}) FROM first" for unit in ("week", "quarter") for column in ("d", "ns")],
                  **{("Invalid", f"unsupported DATE_PART/EXTRACT unit: {unit}"): [call] for unit, call in (("upper", "extract(upper FROM 'abc')"), ("length", "date_part('length', 'abcd')"), ("bogus", "extract(bogus FROM DATE '2024-01-01')"))},
                  ("Type", "isoyear requires a DATE or TIMESTAMP"): ["isoyear(nr) FROM t", "isoyear(tm) FROM t"], ("Type", "yearweek requires a DATE or TIMESTAMP"): ["yearweek(nr) FROM t"], ("Type", "epoch_us requires a DATE or TIMESTAMP"): ["epoch_us(nr) FROM t"],
                  ("Invalid", "a value does not fit timestamp(ns)"): ["epoch_ns(d + 365000) FROM t", "epoch_ns(TIMESTAMP '1600-01-01')"], ("Type", "cannot be subtracted from one of type date32"): ["d - tm FROM t"], ("Type", "incompatible SQL types: timestamp(us) and time64(us)"): ["ts + tm FROM t"],
                  ("Type", "day_of_week requires Date32, Date64 or Timestamp"): ["dayofweek(nr) FROM t"], ("Type", "epoch requires Date32, Date64, Timestamp or Time"): ["epoch(nr) FROM t"]})


UNITS = ["year", "quarter", "month", "week", "day", "hour", "minute", "second", "millisecond", "microsecond"]


def intervals(file):
    """A time and an interval, and date_diff."""
    file.statement(ONE)
    file.arrow("t", table(
        # The last days of months, a leap day, and days beside 1970.
        d=days("2024-01-31", "2023-01-31", "2024-02-29", "2024-03-31", "1969-12-31", "1970-01-01", None), d2=days("2024-02-01", "2024-02-07", "2025-02-28", "2024-03-24", "1970-01-07", "1969-12-25", None),
        ts=times("us", "2024-01-31 12:30:45.123456", "2023-01-31 23:15:00.5", "2024-02-29 00:00:00.999999", "2024-03-31 10:00:00", "1969-12-31 23:59:59.5", "1970-01-01 00:00:00.5", None),
        ts2=times("us", "2024-02-01", "2024-02-07 01:45:30.75", "2024-02-28 23:59:59", "2024-04-01 10:00:00", "1970-01-01 00:00:00.5", "1969-12-31 23:59:59.5", None),
        ts_tz=(UTC, [zoned(text) for text in ("2024-01-31 12:30:00", "1969-12-31 23:00:00", *[None] * 5)]),
        tm1=(pa.time64("us"), [0, 3600000000, 86399999999, *[None] * 4]), tm2=(pa.time64("us"), [5400500000, 1800000000, 0, *[None] * 4])))
    of_columns = [f"ts {sign} INTERVAL {interval}" for sign in "+-" for interval in ("'1 month'", "1 YEAR", "'1 quarter'", "90 MINUTE", "'90 minutes'", "'1 day'", "'2 weeks'", "'500 millisecond'", "'250 microsecond'")]
    of_columns += ["d2 - d", "INTERVAL '1 month' + ts", "INTERVAL 90 MINUTE + ts", "ts_tz + INTERVAL '1 month'", "ts_tz + INTERVAL 90 MINUTE",
                   # Hours make a time of a date.
                   "d + INTERVAL 90 MINUTE", "d - INTERVAL '30 seconds'", "INTERVAL '2 hours' + d", "DATE '2024-01-31' + INTERVAL 90 MINUTE"]
    of_columns += [f"date_diff('{unit}', {pair})" for unit in UNITS for pair in ("d, d2", "ts, ts2", "d, ts2", "ts, d2")] + [f"datediff('{unit}s', ts, ts2)" for unit in UNITS] + [f"date_diff('{unit}', tm1, tm2)" for unit in UNITS[5:]]
    of_columns += ["date_diff('month', ts_tz, TIMESTAMP WITH TIME ZONE '2024-06-01 00:00:00+00')", "date_diff('hour', tm1, NULL)", "date_diff('hour', NULL, tm1)"]
    file.compare("t", of_columns)
    file.compare("(SELECT * FROM t WHERE false) e", of_columns, rows="")
    # A date stays a date with days and more, where DuckDB makes a time of it.
    of_dates = [f"(d {sign} INTERVAL {interval})" for sign in "+-" for interval in ("'1 month'", "1 YEAR", "'1 quarter'", "'1 week'", "3 DAYS")] + ["(INTERVAL ' 1 month ' + d)", "(DATE '2024-01-31' + INTERVAL '1 month')", "(DATE '2024-01-31' + INTERVAL '1 quarter')"]
    file.compare("t", [f"{sql}::TIMESTAMP" for sql in of_dates])
    file.query("SELECT " + ", ".join(f"typeof({sql}) AS x{k}" for k, sql in enumerate(of_dates)) + " FROM t LIMIT 1", [f"x{k} utf8" for k in range(len(of_dates))], [["DATE"] * len(of_dates)])
    file.compare("one", [f"TIMESTAMP '2024-01-31 12:00:00' + INTERVAL '{interval}'" for interval in (" 1 month ", "1 quarter", "500 milliseconds", "250 microseconds")] + [
        "date_diff('hour', TIMESTAMPTZ '2024-01-01 00:00:00+00:00', '2024-01-01 02:00:00+02:00')", "date_diff('hour', '2024-01-01 02:00:00+02:00', TIMESTAMPTZ '2024-01-01 00:00:00+00:00')",
        "date_diff('hour', TIMESTAMP '2024-01-01 00:00:00', '2024-01-01 02:00:00+02:00')"], rows="")
    # A text beside a date keeps its time here.
    file.query("SELECT nr, date_diff('hour', d, '2024-01-31 10:00:00') AS h FROM t ORDER BY nr", duckdb="SELECT nr, date_diff('hour', d, TIMESTAMP '2024-01-31 10:00:00') AS h FROM t ORDER BY nr")
    # An interval that is finer than the time gives it a finer unit, and nanoseconds go down to the unit.
    file.statement("""CREATE TABLE own AS SELECT nr, s::TIMESTAMP(0) AS s, ms::TIMESTAMP(3) AS ms, ns::TIMESTAMP(9) AS ns, ns2::TIMESTAMP(9) AS ns2, d::DATE64 AS d, d2::DATE64 AS d2, t0::TIME(0) AS t0, t3::TIME(3) AS t3 FROM (VALUES
  (0, '1970-01-01', '1970-01-01', '2024-01-31 00:00:00.000000123', '2024-01-31 00:00:00.0000015', '2024-01-31', '2024-02-29', '00:00:00', '00:00:01.5'),
  (1, '2024-01-31', '2024-01-31 00:00:00.5', '1969-12-31 23:59:59.999999999', '1970-01-01 00:00:00.000000001', '1969-12-31', '1970-01-01', '01:00:00', '01:30:00.5'),
  (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)) v(nr, s, ms, ns, ns2, d, d2, t0, t3)""", duckdb=False)
    answers(file, "own",
            ("s + INTERVAL '500 millisecond'", "timestamp(ms)", "1970-01-01 00:00:00.5", "2024-01-31 00:00:00.5", None), ("s + INTERVAL '250 microsecond'", "timestamp(us)", "1970-01-01 00:00:00.00025", "2024-01-31 00:00:00.00025", None),
            ("ms + INTERVAL '250 microsecond'", "timestamp(us)", "1970-01-01 00:00:00.00025", "2024-01-31 00:00:00.50025", None), ("ns + INTERVAL '1 month'", "timestamp(ns)", "2024-02-29 00:00:00.000000123", "1970-01-31 23:59:59.999999999", None),
            ("d + INTERVAL '1 month'", "date64", "2024-02-29", "1970-01-31", None), ("date_diff('millisecond', s, ms)", "int64", 0, 500, None), ("date_diff('month', d, d2)", "int64", 1, 1, None),
            ("date_diff('millisecond', t0, t3)", "int64", 1500, 1800500, None), ("date_diff('microsecond', ns, ns2)", "int64", 1, 1, None), ("date_diff('second', ns, ns2)", "int64", 0, 1, None))
    answers(file, "own", ("date_diff('millisecond', t0, '00:00:00.500')", "int64", 500, -3599500, None), ("date_diff('millisecond', '00:00:00.500', t0)", "int64", -500, 3599500, None),
            ("date_diff('microsecond', t0, '00:00:00.500001')", "int64", 500001, -3599499999, None), ("date_diff('microsecond', t3, '00:00:01.500500')", "int64", 500, -5398999500, None))
    for text, unit, interval, kind, value in [("2024-01-01 00:00:00.7", 0, "500 MILLISECOND", "ms", "2024-01-01 00:00:00.5"), ("2024-01-01 00:00:00.0007", 3, "500 MICROSECOND", "us", "2024-01-01 00:00:00.0005"),
                                              ("1969-12-31 23:59:59.7", 0, "1 MILLISECOND", "ms", "1969-12-31 23:59:59.001")]:
        file.query(f"SELECT CAST('{text}' AS TIMESTAMP({unit})) + INTERVAL {interval} AS a", [f"a timestamp({kind})"], [(value,)])
    file.statement("CREATE TABLE ends AS SELECT nr, DATE '1970-01-01' + n AS d, ns::TIMESTAMP(9) AS ns FROM (VALUES (0, 2147483647, '1677-09-21 00:12:43.145224192'), (1, 0, '1970-01-01'), (2, 30, '1970-03-31'), (3, 2147483606, '1677-10-31')) v(nr, n, ns)", duckdb=False)
    answers(file, "ends", ("CASE WHEN nr > 0 THEN d + INTERVAL '1 month' ELSE DATE '2024-01-01' END", "date32", "2024-01-01", "1970-02-01", "1970-02-28", "5881580-06-30"),
            ("CASE WHEN nr > 0 THEN ns - INTERVAL '1 month' ELSE TIMESTAMP '1970-01-01 00:00:00' END", "timestamp(ns)", "1970-01-01 00:00:00", "1969-12-01 00:00:00", "1970-02-28 00:00:00", "1677-09-30 00:00:00"),
            ("d - INTERVAL '2 months'", "date32", "5881580-05-11", "1969-11-01", "1969-11-30", "5881580-03-31"), ("ns + INTERVAL '11 months'", "timestamp(ns)", "1678-08-21 00:12:43.145224192", "1970-12-01 00:00:00", "1971-02-28 00:00:00", "1678-09-30 00:00:00"))
    refuse(file, {("Invalid", "expression overflow"): ["d + INTERVAL '1 month' FROM ends", "ns - INTERVAL '1 month' FROM ends"], ("Type", "date_diff requires compatible temporal operands"): ["date_diff('day', d, tm1) FROM t", "date_diff('day', tm1, d) FROM t"],
                  ("Invalid", "unsupported DATEDIFF unit: bogus"): ["date_diff('bogus', d, d2) FROM t"],
                  ("Invalid", "invalid time date_diff unit: day"): ["date_diff('day', tm1, tm2) FROM t"], ("Invalid", "an INTERVAL with months or years has no fixed length"): ["INTERVAL '1 month' - d FROM t"]})


FILES = {function.__name__: function for function in (casts, now, parts, intervals)}
