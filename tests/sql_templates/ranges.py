"""The table functions range and generate_series, whose rows come in order. tests/python/test_sql_range.py has parameters."""
import datetime
import functools

SETUP = "CREATE TABLE t AS SELECT * FROM (VALUES (1), (2), (3), (9)) AS v(k)"

SERIES = ["3", "-3", "0", "-1", "2, 5", "1, 10, 3", "1, 11, 3", "5, 1, -2", "1, 5, -1", "2, 1", "1 + 1, 2 * 4", "'3'", "NULL", "1, NULL", "1, 3, NULL", "1, NULL, 0",
          # The ends of the type.
          "9223372036854775806, 9223372036854775807", "-9223372036854775807, 9223372036854775807, 9223372036854775807", "9223372036854775800, 9223372036854775807, 3",
          "9223372036854775807, 9223372036854775800, -3", "-9223372036854775800, -9223372036854775807, -5"]
DATES = ["DATE '2024-02-27', DATE '2024-03-02', INTERVAL 1 DAY", "DATE '2024-03-02', DATE '2024-02-27', INTERVAL '-2 days'",
         "TIMESTAMP '2024-01-01 10:00', TIMESTAMP '2024-01-01 12:15', INTERVAL 45 MINUTE", "DATE '2024-01-01', TIMESTAMP '2024-01-02 12:00', '6 hours'",
         "DATE '2024-01-01', DATE '2024-01-10', INTERVAL '1 day 12 hours'", "DATE '2024-01-01', DATE '2024-02-01', INTERVAL 1 WEEK",
         # A step of months starts from the value before it, so the 31st does not come back.
         "DATE '2024-01-31', DATE '2024-06-30', INTERVAL 1 MONTH", "DATE '2024-01-31', DATE '2024-05-31', INTERVAL '1 month'",
         "DATE '2024-05-31', DATE '2024-01-01', INTERVAL '-1 month'", "DATE '2024-05-31', DATE '2024-01-31', -INTERVAL 1 MONTH",
         "DATE '2024-02-29', DATE '2029-02-28', INTERVAL 1 YEAR", "DATE '2023-10-31', DATE '2025-01-01', INTERVAL 1 QUARTER",
         "DATE '2023-01-29', DATE '2024-04-01', INTERVAL '1 month 1 day'", "TIMESTAMP '2024-01-30 23:00', DATE '2024-04-30', INTERVAL '1 month 24 hours'",
         "TIMESTAMP '2024-03-31 05:00', DATE '2023-10-01', INTERVAL '-1 month -1 day -2 hours'",
         # No rows.
         "DATE '2024-01-03', DATE '2024-01-01', INTERVAL 1 DAY", "DATE '2024-01-03', DATE '2024-01-01', INTERVAL 1 MONTH",
         "DATE '2024-01-01', DATE '2024-02-01', INTERVAL '-1 month'", "DATE '2024-01-01', NULL, INTERVAL 1 DAY", "NULL, DATE '2024-01-01', INTERVAL 1 DAY",
         "NULL, DATE '2024-01-01', '1 day'", "DATE '2024-01-01', DATE '2024-01-01', NULL",
         "DATE '2024-01-01', DATE '2024-01-01', coalesce(NULL, NULL)", "DATE '2024-01-01', NULL, INTERVAL 0 DAY",
         "TIMESTAMPTZ '2024-01-31 10:00+02', TIMESTAMPTZ '2024-04-30 10:00+00', INTERVAL 1 MONTH", "CAST('2024-01-01' AS TIMESTAMP(0)), CAST('2024-01-02' AS TIMESTAMP(0)), INTERVAL 7 HOUR",
         # Years before 1 and the last day that a timestamp can hold.
         "DATE '0001-03-01', DATE '0002-01-01 (BC)', INTERVAL '-1 month'", "TIMESTAMP '294246-12-10', TIMESTAMP '294247-01-10 04:00:54.775806', INTERVAL 1 MONTH",
         "TIMESTAMP '294247-01-09', TIMESTAMP '294247-01-10 04:00:54.775806', INTERVAL 1 DAY", "TIMESTAMP '290308-03-01 (BC)', TIMESTAMP '290308-01-01 (BC)', INTERVAL '-1 month'"]

QUERIES = [
    "SELECT count(*) AS c, min(n) AS a, max(n) AS b FROM generate_series(9223372036854475807, 9223372036854775807) n",
    # Names: an alias names the column too, and the name of the function still finds it.
    "SELECT * FROM range(2) r", "SELECT r AS a, range AS b, r.r AS c, r.range AS d FROM range(2) r", "SELECT range.range FROM range(2)",
    "SELECT r.* FROM range(2) r", "SELECT r.* FROM range(2) r WHERE r >= 0", "SELECT r.*, q.* FROM range(3) r JOIN range(2) q ON r.range = q.q",
    "SELECT * FROM (SELECT r.* FROM range(2) r) t",
    "SELECT * FROM range(2) r JOIN range(3) q USING (range) ORDER BY 1", "SELECT * FROM range(2) JOIN range(3) q USING (range) ORDER BY 1",
    "SELECT range, r, r.range AS x, q.* FROM range(2) r JOIN range(3) q USING (range) ORDER BY 1",
    "SELECT count(*) AS n FROM range(2) r JOIN range(3) q USING (range) JOIN range(1) p USING (range)",
    "SELECT * FROM range(3) t(x) WHERE t.x > 0", "SELECT generate_series FROM generate_series(1, 2) AS g",
    # With the rest of a query.
    "SELECT * FROM range(5) ORDER BY range DESC LIMIT 2", "SELECT * FROM range(1000000000000) LIMIT 3",
    "SELECT * FROM range(300000) LIMIT 2 OFFSET 262143", "SELECT * FROM range(3) a, range(2) b ORDER BY a, b",
    "SELECT k, r.range FROM t LEFT JOIN range(3) r ON t.k = r.range ORDER BY k", "SELECT * FROM range(3) r JOIN range(1, 5) q ON r.r = q.q ORDER BY r",
    "SELECT k FROM t WHERE k IN (SELECT range FROM range(3)) ORDER BY k", "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM range(3) r WHERE r = t.k) ORDER BY k",
    "SELECT r % 3 AS m, count(*) AS n FROM range(200000) r GROUP BY m ORDER BY m",
    "WITH a AS (SELECT * FROM range(4) i) SELECT x.i, y.i AS j FROM a x JOIN a y ON x.i = y.i + 1 ORDER BY 1",
    "SELECT count(*) AS n, sum(i) AS s, min(i) AS a, max(i) AS b FROM generate_series(1, 1000000) t(i) WHERE i % 7 = 3",
    "SELECT count(*) AS n FROM range(1000) a, range(1000) b", "SELECT 5 AS x FROM range(3)",
    # 359,988 months, which threads compute in parts. The sum depends on every one of them.
    "SELECT count(*) AS n, epoch_ms(min(d)) AS a, epoch_ms(max(d)) AS b, sum(epoch_ms(d) // 1000) AS s, sum(day(d)) AS days FROM generate_series(TIMESTAMP '0001-01-31 01:00', DATE '29999-12-31', INTERVAL '1 month') t(d)",
    # A calendar for a report.
    "SELECT d.d, count(t.k) AS n FROM generate_series(DATE '2024-01-01', DATE '2024-01-10', INTERVAL 1 DAY) d LEFT JOIN t ON DATE '2024-01-01' + CAST(t.k AS INTEGER) = d.d GROUP BY d.d ORDER BY d.d",
    # The time is another one here than when this file is read, but the answer is the same.
    "SELECT count(*) AS n, max(d) = CURRENT_DATE AS today FROM generate_series(CURRENT_DATE - 3, current_date, INTERVAL 1 DAY) t(d)",
    "SELECT count(*) AS n, max(d) = now() AS now FROM generate_series(CURRENT_TIMESTAMP - INTERVAL 3 HOURS, current_timestamp, INTERVAL 1 HOUR) t(d)",
    "SELECT count(*) AS n FROM range(year(CURRENT_DATE), year(CURRENT_DATE) + 5)",
    # A column of that name in another table does not count.
    "SELECT count(*) AS n, min(d) > DATE '2021-01-01' AS b FROM (SELECT DATE '2020-01-01' AS current_date) t, range(CURRENT_DATE - 2, CURRENT_DATE, INTERVAL 1 DAY) r(d)"]

# Over the rows of a table: in FROM, and below unnest, where no list is made.
OF_COLUMNS = [
    "SELECT * FROM t, range(t.n)", "SELECT * FROM t, range(t.n) r", "SELECT * FROM t, range(t.n) r(i)", "SELECT id, range FROM t, range(n) r", "SELECT id, r.range FROM t, range(n) r",
    "SELECT id, i FROM t, LATERAL generate_series(id, id + n, 2) g(i)", "SELECT id, i FROM t CROSS JOIN main.range(20, id, step) r(i)", "SELECT id, i FROM t, range(id, 20, step) r(i)",
    "SELECT id, i FROM t LEFT JOIN range(t.n) r(i) ON true", "SELECT id, i FROM t LEFT JOIN range(t.n) r(i) ON i > 1", "SELECT id, i FROM t JOIN range(t.n) r(i) ON i > 1",
    "SELECT id, day FROM t, generate_series(d, d + n, INTERVAL 1 DAY) g(day)", "SELECT id, day::DATE AS x FROM t, generate_series(d, DATE '2024-05-31', INTERVAL 1 MONTH) g(day)",
    "SELECT t.id, m, i FROM t JOIN u ON t.id = u.id, range(t.n * u.m) r(i)", "SELECT id, a, b FROM t, range(n) x(a), range(a + 1) y(b)", "SELECT id, i, o FROM t, range(t.n) WITH ORDINALITY r(i, o)",
    "SELECT * FROM range(3) WITH ORDINALITY", "SELECT * FROM generate_series(9, 1, -3) WITH ORDINALITY AS g(v, place)", "SELECT id, i, o FROM t LEFT JOIN range(t.n) WITH ORDINALITY r(i, o) ON true",
    "SELECT * FROM range((SELECT max(n) FROM t)) r(i)", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM range(t.n) r(i) WHERE i = 2)", "SELECT id FROM t WHERE 2 IN (SELECT * FROM generate_series(1, t.n))",
    "SELECT id, (SELECT count(*) FROM range(t.n) a, generate_series(1, t.n) b WHERE a.range < b.generate_series) AS c FROM t",
    "SELECT id, unnest(range(n)) AS a, unnest(l) AS b, unnest(generate_series(id, 0, -9)) AS c, name FROM t", "SELECT unnest(range(n)) AS a, name FROM t WHERE id % 3 = 1",
    "SELECT unnest(range(n)) + id AS a, count(*) AS c FROM t GROUP BY a", "SELECT count(*) AS c FROM t, range(id * 5000)", "SELECT count(i) AS c, sum(i) AS s, max(i) AS m FROM t, range(id, id + 30000) r(i)",
    "SELECT count(a) AS c, sum(a) AS s FROM (SELECT unnest(range(id, id * 1000, 200)) AS a FROM t)",
    "SELECT unnest(range(9223372036854775800 + n, 9223372036854775807, 3)) AS a FROM t", "SELECT unnest(generate_series(n, -9223372036854775807, -9223372036854775807)) AS a FROM t",
    "SELECT unnest(range(range)) AS a FROM range(5)", "SELECT id, unnest(CASE WHEN id > 9 THEN range(n) END) AS a FROM t", "SELECT id, unnest(range(n) || [7]) AS a FROM t"]

MONTH = "DATE '2024-01-01', DATE '2024-02-01'"
ERRORS = {
    ("Invalid", "a step other than zero"): [
        "SELECT * FROM range(1, 5, 0)", f"SELECT * FROM range({MONTH}, INTERVAL 0 DAY)", "SELECT * FROM t, range(1, t.k, t.k - 2) r",
        "SELECT k, (SELECT count(*) FROM generate_series(1, t.k, t.k - 2)) AS c FROM t", "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM range(t.k, 5, 0))",
        "SELECT * FROM t, generate_series(CURRENT_DATE, CURRENT_DATE, INTERVAL 0 DAY) r, range(r, r, INTERVAL 0 DAY)"],
    ("Invalid", "range requires a stop"): ["SELECT * FROM range()", "SELECT * FROM range(1, 2, 3, 4)"],
    # Read by position, the first one would count from 3 to 1.
    ("NotImplemented", "takes its arguments by position only"): ["SELECT * FROM range(stop => 3, start => 1)", "SELECT * FROM generate_series(1, stop := 3)"],
    ("Invalid", "an argument without a name cannot follow one with a name"): ["SELECT * FROM range(stop => 3, 4)"],
    ("Invalid", "only a table function takes arguments by name"): ["SELECT abs(x => 3)"],
    ("Type", "requires integers"): ["SELECT * FROM range(2.6)", "SELECT * FROM range(TRUE)"],
    ("Invalid", "line 1, column 21: 'a' cannot be converted to int64"): ["SELECT * FROM range('a')"],
    ("Invalid", "unknown column: k"): ["SELECT * FROM range(k)"],
    ("Invalid", "unknown column: current_date"): ["SELECT * FROM range(\"current_date\", CURRENT_DATE, INTERVAL 1 DAY)"],
    ("Invalid", "unknown column: t.current_date"): ["SELECT * FROM t, range(t.current_date, CURRENT_DATE, INTERVAL 1 DAY)"],
    ("Invalid", "unknown column: range"): ["SELECT range FROM range(3) t(x)"],
    ("Invalid", "column alias list has 2 names, expected 1"): ["SELECT * FROM t, range(t.k) r(i, j)"],
    ("Invalid", "range has too many rows"): ["SELECT * FROM t, range(-9223372036854775807 - t.k // t.k, 9223372036854775807 - t.k) r"],
    ("Invalid", "too many rows"): ["SELECT * FROM generate_series(-9223372036854775807, 9223372036854775807)"],
    ("Invalid", "of dates requires a start, a stop and a step"): [f"SELECT * FROM range({MONTH})"],
    ("NotImplemented", "requires a constant INTERVAL"): [f"SELECT * FROM range({MONTH}, 1)"],
    ("Type", "requires dates or timestamps"): ["SELECT * FROM range(1, 5, INTERVAL 1 DAY)"],
    ("NotImplemented", "both forward and back"): [f"SELECT * FROM range({MONTH}, INTERVAL '1 month -1 day')"],
    ("Invalid", "out of range"): [f"SELECT * FROM range({MONTH}, INTERVAL '99999999999 months')"],
    ("Invalid", "does not fit"): ["SELECT * FROM range(DATE '5881580-07-08', DATE '2024-02-01', INTERVAL 1 DAY)"],
    # The two names of a column are two names: another table can have one of them, and a GROUP BY has to use the name that the query selects.
    ("Invalid", "no column name in common"): ["SELECT * FROM range(3) r NATURAL JOIN range(3) q"],
    ("Invalid", "ambiguous column reference: range"): [
        "SELECT range FROM range(3) r, (SELECT 7 AS range) t", "SELECT 1 FROM range(3) r JOIN (SELECT 7 AS range, 1 AS k) t ON range = k"],
    ("Invalid", "'r' must appear in the GROUP BY clause"): ["SELECT r, count(*) FROM range(3) r GROUP BY range"],
    ("Invalid", "'range' must appear in the GROUP BY clause"): ["SELECT range, count(*) FROM range(3) r GROUP BY r"],
    ("NotImplemented", "unknown table function"): ["SELECT * FROM ranges(3)"],
    # The planner gives range another name in FROM, with two of them in front.
    ("NotImplemented", "unknown SQL function"): [f"SELECT {'_' * count}range(3)" for count in (1, 3, 4, 400_000)]}


def series(arguments, file):
    for function in ("range", "generate_series"):
        for one in arguments:
            file.query(f"SELECT * FROM {function}({one})", nosort=True)


def queries(file):
    file.statement(SETUP)
    for query in QUERIES:
        file.query(query, whole="int64")
    # A table may have the name.
    file.statement("CREATE TABLE range AS SELECT k FROM t")
    file.query("SELECT max(k) AS m FROM range", whole="int64")


def of_columns(file):
    file.table("t", {"id": "BIGINT", "n": "INTEGER", "step": "BIGINT", "d": "DATE", "name": "VARCHAR", "l": "BIGINT[]"}, [
        (i, None if i % 9 == 4 else i % 7 - 1, None if i % 11 == 3 else (-3, -1, 1, 2, 5)[i % 5], None if i % 8 == 5 else str(datetime.date(2024, 1, 31) + datetime.timedelta(days=3 * i)), f"name {i}",
         None if i % 6 == 2 else [i] * (i % 4)) for i in range(40)])
    file.table("u", {"id": "BIGINT", "m": "BIGINT"}, [(0, 2), (3, 1), (5, 3), (17, None)])
    for query in OF_COLUMNS:
        file.query(query)
    # The rows of the table come in its order, and those of a series in theirs.
    file.query("SELECT id, i FROM t, range(id, id + 3) r(i)", ["id int64", "i int64"], [(i, i + j) for i in range(40) for j in range(3)], nosort=True)
    file.query("SELECT id, i FROM t, range(n) r(i) LIMIT 4", ["id int64", "i int64"], [(2, 0), (3, 0), (3, 1), (5, 0)], nosort=True)


def refusals(file):
    file.statement(SETUP)
    for (kind, message), statements in ERRORS.items():
        file.refused(kind, message, *statements)


FILES = {"numbers": functools.partial(series, SERIES), "dates": functools.partial(series, DATES), "queries": queries, "of_columns": of_columns, "refusals": refusals}
