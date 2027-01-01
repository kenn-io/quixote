"""Window functions: frames of rows, distances and peers, with every kind of end and exclusion, FILTER, DISTINCT and IGNORE NULLS."""
import datetime as dt
from decimal import Decimal
import itertools

import pyarrow as pa

NAN, INF = float("nan"), float("inf")

# Peers, NULLs, NaNs, infinities, a partition of one row and one of NULLs. `id` tells all rows apart.
COLUMNS = {"id": "BIGINT", "p": "INTEGER", "k": "INTEGER", "v": "BIGINT", "x": "DOUBLE", "f": "FLOAT", "m": "DECIMAL(12,2)", "s": "VARCHAR", "b": "BOOLEAN", "d": "DATE"}
ROWS = [
    (0, 1, 10, 4, 1.5, 1.5, "1.10", "b", True, "2024-01-29"), (1, 1, 20, None, 1e300, 2.5, "2.20", None, False, "2024-01-30"),
    (2, 1, 20, 9, NAN, None, None, "a", None, "2024-01-31"), (3, 1, 25, 2, 2.5, 0.5, "4.40", "zeta", True, "2024-02-29"),
    (4, 1, 40, 7, INF, 8.0, "5.50", "", True, "2024-03-31"), (5, 1, None, 7, -INF, 0.25, "6.60", "a", False, None),
    (6, 1, None, None, 0.25, 4.0, "-7.70", "c", False, None), (7, 2, 5, None, None, 1.0, "0.01", "x", None, "2023-01-01"),
    (8, 2, None, None, None, 2.0, "0.02", "y", None, "2023-01-08"), (9, 2, 5, 3, 1.0, 1.0, "0.03", None, None, "2023-01-08"),
    (10, 2, 7, 3, "-0.0", 0.5, None, "x", True, "2023-02-01"), (11, 3, 1, 8, 4.0, 4.0, "0.05", "only", False, "2020-02-29"),
    (12, None, 3, 1, 0.0, 0.0, "0.06", "q", True, "1969-12-31"), (13, None, 3, 6, 2.0, 2.0, "0.07", "é", True, "1970-01-01"),
    (14, None, 9, 6, NAN, 7.0, "0.08", "Q", False, "1970-01-31"), (15, None, 12, -5, 3.0, 3.0, "0.09", "q", None, "1970-02-28")]

ROW_FRAMES = [
    "ROWS 2 PRECEDING", "ROWS UNBOUNDED PRECEDING", "ROWS CURRENT ROW", "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING", "ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING",
    "ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING", "ROWS BETWEEN 3 FOLLOWING AND 1 FOLLOWING", "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
    "ROWS BETWEEN 9223372036854775807 PRECEDING AND 9223372036854775807 FOLLOWING", "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW"]
# Variances are rounded, as their last digits depend on how they are computed.
CALLS = [f"{function}({column}) OVER w" for column in "vxfm" for function in ("sum", "avg", "min", "max", "count")]
CALLS += [f"{function}({column}) OVER w" for column in "sdb" for function in ("min", "max", "count")]
CALLS += [f"round({function}(v) OVER w, 9)" for function in ("stddev", "stddev_pop", "var_samp", "var_pop")]
CALLS += ["count(*) OVER w", "bool_and(b) OVER w", "bool_or(b) OVER w", "any_value(v) OVER w"]
CALLS += [f"{function}({column}) OVER w" for column in "vxfmsbd" for function in ("first_value", "last_value", "first", "last")]
CALLS += [f"nth_value({column}, 2) OVER w" for column in "vsbm"]
CALLS += [f"{function}({value}, {key}) OVER w" for value, key in ("sx", "xv", "vs", "bm", "md", "df", "fb") for function in ("arg_min", "arg_max")]
CALLS += [f"round({function}(v, m) OVER w, 9)" for function in ("corr", "covar_pop", "covar_samp", "regr_slope")] + ["(regr_count(v, m) OVER w)::BIGINT"]
CALLS += [f"median({column}) OVER w" for column in "vxfmsbd"] + [f"quantile_disc({column}, {part}) OVER w" for column in "vxmsd" for part in (0.3, -0.25)]
CALLS += [f"quantile_cont({column}, {part}) OVER w" for column in "vfd" for part in (0, 0.25, -0.125)]


def named(calls):
    return ", ".join(f"{call} AS c{number}" for number, call in enumerate(calls))


def rows(file):
    file.table("t", COLUMNS, ROWS)
    # A few functions at a time, so that each statement is small.
    for frame, calls in itertools.product(ROW_FRAMES, itertools.batched(CALLS, 12)):
        file.query(f"SELECT id, {named(calls)} FROM t WINDOW w AS (PARTITION BY p ORDER BY id {frame}) ORDER BY id")


RANGES = ["RANGE BETWEEN 5 PRECEDING AND CURRENT ROW", "RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING", "RANGE BETWEEN CURRENT ROW AND 15.5 FOLLOWING",
          "RANGE BETWEEN 15 PRECEDING AND 5 PRECEDING", "RANGE BETWEEN 4.5 FOLLOWING AND 20 FOLLOWING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 5 PRECEDING",
          "RANGE BETWEEN 5 FOLLOWING AND UNBOUNDED FOLLOWING", "RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
          "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "GROUPS 1 PRECEDING", "GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
          "GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING"]


def ranges(file):
    file.table("t", COLUMNS, ROWS)
    # Peers have no order of their own, so these functions do not depend on it.
    calls = named(["sum(v) OVER w", "count(*) OVER w", "count(v) OVER w", "min(v) OVER w", "max(s) OVER w", "avg(m) OVER w", "count(DISTINCT v) OVER w",
                   "arg_max(id, id) OVER w", "arg_min(s, id) OVER w", "(regr_count(v, f) OVER w)::BIGINT", "round(covar_pop(v, f) OVER w, 9)", "median(v) OVER w", "quantile_disc(s, 0.7) OVER w"])
    for frame, order, partition in itertools.product(RANGES, ["k", "k DESC", "k NULLS FIRST", "k DESC NULLS FIRST"], ["PARTITION BY p ", ""]):
        file.query(f"SELECT id, {calls} FROM t WINDOW w AS ({partition}ORDER BY {order} {frame}) ORDER BY id")


def exclusions(file):
    file.table("t", COLUMNS, ROWS)
    calls = named(f"{call} OVER w" for call in ["sum(v)", "avg(m)", "count(*)", "count(v)", "min(v)", "max(s)", "sum(f)", "count(DISTINCT v)", "sum(DISTINCT v)",
                                                "first_value(id)", "last_value(id)", "nth_value(id, 3)", "arg_min(id, v)", "arg_max(id, v)", "median(v)", "quantile_disc(s, 0.6)"])
    for frame, exclude in itertools.product(["ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING", "ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING",
                                             "ROWS BETWEEN 2 FOLLOWING AND 4 FOLLOWING", "ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING",
                                             "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING",
                                             "RANGE UNBOUNDED PRECEDING", "GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING"], ["CURRENT ROW", "GROUP", "TIES", "NO OTHERS"]):
        # The rows come in the order of `id`, and peers keep it.
        file.query(f"SELECT id, {calls}, round(var_pop(v) OVER w, 9) AS r FROM (SELECT * FROM t ORDER BY id)"
                   f" WINDOW w AS (PARTITION BY p ORDER BY k {frame} EXCLUDE {exclude}) ORDER BY id")


DISTANCES = [
    ("d", "INTERVAL 1 DAY PRECEDING"), ("d", "INTERVAL '7 days' PRECEDING"), ("d", "BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW"),
    ("d", "BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 1 MONTH FOLLOWING"), ("d DESC", "BETWEEN INTERVAL 1 YEAR PRECEDING AND INTERVAL 1 QUARTER FOLLOWING"),
    ("d", "BETWEEN INTERVAL 36 HOUR FOLLOWING AND INTERVAL 40 DAY FOLLOWING"), ("d", "BETWEEN 7 PRECEDING AND 1 FOLLOWING"),
    ("CAST(d AS TIMESTAMP)", "BETWEEN INTERVAL 24 HOUR PRECEDING AND INTERVAL 1 WEEK FOLLOWING"),
    ("CAST(d AS TIMESTAMP) DESC", "BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW"), ("m", "BETWEEN 1.105 PRECEDING AND 0.01 FOLLOWING"),
    ("m DESC", "BETWEEN 2 PRECEDING AND 1 PRECEDING"), ("x", "BETWEEN 1 PRECEDING AND 0.5 FOLLOWING"), ("x DESC NULLS FIRST", "BETWEEN 1.5 PRECEDING AND CURRENT ROW"),
    ("f", "BETWEEN 0.5 PRECEDING AND 1 FOLLOWING")]
# The distance has another type than the key, or is larger than any key.
OFFSETS = [("u", "CAST(3 AS UTINYINT) PRECEDING", "CURRENT ROW"), ("k", "CAST(1 AS UBIGINT) PRECEDING", "CURRENT ROW"),
           ("x", "CURRENT ROW", "CAST('18446744073709551615' AS UBIGINT) FOLLOWING"), ("x", "1e40 PRECEDING", "1.5e0 FOLLOWING"),
           ("k", "0.5 PRECEDING", "1.5 FOLLOWING"), ("m", "0.999 PRECEDING", "1.005 FOLLOWING")]


def distances(file):
    file.table("t", COLUMNS, ROWS)
    for key, frame in DISTANCES:
        file.query(f"SELECT id, count(*) OVER (ORDER BY {key} RANGE {frame}) AS n, min(id) OVER (PARTITION BY p ORDER BY {key} RANGE {frame}) AS lo FROM t ORDER BY id")
    file.table("offsets", {"id": "BIGINT", "k": "BIGINT", "u": "UTINYINT", "x": "DOUBLE", "m": "DECIMAL(20,2)"},
               [(0, 0, 10, 1.0, "0"), (1, 1, 12, 2.0, "1"), (2, 2, 15, 3.5, "2"), (3, 10, 20, 1e20, "10")])
    for key, start, end in OFFSETS:
        file.query(f"SELECT id, count(*) OVER (ORDER BY {key} RANGE BETWEEN {start} AND {end}) AS n FROM offsets ORDER BY id")
    # At the end of each long month both ends of a month's reach step back, over and over.
    long = (0, 2, 4, 6, 7, 9, 11)
    moments = [dt.datetime(2021 + m // 12, m % 12 + 1, d, h) for m in range(30) for d, h in ((1, 5), (28, 9), (30, 23), (31, 1)) if d <= (28 if m % 12 == 1 else 31 if m % 12 in long else 30)]
    file.table("months", {"moment": "TIMESTAMP", "v": "BIGINT", "x": "DOUBLE"}, [(str(at), i * 37 % 23, i * 29 % 31 / 4) for i, at in enumerate(moments)])
    calls = named(f"{call} OVER w" for call in ["sum(v)", "count(v)", "sum(x)", "min(v)", "max(x)", "count(DISTINCT v)", "sum(DISTINCT x)", "first_value(v)", "last_value(v)"])
    for frame in ("INTERVAL 1 MONTH PRECEDING AND UNBOUNDED FOLLOWING", "UNBOUNDED PRECEDING AND INTERVAL 1 MONTH FOLLOWING",
                  "INTERVAL 1 MONTH PRECEDING AND INTERVAL 1 MONTH FOLLOWING"):
        file.query(f"SELECT moment, {calls} FROM months WINDOW w AS (ORDER BY moment RANGE BETWEEN {frame}) ORDER BY moment")


SPECS = ["PARTITION BY p", "PARTITION BY p ORDER BY id", "ORDER BY k", "PARTITION BY p ORDER BY id ROWS 2 PRECEDING", "ORDER BY id ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING"]
FILTERED = ["arg_max(v, id) FILTER (WHERE v > 3)", "median(v) FILTER (WHERE v > 3)", "sum(v) FILTER (WHERE v > 3)", "count(*) FILTER (WHERE v > 3)", "count(v) FILTER (WHERE s <> 'a')", "max(s) FILTER (WHERE false)", "bool_or(b) FILTER (WHERE id > 1)"]
DISTINCT = ["count(DISTINCT v)", "count(DISTINCT s)", "count(DISTINCT x)", "count(DISTINCT m)", "count(DISTINCT b)", "sum(DISTINCT v)", "avg(DISTINCT m)", "max(DISTINCT v)",
            "count(DISTINCT v) FILTER (WHERE id % 2 = 0)", "sum(DISTINCT f)", "avg(DISTINCT f)"]
NULLS = ["first_value({} IGNORE NULLS)", "last_value({} IGNORE NULLS)", "nth_value({}, 2 IGNORE NULLS)", "last_value({} RESPECT NULLS)", "lag({} IGNORE NULLS)",
         "lead({}, 2 IGNORE NULLS)", "lag({}, 0 IGNORE NULLS)"]


TOGETHER = [
    # Equal calls that differ only in the frame stay apart.
    "SELECT id, sum(v) OVER (ORDER BY id ROWS 1 PRECEDING) AS a, sum(v) OVER (ORDER BY id ROWS 2 PRECEDING) AS b, sum(v) OVER (ORDER BY id ROWS 2 PRECEDING EXCLUDE CURRENT ROW) AS c,"
    " sum(v) OVER (ORDER BY id) AS d FROM t ORDER BY id",
    "SELECT id, count(v) OVER (ORDER BY k ROWS 1 PRECEDING) AS a, count(v) OVER (ORDER BY k RANGE 1 PRECEDING) AS b, count(v) OVER (ORDER BY k GROUPS 1 PRECEDING) AS c,"
    " count(v) OVER (ORDER BY k GROUPS 1 PRECEDING EXCLUDE TIES) AS d, count(v) OVER (ORDER BY k GROUPS 1 PRECEDING EXCLUDE GROUP) AS e FROM (SELECT * FROM t ORDER BY id) AS q ORDER BY id",
    "SELECT p, sum(sum(v)) OVER (ORDER BY p ROWS 1 PRECEDING) AS a FROM t GROUP BY p ORDER BY p",
    "SELECT p, count(*) FILTER (WHERE count(*) > 3) OVER (ORDER BY p ROWS UNBOUNDED PRECEDING) AS a FROM t GROUP BY p ORDER BY p",
    "SELECT id, sum(v) OVER w AS a, sum(v) OVER (w ROWS 1 PRECEDING) AS b FROM t WINDOW w AS (ORDER BY id) ORDER BY id",
    "SELECT id FROM t QUALIFY sum(v) OVER (ORDER BY id ROWS 1 PRECEDING) > 9 ORDER BY id",
    # Functions that number rows or look sideways take no notice of the frame.
    "SELECT id, row_number() OVER w AS a, rank() OVER w AS b, lag(v) OVER w AS c, ntile(3) OVER w AS d, cume_dist() OVER w AS e, percent_rank() OVER w AS f"
    " FROM t WINDOW w AS (ORDER BY id ROWS 1 PRECEDING) ORDER BY id",
    # The numbers in a frame and a call can be computed.
    "SELECT id, sum(v) OVER (ORDER BY id ROWS 1 + 1 PRECEDING) AS a, sum(v) OVER (ORDER BY id ROWS 1.5 PRECEDING) AS b FROM t ORDER BY id",
    "SELECT id, nth_value(v, 1 + 1) OVER w AS a, nth_value(v, NULL) OVER w AS b, lag(v, 1 + 1) OVER w AS c FROM t WINDOW w AS (ORDER BY id) ORDER BY id"]


def modifiers(file):
    file.table("t", COLUMNS, ROWS)
    for sql in TOGETHER:
        file.query(sql)
    for spec, calls in itertools.product(SPECS, (FILTERED, DISTINCT)):
        file.query(f"SELECT id, {named(f'{call} OVER w' for call in calls)} FROM t WINDOW w AS ({spec}) ORDER BY id")
    for frame, column in itertools.product(["", " ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING", " ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING",
                                            " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW"], "vsbm"):
        calls = named(f"{call.format(column)} OVER w" for call in NULLS)
        file.query(f"SELECT id, {calls} FROM t WINDOW w AS (PARTITION BY p ORDER BY id{frame}) ORDER BY id")
    file.query("SELECT id, lag(v, 1, -1 IGNORE NULLS) OVER w AS a, lead(s, 1, 'none' IGNORE NULLS) OVER w AS b, lag(v, -1) OVER w AS c, nth_value(v, 0) OVER w AS d"
               " FROM t WINDOW w AS (ORDER BY id) ORDER BY id")


# The value of a type, one more, one in between, and the default of lag().
TYPES = {"INTEGER": (1, -4, 9), "BIGINT": (2**62, -2**62, -1), "BOOLEAN": (True, False, True), "FLOAT": (1.25, -3.75, 2.0), "DOUBLE": (1.25, -3.75, 2.0),
         "DATE": ("2002-03-04", "2003-02-01", "1999-01-01"), "DECIMAL(20,2)": ("1.25", "-3.75", "2"), "VARCHAR": ("É", "", "ñ"), "UBIGINT": (2**64 - 1, 0, 7)}


def navigation(file):
    for number, (kind, (one, other, default)) in enumerate(TYPES.items()):
        file.table(f"t{number}", {"id": "BIGINT", "p": "BIGINT", "v": kind}, [(0, 1, one), (1, None, other), (2, 1, None), (3, None, None), (4, 1, other), (5, 2, None), (6, 1, one)])
        for offset, partition in itertools.product((0, 1, 3), ("PARTITION BY p ", "")):
            file.query(f"SELECT id, row_number() OVER w AS n, lag(v, {offset}, {quoted(default)}) OVER w AS a, lead(v, {offset}) OVER w AS b, lead(v, {offset}, {quoted(default)}) OVER w AS c,"
                       f" min(v) OVER () AS lo, max(v) OVER () AS hi, count(v) OVER w AS k FROM t{number} WINDOW w AS ({partition}ORDER BY id) ORDER BY id")
    # A window over the result of another one, and a default that is rounded to the type.
    file.query("SELECT id, n, max(n) OVER (PARTITION BY p) AS total FROM (SELECT id, p, row_number() OVER (PARTITION BY p ORDER BY id) AS n FROM t0) AS q ORDER BY id")
    file.query("SELECT id, lag(v, 1, -1.235) OVER (ORDER BY id) AS a FROM t6 ORDER BY id")
    file.query("SELECT DISTINCT sum(v) OVER () AS s FROM t2")
    file.query("SELECT id, sum(v / 2) OVER (ORDER BY id) AS s, avg(v) OVER (ORDER BY id) AS a FROM t1 ORDER BY id")
    file.query("SELECT id, lag([v, id]) OVER w AS a, lead([v, id], 2) OVER w AS b FROM t1 WINDOW w AS (PARTITION BY p ORDER BY id) ORDER BY id")


def quoted(value):
    return f"'{value}'" if isinstance(value, str) else str(value).lower()


def long(file):
    """Partitions and frames that reach over many batches. Sums of products stand for the rows, as each of them counts."""
    calls = ["row_number()", "rank()", "dense_rank()", "count(*)", "sum(v)", "sum(v - 400)", "count(v)", "min(v)", "max(v)", "lag(v, 5000, -999)", "lead(v, 5000, -888)", "lag(id, 32770, -1)",
             "arg_min(v, id)", "arg_max(v, id)", "quantile_disc(v, 0.4)", "median(v)"]
    texts = ["min(s)", "max(s)", "lag(s, 2, 'd')", "lead(s, 2, 'd')", "quantile_disc(s, 0.5)"]
    # One partition of 9,000 rows and 2,500 of 15, and pairs of peers that begin at the first or at the second row of a batch.
    file.statement("""CREATE TABLE parts AS SELECT i AS id, CASE WHEN i < 9000 THEN 0 ELSE 1 + (i - 9000) // 15 END AS p, i // 3 AS o,
  CASE WHEN i % 11 <> 0 THEN i * 7919 % 1001 - 500 END AS v, CASE WHEN i % 13 <> 0 THEN 'v' || (i % 97) END AS s FROM range(46500) AS r(i)""")
    file.statement("""CREATE TABLE pairs AS SELECT i AS id, i // 2 AS k, (i + 1) // 2 AS next, CASE WHEN i > 0 THEN i // 2 END AS missing, i % 5 AS v, 'x' AS s
  FROM (SELECT i * 48611 % 70001 AS i FROM range(70001) AS r(i)) AS q""")
    for table, windows in {"parts": ["PARTITION BY p ORDER BY o", "PARTITION BY p", "ORDER BY o", "PARTITION BY p ORDER BY id", "PARTITION BY p ORDER BY id ROWS BETWEEN 40 PRECEDING AND 5000 FOLLOWING"],
                           "pairs": ["ORDER BY id", "ORDER BY k", "ORDER BY next", "ORDER BY missing NULLS FIRST", "ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING", ""]}.items():
        for window in windows:
            # Only the numbers of rows without an order of their own are left out.
            ordered = "ORDER BY id" in window
            some = [call for call in calls if ordered or not call.startswith(("row_number", "lag", "lead"))]
            file.query(f"SELECT {', '.join(f'sum(c{n} * (id % 1009 + 1))::BIGINT AS s{n}, count(c{n}) AS n{n}' for n in range(len(some)))}"
                       f" FROM (SELECT id, {named(f'{call} OVER w' for call in some)} FROM {table} WINDOW w AS ({window})) AS q")
            some = texts if ordered else texts[:2]
            file.query(f"SELECT {', '.join(f'count(DISTINCT c{n}) AS d{n}, sum((id % 1009 + 1) * (length(c{n}) + ascii(right(c{n}, 1))))::BIGINT AS s{n}' for n in range(len(some)))}"
                       f" FROM (SELECT id, {named(f'{call} OVER w' for call in some)} FROM {table} WINDOW w AS ({window})) AS q")


def widths(file):
    """A row group with small decimals holds them in four bytes, and one with large ones in eight."""
    for number, values in enumerate([["999999999.999", "1.000"], ["-999999999.999", "-2.500"], [None, "-999999999.999", "-2.500", "123456.789"],
                                     ["1.000", "999999999.999", None, "-999999999.999", "-1.000"], ["1.200", None, "-0.400", "1.200", None, None]]):
        table = pa.table({"id": pa.array(range(len(values)), pa.int64()), "k": pa.array([i % 2 for i in range(len(values))], pa.int64()),
                          "x": pa.array([value and Decimal(value) for value in values], pa.decimal128(12, 3))})
        file.parquet(f"t{number}", table, row_group_size=1, store_decimal_as_integer=True)
        for window in ("", "ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "PARTITION BY k ORDER BY x", "ORDER BY id ROWS 1 PRECEDING"):
            calls = named(f"{call}(x) OVER w" for call in ("min", "max", "sum", "avg", "count", "first_value"))
            file.query(f"SELECT id, {calls if window else calls.rsplit(', ', 1)[0]} FROM t{number} WINDOW w AS ({window}) ORDER BY id")
    # OFFSET leaves out the first rows of a row group with small or with large decimals, and nothing is sorted before the window reads what is left.
    table = pa.table({"id": pa.array(range(9), pa.int64()), "x": pa.array([Decimal(value) for value in ("1.5", "-2", "3", "4", "999999999.999", "6", "7", "8", "9")], pa.decimal128(12, 3))})
    file.parquet("rows", table, row_group_size=4, store_decimal_as_integer=True)
    for skipped in (1, 5):
        file.query(f"SELECT id, lag(x) OVER () AS a, lead(x, 2) OVER () AS b FROM (SELECT * FROM rows LIMIT 7 OFFSET {skipped}) AS q ORDER BY id")


FRAMES_REFUSED = {
    ("Invalid", "frame start cannot be UNBOUNDED FOLLOWING"): ["ORDER BY id ROWS UNBOUNDED FOLLOWING"],
    ("Invalid", "frame end cannot be UNBOUNDED PRECEDING"): ["ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED PRECEDING"],
    ("Invalid", "frame starting from current row cannot have preceding rows"): ["ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING"],
    ("Invalid", "frame starting from following row cannot end before it"): ["ORDER BY id ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW", "ORDER BY id ROWS 1 FOLLOWING"],
    ("Invalid", "window frame offset must not be negative"): ["ORDER BY id ROWS -1 PRECEDING", "ORDER BY id RANGE -1 PRECEDING", "ORDER BY d RANGE INTERVAL '-1' DAY PRECEDING"],
    ("Invalid", "window frame offset must not be null"): ["ORDER BY id ROWS NULL PRECEDING"],
    ("Invalid", "requires exactly one order key"): ["ORDER BY id, k RANGE 1 PRECEDING", "RANGE 1 PRECEDING"],
    ("Invalid", "cannot copy window 'framed' because it has a frame clause"): ["framed", "framed ROWS 1 PRECEDING"],
    ("Type", "an interval offset requires a RANGE frame"): ["ORDER BY id ROWS INTERVAL 1 DAY PRECEDING"],
    # DuckDB compares such keys in floating point, which is not exact.
    ("Type", "requires an integer or decimal RANGE frame offset"): ["ORDER BY id RANGE 1e0 PRECEDING", "ORDER BY m RANGE CAST(0.5 AS DOUBLE) PRECEDING"],
    ("Type", "does not fit an order key of type utf8"): ["ORDER BY s RANGE 1 PRECEDING"],
    ("Type", "requires an order key of dates, timestamps, times or lengths of time"): ["ORDER BY v RANGE INTERVAL 1 DAY PRECEDING", "ORDER BY v RANGE INTERVAL 0 DAY PRECEDING"],
    ("Type", "must be a number or an interval"): ["ORDER BY id RANGE true PRECEDING"],
    ("NotImplemented", "window frame offsets must be constants"): ["ORDER BY id ROWS k PRECEDING"]}
CALLS_REFUSED = {
    ("NotImplemented", "FILTER is not supported for the window function"): ["row_number() FILTER (WHERE v > 1) OVER ()", "first_value(v) FILTER (WHERE v > 1) OVER ()"],
    ("NotImplemented", "DISTINCT is not supported for the window function"): ["last_value(DISTINCT v) OVER ()"],
    ("Invalid", "IGNORE NULLS is not supported for the window function"): ["sum(v IGNORE NULLS) OVER ()"], ("Invalid", "require an OVER clause"): ["max(v IGNORE NULLS)"],
    ("Invalid", "unexpected token in expression: '*'"): ["count(DISTINCT *) OVER ()"], ("Invalid", "requires an OVER clause"): ["first_value(v)"],
    ("Invalid", "unknown column: id"): ["nth_value(v, id) OVER ()"], ("Invalid", "unknown column: absent"): ["nth_value(v, 0) OVER (ORDER BY absent)"],
    ("Invalid", "lag offset must not be null"): ["lag(v, NULL) OVER ()"]}


def refused(file):
    file.table("t", COLUMNS, ROWS[:1])
    for (kind, message), frames in FRAMES_REFUSED.items():
        file.refused(kind, message, *frames, form="SELECT sum(v) OVER ({}) FROM t WINDOW framed AS (ORDER BY id ROWS 2 PRECEDING)")
    for (kind, message), calls in CALLS_REFUSED.items():
        file.refused(kind, message, *calls, form="SELECT {} FROM t")


FILES = {"refused": refused, "navigation": navigation, "long": long, "widths": widths, "rows": rows, "ranges": ranges, "exclusions": exclusions, "distances": distances, "modifiers": modifiers}
