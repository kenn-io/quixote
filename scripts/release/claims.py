"""What Quixote answers where a release has changed or could change something, to compare two releases.

It prints one line for each case, with the installed package. Run it with the last release and with the new one, and read the
difference: each changed line has to be in the changelog, and if the changelog says that nothing in the code of a user has to
change, only errors, messages and types may differ. Add the cases of a release here when you write its section.

  uv venv build/claims
  uv pip install --python build/claims quixote-engine==0.7.0 pyarrow numpy
  uv run --no-project --python build/claims python scripts/release/claims.py

It needs PyArrow and numpy.
"""
from __future__ import annotations

import argparse
import datetime as dt
from importlib import metadata
from pathlib import Path
import subprocess
import sys
import tempfile

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import quixote as qe
import quixote.adbc
from quixote import col

argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args()
session = qe.Session(qe.Runtime(cpu_threads=2))


def say(name: str, function) -> None:
    try:
        answer = function()
        if hasattr(answer, "to_arrow"):
            answer = answer.to_arrow().to_pydict()
    except Exception as error:
        answer = f"{type(error).__name__}: {str(error).splitlines()[0][:150]}"
    print(f"{name:42} {answer}")


def sql(name: str, query: str, **tables) -> None:
    say(name, lambda: session.sql(query, tables=tables or None))


def texts_and_times() -> None:
    for options in ("gi", "gq"):
        sql(f"regexp_replace, {options}", f"SELECT regexp_replace('aAbA', 'a', '-', '{options}') AS x")
    sql("regexp_replace, (?i)", "SELECT regexp_replace('aAbA', '(?i)a', '-', 'g') AS x")
    sql("upper, lower, initcap", "SELECT upper('café') AS u, lower('ZOË') AS l, initcap('éa') AS i, upper('ß') AS s")
    sql("abs(DISTINCT x)", "SELECT abs(DISTINCT x) AS y FROM (VALUES (-1), (-1)) AS t(x)")
    sql("contains NULL", "SELECT contains('a', NULL) AS x")
    sql("a time in a zone", "SELECT TIMESTAMPTZ '2024-07-01 12:00Z' AT TIME ZONE 'America/New_York' AS x")
    sql("time_bucket with an origin", "SELECT time_bucket(INTERVAL 7 DAY, DATE '2024-01-03', DATE '2024-01-02') AS x")
    sql("days from a column", "SELECT DATE '2024-01-01' + n * INTERVAL 1 DAY AS x FROM (VALUES (3)) AS t(n)")
    sql("round_even", "SELECT round_even(2.5, 0) AS a, roundbankers(45, -1) AS b, round(2.5, 0) AS c")


def queries() -> None:
    sql("EXISTS with an aggregate in it", """SELECT o.id FROM (VALUES (1), (2)) AS o(id)
        WHERE EXISTS (SELECT (SELECT sum(p.b)) FROM (VALUES (1, 5)) AS p(a, b) WHERE p.a = o.id) ORDER BY id""")
    rows = "(VALUES ('1', 1), ('a', 2)) AS v(s, k)"
    for name, inner in {
        "UNION": f"SELECT CAST(s AS INTEGER) AS x, k FROM {rows} UNION SELECT 1, 1",
        "GROUP BY": f"SELECT sum(CAST(s AS INTEGER)) AS x, k FROM {rows} GROUP BY k",
        "DISTINCT": f"SELECT DISTINCT CAST(s AS INTEGER) AS x, k FROM {rows}",
        "LIMIT": f"SELECT CAST(s AS INTEGER) AS x, k FROM {rows} LIMIT 5",
    }.items():
        sql(f"a cast that fails, a filter above {name}", f"SELECT x FROM ({inner}) AS t WHERE k = 1")
    sql("a join key that overflows", "SELECT a.id, b.id AS other FROM a LEFT JOIN b ON a.id + 1 = b.id ORDER BY 1",
        a=pa.table({"id": [1, 2**63 - 1]}), b=pa.table({"id": [2, 3]}))
    sql("LIMIT leaves an error out", "SELECT CAST(s AS INTEGER) AS x FROM (VALUES (1, '5'), (2, 'no')) AS t(id, s) ORDER BY id LIMIT 1")
    sql("an error with its line", "SELECT 1 AS a,\n  CAST(s AS INTEGER) AS x FROM (VALUES ('no')) AS t(s)")
    sql("a moving median", "SELECT i, median(i) OVER (ORDER BY i ROWS 2 PRECEDING) AS m FROM range(4) AS r(i) ORDER BY i")
    table = pa.table({"k": range(400), "s": [f"a{i % 50}" for i in range(400)]})
    for name, inner in {
        "reads nothing outside": "SELECT x.s FROM t AS x WHERE x.k < 100",
        "a constant": "SELECT x.k, 'z' AS s FROM t AS x WHERE x.k < u.k",
        "a column of the outer row": "SELECT x.k, u.s AS s FROM t AS x WHERE x.k < u.k",
    }.items():
        sql(f"LATERAL, {name}", f"SELECT count(*) AS n FROM t AS u, LATERAL ({inner}) AS v WHERE v.s = 'a7'", t=table)
    # A join with an empty side reads the other table to its end if something in it can fail.
    sql("an empty side of a join, a failing row", "SELECT u.k FROM t AS u JOIN (SELECT k FROM t WHERE k < 0) AS m ON u.k = m.k WHERE 100 // u.k > 3", t=table)
    sql("count(DISTINCT) beside other aggregates", "SELECT s, count(DISTINCT k) AS d, count(*) AS n, avg(k) AS a FROM t GROUP BY s ORDER BY s LIMIT 2", t=table)
    one = pa.table({"id": [1], "v": [1]})
    sql("a subquery in FROM reads the outer row", """SELECT u.id FROM u WHERE EXISTS (SELECT (SELECT max(id) FROM x)
        FROM (WITH w AS (SELECT id FROM x) SELECT * FROM w UNION SELECT * FROM w) a CROSS JOIN LATERAL (SELECT 1 WHERE u.v = 1) l)""", u=one, x=one)


def python() -> None:
    left = qe.from_arrow(pa.record_batch({"k": [1, 2], "a": ["x", "y"]}))
    right = qe.from_arrow(pa.record_batch({"k": [2, 3], "b": [20, 30]}))
    for how in ("right", "full"):
        say(f"join on, {how}", lambda: left.join(right, on="k", how=how).sort("b"))
    say("join on, rows without a key", lambda: left.join(right, on="k", how="full").filter(col("k").is_null()))
    say("join on, rows of the right table alone", lambda: left.join(right, on="k", how="full").filter(col("a").is_null()))
    say("join left_on, right_on", lambda: left.join(right, left_on="k", right_on="k", how="full").sort("b"))
    say("k_right", lambda: left.join(right, on="k").select("k", "k_right"))
    rows = qe.from_arrow(pa.record_batch({
        "g": [1, 1], "time": [2, 1], "price": pa.array([None, 7.0]), "name": ["abcdef", "xyz"], "items": [[1, 2, 3], [4]],
    }))
    for name, value in {
        "items.list_element(0)": lambda: col("items").list_element(0),
        "items[0]": lambda: col("items")[0],
        "items.slice(1, 2)": lambda: col("items").slice(1, 2),
        "items[0:2]": lambda: col("items")[0:2],
        "name.slice(2, -2)": lambda: col("name").slice(2, -2),
        "name[1:-1]": lambda: col("name")[1:-1],
        "name[-3:]": lambda: col("name")[-3:],
    }.items():
        say(name, lambda: rows.select(value().alias("x")))
    for name, value in {
        "price.first()": lambda: col("price").first(),
        "price.first(order_by='time')": lambda: col("price").first(order_by="time"),
        "price.any_value()": lambda: col("price").any_value(),
    }.items():
        say(name, lambda: rows.group_by("g").agg(value().alias("x")))


def sancho() -> None:
    program = "input trades\n  sym : text\n  size : int\n\ntable t: each group of trades by sym\n  total = sum(size)\n"
    trades = pa.table({"sym": ["A", "A"], "size": [1, 2]})
    say("Sancho", lambda: session.sancho(program, tables={"trades": trades}))
    say("Sancho, a wrong name", lambda: session.check_sancho(program.replace("size)", "sise)"), tables={"trades": trades}))
    two = "input trades\n  sym : text\n\ninput quotes\n  sym : text\n\ntable t: each row of trades, quotes\n  x = trades.sym\n"
    say("Sancho, two tables", lambda: session.sancho(two, tables={"trades": trades, "quotes": trades}))
    columns = "  series sym : text\n  time ts : instant\n  size : int\n\n"
    names = f"input a\n{columns}input b\n{columns}table t: each row of a\n  n = count(b of sym through ts where size > 100)\n"
    moment = pa.array([dt.datetime(2024, 1, 1, tzinfo=dt.timezone.utc)], pa.timestamp("us", "UTC"))
    small, large = (pa.table({"sym": ["A"], "ts": moment, "size": [size]}) for size in (5, 500))
    say("Sancho, a name that both tables have", lambda: session.sancho(names, tables={"a": small, "b": large}).select("n"))


def periods_and_odd_rows_in_sancho() -> None:
    utc = dt.timezone.utc

    def table(moments: list[dt.datetime], **columns) -> pa.Table:
        return pa.table({"sym": ["A"] * len(moments), "ts": pa.array(moments, pa.timestamp("us", "UTC")), **columns})

    series = "  series sym : text\n"
    instants = series + "  time ts : instant\n"
    daily = f'input daily\n{series}  time day : date in "America/New_York"\n  size : int\n\n'
    monthly = "table monthly: each group of daily by sym, month = floor(day, 1 month)\n  total = sum(size)\n\n"
    days = [dt.date(2026, 1, 5), dt.date(2026, 1, 30), dt.date(2026, 2, 10), dt.date(2026, 3, 1)]
    sizes = pa.table({"sym": ["A"] * 4, "day": days, "size": [1, 2, 10, 100]})
    march = table([dt.datetime(2026, 3, day, 12, tzinfo=utc) for day in (1, 2, 9)])
    last = f"{daily}input trades\n{instants}\n{monthly}table t: each row of trades\n  total = last(monthly of sym known by ts).total\n"
    say("Sancho, the last month on 1, 2 and 9 March", lambda: session.sancho(last, tables={"daily": sizes, "trades": march}).select("total"))
    for cut in ("through month + 30 days", "before month + 1 month"):
        program = f"{daily}{monthly}table t: each row of monthly\n  n = sum((daily of sym from month {cut}).size)\n"
        say(f"  {cut}", lambda: session.sancho(program, tables={"daily": sizes}).select("n"))

    first = dt.datetime(2026, 1, 1, tzinfo=utc)
    trades = table([first, first + dt.timedelta(seconds=1)], size=[5, 7])
    rows = f"input trades\n{instants}  size : int\n\ntable t: each row of trades\n"
    for name, value in {"a value and itself": "count(last 30 s of size where size > size)", "x == x": "size == size"}.items():
        say(f"Sancho, {name}", lambda: session.sancho(f"{rows}  n = {value}\n", tables={"trades": trades}).select("n"))
    groups = rows.replace("each row of trades", "each group of trades by sym")
    say("Sancho, any, every, count(distinct)", lambda: session.sancho(
        f"{groups}  a = any(size > 6)\n  e = every(size > 6)\n  d = count(distinct size)\n", tables={"trades": trades}))
    for kind in ("text?", "text"):
        program = f"input t\n  k : text\n  note : {kind}\n\ntable r: each row of t\n  there = note is present\n"
        for name, column in {"null": pa.nulls(1), "double": pa.nulls(1, pa.float64())}.items():
            say(f"Sancho, a {name} without values as {kind}", lambda: session.sancho(program, tables={"t": pa.table({"k": ["a"], "note": column})}))
    product = f"input trades\n{instants}\ninput fills\n{instants}  size : int\n\ntable t: each row of trades\n  let mine = fills of sym before ts\n  x = sum(mine.size * mine.size)\n"
    for name, other in {"another series": "B", "the same series": "A"}.items():
        fills = table([first, first], size=[3, 4_000_000_000]).set_column(0, "sym", [["A", other]])
        say(f"Sancho, an odd row of {name}", lambda: session.sancho(product, tables={"trades": march.slice(0, 1), "fills": fills}).select("x"))
    say("Sancho, the first day that there is", lambda: session.sancho(
        "input t\n  x : int\n\ntable r: each row of t\n  first = 1677-09-21T01:00Z\n", tables={"t": pa.table({"x": [1]})}))


def results_and_tables_in_python() -> None:
    values = """SELECT 1 AS a, NULL::DOUBLE AS b, 1.50::DECIMAL(4, 2) AS c, [1, NULL] AS d, {'u': 1} AS e, INTERVAL 5 MINUTE AS f,
        TIMESTAMPTZ '2026-01-02 03:04Z' AS g, 'a'::BLOB AS h"""
    say("rows()", lambda: session.sql(values).collect().rows())
    say("rows() of a stream", lambda: list(session.sql("SELECT range AS x FROM range(3)").stream().rows()))
    say("rows() with nanoseconds", lambda: session.sql("SELECT TIMESTAMP_NS '2026-01-02 03:04:05.000000001' AS x").collect().rows())
    nothing = pa.table({"a": pa.nulls(2)})
    sql("a table without any value, its rows", "SELECT count(*) AS n FROM t", t=nothing)
    sql("  its column", "SELECT a FROM t", t=nothing)

    def limited(query: str, table: pa.Table) -> str:
        with qe.Session(qe.Runtime(cpu_threads=2), query_memory_limit=32 << 20) as own:
            own.register("t", table)
            return f"{own.sql(query).collect().num_rows} rows"

    large = pa.table({"i": [1, 2], "d": ["x" * (48 << 20), "y"]})
    say("the length of a text beyond the limit", lambda: limited("SELECT i, octet_length(d) AS n FROM t ORDER BY i LIMIT 1", large))
    numbers = pa.array(np.zeros(200_000, np.int32))
    repeated = pa.table({"d": pa.DictionaryArray.from_arrays(numbers, pa.array(["x" * 300]))})
    say("all texts of a dictionary, a small limit", lambda: limited("SELECT * FROM t", repeated))


def nulls_without_a_type() -> None:
    for query in ("SELECT NULL || NULL AS x", "SELECT min(NULL) OVER () AS x", "SELECT 7 // coalesce(abs(NULL), 3) AS x", "SELECT coalesce(NULL || NULL, 3) AS x"):
        say(query, lambda: str(session.sql(query).collect().to_arrow()["x"].type) + " " + str(session.sql(query).collect().rows()))
    for offset in ("1.5", "TIMESTAMP '2024-01-01'"):
        sql(f"lag by {offset}", f"SELECT lag(i, {offset}) OVER (ORDER BY i) AS x FROM range(2) AS r(i) ORDER BY i")


def rows_near_in_time() -> None:
    times = [dt.datetime(2026, 1, 5, 9, minute) for minute in (1, 3, 30)]
    trades = pa.table({"id": [1, 2, 3], "sym": ["A", "A", "B"], "ts": times})
    quotes = pa.table({"sym": ["A", "A", "B"], "ts": [dt.datetime(2026, 1, 5, 9, minute) for minute in (0, 2, 5)], "bid": [10, 11, 20]})
    for name, join in {
        "": "ASOF LEFT JOIN quotes q USING (sym, ts)",
        ", at most five minutes": "ASOF JOIN quotes q ON t.sym = q.sym AND t.ts >= q.ts AND t.ts - q.ts <= INTERVAL 5 MINUTE",
        " RIGHT": "ASOF RIGHT JOIN quotes q USING (sym, ts)",
        ", seconds as DOUBLE": "ASOF JOIN quotes q ON t.sym = q.sym AND epoch(t.ts) >= epoch(q.ts)",
    }.items():
        sql(f"ASOF JOIN{name}", f"SELECT t.id, q.bid FROM trades t {join} ORDER BY t.id", trades=trades, quotes=quotes)

    instant = pa.timestamp("us", "UTC")
    fills = pa.table({"sym": ["A"], "ts": pa.array(times[:1], instant), "size": [4_000_000_000]})
    orders = pa.table({"sym": ["A"], "opened": pa.nulls(1, instant), "closed": pa.array(times[2:], instant)})
    say("Sancho, an empty range after an odd row", lambda: session.sancho(
        """input fills
  series sym : text
  time ts : instant
  size : int

input orders
  sym : text
  opened : instant?
  closed : instant

table r: each row of orders
  let held = fills of sym valid from opened through closed
  x = sum(held.size * held.size)
""", tables={"fills": fills, "orders": orders}).select("x"))


def driver_and_command() -> None:
    say("the file of the ADBC driver", lambda: Path(quixote.adbc.driver_path()).name.split(".")[0])
    for name in ("quixote", "quixote-engine"):
        say(f"the command {name}", lambda: subprocess.run(
            [Path(sys.executable).with_name(name), "--format", "jsonl", "SELECT 42 AS answer"], capture_output=True, text=True, check=True).stdout.strip())


def arrow_data() -> None:
    sql("a column of a type we cannot read", "SELECT a FROM t", t=pa.table({"a": [1], "d": pa.array([1], pa.duration("s"))}))
    say("vectors", lambda: qe.from_arrow(pa.record_batch({"v": pa.array([[1.0, 2.0]], pa.list_(pa.float32(), 2))})))

    def texts(rows: int, damaged: int, offset: int) -> pa.Array:
        """One letter in each row. One of the offsets is damaged."""
        offsets = np.arange(rows + 1, dtype=np.int32)
        offsets[damaged] = offset
        return pa.Array.from_buffers(pa.string(), rows, [None, pa.py_buffer(offsets), pa.py_buffer(np.full(rows, 97, np.uint8))])

    def register(table: pa.Table) -> str:
        with qe.Session(qe.Runtime(cpu_threads=2)) as own:
            own.register("t", table)
            return "registered"

    damaged = pa.table({"i": np.arange(200_000), "s": texts(200_000, 150_000, 0)})
    largest = col("s").max().alias("m")
    say("damaged texts, their part is not read", lambda: qe.from_arrow(damaged).filter(col("i") < 1000).select(largest))
    say("damaged texts, their part is read", lambda: qe.from_arrow(damaged).filter(col("i") >= 140_000).select(largest))
    say("damaged texts, registered", lambda: register(damaged))
    for name, inside in {
        "a text": lambda texts: texts,
        "a text in a record": lambda texts: pa.StructArray.from_arrays([texts], ["f"]),
        "a text in a list": lambda texts: pa.FixedSizeListArray.from_arrays(texts, 1),
    }.items():
        say(f"a slice ends beyond its data, {name}", lambda: register(pa.table({"s": inside(texts(300, 200, 100_000)).slice(100, 100)})))


def lengths_of_time(folder: Path) -> None:
    took = pa.array([dt.timedelta(minutes=5), dt.timedelta(hours=2)], pa.duration("us"))
    pq.write_table(pa.table({"id": [1, 2], "took": took}), folder / "took.parquet")
    files = f"FROM '{folder}/took.parquet'"
    sql("a stored timedelta", f"SELECT took {files}")
    sql("  compared with a number", f"SELECT id {files} WHERE took > 600000000")
    sql("  divided by a number, no error", f"SELECT took / 1000000 AS x {files}")
    sql("  its seconds", f"SELECT epoch(took) AS x {files}")
    sql("one time minus another", "SELECT TIMESTAMP '2024-01-02' - TIMESTAMP '2024-01-01 12:00' AS x")
    second = pa.table({"ts": pa.array([dt.datetime(2024, 1, 1, 0, 0, 1)], pa.timestamp("ms"))})
    sql("a quoted time with more digits", "SELECT count(*) AS n FROM t WHERE ts = '2024-01-01 00:00:01.0005'", t=second)
    sql("  as the result", "SELECT greatest(ts, '2024-01-01 00:00:01.0000005') AS x FROM t", t=second)
    nanoseconds = pa.table({"ts": pa.array([10_000], pa.timestamp("ns")), "a": [1]})
    sql("a far date beside nanoseconds", "SELECT count(*) AS n FROM t WHERE ts < '9999-12-31'", t=nanoseconds)
    sql("TIMESTAMP + NULL", "SELECT TIMESTAMP '2024-01-01' + NULL AS x")

    class Timedelta(dt.timedelta):  # That of pandas counts nanoseconds beside the microseconds of Python.
        nanoseconds = 500

    earlier = qe.from_arrow(pa.table({"ts": pa.array([8_600], pa.timestamp("ns")), "b": [2]}))
    within = Timedelta(microseconds=1)
    say("asof_join within 1500 ns", lambda: qe.from_arrow(nanoseconds).asof_join(earlier, on="ts", within=within).select("a", "b"))
    say("time_bucket of 1500 ns", lambda: qe.from_arrow(nanoseconds).select(col("ts").time_bucket(within).alias("x")))


def files(folder: Path) -> None:
    say("COPY to a name that ends in .csv", lambda: session.execute(f"COPY (SELECT 1 AS x) TO '{folder}/result.csv'"))
    for name, columns in {"a": {"id": [1], "x": ["7"], "riders": [1]}, "b": {"id": [2], "x": ["no"], "riders": [1.5]}}.items():
        pq.write_table(pa.table(columns), folder / f"{name}.parquet")
    say("COPY with a Bloom filter", lambda: session.execute(f"COPY (SELECT range AS id FROM range(9)) TO '{folder}/bloom.out' (FORMAT PARQUET, BLOOM_FILTER_COLUMNS (id))"))
    both = " UNION ALL ".join(f"SELECT id, x::INTEGER AS n FROM '{folder}/{name}.parquet'" for name in "ab")
    sql("a cast that fails in a row left out", f"SELECT sum(n) AS n FROM ({both}) AS t WHERE id = 1")
    sql("files with two types, not read", f"SELECT sum(id) AS s FROM '{folder}/[ab].parquet'")
    sql("  read", f"SELECT sum(riders) AS s FROM '{folder}/[ab].parquet'")
    sql("  union_by_name", f"SELECT sum(riders) AS s FROM read_parquet('{folder}/[ab].parquet', union_by_name => true)")

    # Long texts with 64-bit offsets, as Polars writes them, and a sort on disk. Some of its blocks there have only one row.
    names, rows = pa.array(["a" * 6000, "b" * 6007, "c" * 6014], pa.large_string()), np.arange(20_000)
    pq.write_table(pa.table({"i": rows * 7919 % len(rows), "name": names.take(pa.array(rows * rows % 7 % 3))}), folder / "t.parquet", row_group_size=5000)
    pq.write_table(pa.table({"name": names}), folder / "u.parquet")

    def sorted_rows() -> str:
        runtime = qe.Runtime(cpu_threads=1, spill_directory=folder, max_spill_bytes=1 << 30)
        with qe.Session(runtime, query_memory_limit=1 << 20) as own:
            kept = f"SELECT name, i FROM '{folder}/t.parquet' AS t WHERE EXISTS (FROM '{folder}/u.parquet' AS u WHERE u.name = t.name) ORDER BY i"
            return f"{sum(batch.num_rows for batch in own.sql(kept).stream())} rows, to disk: {runtime.stats()['total_spilled_bytes'] > 0}"

    say("long texts sorted on disk", sorted_rows)


print("quixote-engine", metadata.version("quixote-engine"))
for part in (texts_and_times, queries, python, sancho, periods_and_odd_rows_in_sancho, results_and_tables_in_python, nulls_without_a_type, rows_near_in_time,
             driver_and_command, arrow_data):
    part()
with tempfile.TemporaryDirectory() as folder:
    lengths_of_time(Path(folder))
    files(Path(folder))
