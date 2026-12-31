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
from importlib import metadata

import numpy as np
import pyarrow as pa
import quixote as qe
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
    sql("contains NULL", "SELECT contains('a', NULL) AS x")
    sql("a time in a zone", "SELECT TIMESTAMPTZ '2024-07-01 12:00Z' AT TIME ZONE 'America/New_York' AS x")
    sql("time_bucket with an origin", "SELECT time_bucket(INTERVAL 7 DAY, DATE '2024-01-03', DATE '2024-01-02') AS x")
    sql("days from a column", "SELECT DATE '2024-01-01' + n * INTERVAL 1 DAY AS x FROM (VALUES (3)) AS t(n)")
    sql("round_even", "SELECT round_even(2.5, 0) AS a, roundbankers(45, -1) AS b, round(2.5, 0) AS c")


def queries() -> None:
    sql("EXISTS with an aggregate in it", """SELECT o.id FROM (VALUES (1), (2)) AS o(id)
        WHERE EXISTS (SELECT (SELECT sum(p.b)) FROM (VALUES (1, 5)) AS p(a, b) WHERE p.a = o.id) ORDER BY id""")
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


print("quixote-engine", metadata.version("quixote-engine"))
for part in (texts_and_times, queries, python, sancho, arrow_data):
    part()
