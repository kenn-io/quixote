# SPDX-License-Identifier: MIT
"""Joins and shared parts of more rows than 256 KiB hold. With `--little-memory` they write to disk and still have an answer, so that one is compared. Most queries of the other templates
fit, or say that they need more memory. Each query here gives one row, because a long answer needs memory of its own. Its sums over products of two columns notice a row that is lost, comes
twice or has the values of another."""
from decimal import Decimal

import pyarrow as pa

KEYS = ["{l}.s = {r}.s", "{l}.k = {r}.k", "{l}.d = {r}.d", "{l}.few = {r}.few AND {l}.s = {r}.s", "{l}.k = {r}.k AND {l}.t > {r}.t", "{l}.s IS NOT DISTINCT FROM {r}.s AND {l}.i // 50 = {r}.i // 50"]
BESIDE = ["", " AND {l}.i > {r}.i", " AND {l}.w < {r}.w", " AND length({l}.t) % 3 <> {r}.i % 3", " AND {l}.few < 30", " AND {r}.few < 30"]


def tables(file):
    """Two tables with rows that find none, one or several of the other, NULLs as keys, and texts from nothing to 90 letters."""
    n, few = 2000, 1500
    for name, columns in {
            "a": f"i * 7919 % {few} AS k, CASE WHEN i % 13 > 0 THEN 'key ' || (i * 7919 % {few}) END AS s, (i * 7919 % {few} * 0.25)::DECIMAL(12, 2) AS d, i % 2 AS two, (i * 31 % 40)::INTEGER AS few, "
                 "repeat(chr((97 + i % 26)::INTEGER), i % 90) AS t, CASE WHEN i % 7 > 0 THEN (i * 104729 % 200003 - 100000) * 0.01 END::DECIMAL(9, 2) AS w",
            "b": f"i * 104729 % {n} AS k, CASE WHEN i % 17 > 0 THEN 'key ' || (i * 104729 % {n}) END AS s, (i * 104729 % {n} * 0.25)::DECIMAL(12, 2) AS d, CASE WHEN i < 6 THEN i % 2 ELSE i END AS two, "
                 "(i * 17 % 40)::INTEGER AS few, repeat('é', i % 40) AS t, CASE WHEN i % 5 > 0 THEN (i * 7919 % 200003 - 100000) * 0.01 END::DECIMAL(9, 2) AS w"}.items():
        file.statement(f"CREATE TABLE {name} AS SELECT i::INTEGER AS i, {columns} FROM range({n}) AS r(i)")


def joins(file):
    tables(file)
    totals = ("count(*) AS n, count({l}.i) AS nl, count({r}.i) AS nr, sum(coalesce({l}.i, -1) * coalesce({r}.i % 1009, -7)) AS h, sum(length({l}.t) * (coalesce({r}.i, 5) % 11)) AS tl, "
              "sum(length({r}.t) * (coalesce({l}.i, 3) % 13)) AS tr, sum({l}.w * ({r}.i % 5)) AS wl, sum({r}.w) AS wr, min({l}.t) AS c, max({r}.t) AS d")
    for one in file.some(60, kind=["INNER", "LEFT", "RIGHT", "FULL"], key=KEYS, beside=BESIDE, sides=[("a", "b"), ("b", "a")]):
        names = dict(zip("lr", one["sides"]))
        file.query(f"SELECT {totals} FROM {{l}} {one['kind']} JOIN {{r}} ON {one['key']}{one['beside']}".format(**names))
    # Two keys take turns on one side, so that each part of the join gets half of every batch.
    for kind in ("INNER", "LEFT", "FULL"):
        file.query(f"SELECT {totals} FROM {{l}} {kind} JOIN {{r}} ON {{l}}.two = {{r}}.two".format(l="a", r="b"))
        file.query(f"SELECT {totals} FROM {{l}} {kind} JOIN {{r}} ON {{l}}.two = {{r}}.two AND {{l}}.i % 3 = {{r}}.i % 3".format(l="b", r="a"))
    # Three tables, and one with itself.
    file.query("SELECT count(*) AS n, sum(x.i * (y.i % 7) + z.i) AS h, sum(length(x.t) + length(z.t)) AS t FROM a AS x JOIN b AS y ON x.s = y.s LEFT JOIN a AS z ON y.k = z.k AND z.i < x.i")
    file.query("SELECT count(*) AS n, sum(x.i * (y.i % 7)) AS h, max(x.t || y.t) AS t FROM a AS x JOIN a AS y ON x.k = y.k AND x.i <> y.i")


def shared(file):
    """A part of a query that several others read. They ask for other rows and columns of it, and some start after others have ended. Queries of one value that run side by side need
    more memory than there is, so most of these are joins of the part with itself."""
    tables(file)
    whole = "SELECT i, k, s, t, w, few FROM a"
    parts = [whole + " WHERE few <> 7", "SELECT a.i, a.k, a.s, b.t, a.w, b.few FROM a JOIN b ON a.k = b.k", whole + " UNION ALL SELECT i, k, s, t, w, few FROM b WHERE i % 2 = 0", whole + " ORDER BY t, i LIMIT 1700",
             "SELECT i, k, s, t, w, few FROM (SELECT *, row_number() OVER (ORDER BY t, i) AS n FROM a) AS q WHERE n > 0", "SELECT min(i) AS i, k, s, max(t) AS t, sum(w) AS w, min(few) AS few FROM a GROUP BY k, s"]
    readers = ["SELECT count(*) AS n, sum(x.i * (y.i % 7)) AS h, max(x.t) AS t FROM p AS x JOIN p AS y ON x.i = y.k AND y.few < 20",
               "SELECT count(*) AS n, sum(length(t) * (i % 5)) AS t FROM p WHERE w > (SELECT avg(w) FROM p WHERE few = 3)",
               "SELECT count(*) AS n, sum(i) AS h, sum(length(t) * (i % 3)) AS t FROM p WHERE i IN (SELECT k FROM p WHERE few < 20)",
               "SELECT count(*) AS n, sum(i) AS h, sum(length(t) * (i % 3)) AS t FROM p WHERE NOT EXISTS (SELECT 1 FROM p AS y WHERE y.k = p.i AND y.w > p.w)",
               "SELECT count(*) AS n, sum(v * (few + 1)) AS h FROM (SELECT few, sum(length(t)) AS v FROM p GROUP BY few UNION ALL SELECT few, sum(length(s)) FROM p GROUP BY few UNION ALL SELECT few, -count(w) FROM p GROUP BY few)",
               "SELECT count(*) AS n, sum(length(t) * (i % 5)) AS t FROM (SELECT t, i FROM p WHERE few < 30 EXCEPT SELECT t, i FROM p WHERE k % 3 = 0)",
               "SELECT count(*) AS n, sum(length(x.t) * (y.i % 5)) AS t FROM (SELECT * FROM p WHERE i % 2 = 0) AS x JOIN (SELECT * FROM p WHERE i % 2 = 1) AS y ON x.few = y.few AND x.k < y.k",
               "SELECT count(*) AS n, sum(x.i * (y.v % 7)) AS h FROM p AS x JOIN (SELECT i, row_number() OVER (ORDER BY t, i) AS v FROM p) AS y ON x.i = y.i",
               "SELECT (SELECT sum(length(t)) FROM p WHERE k % 2 = 0) AS a, (SELECT max(t) FROM p WHERE i % 7 = 1) AS b",
               "SELECT (SELECT count(*) FROM (SELECT t FROM p LIMIT 10)) AS a, (SELECT sum(length(t) * (i % 5)) FROM p) AS b"]
    for one in file.some(36, part=parts, reader=readers):
        file.query(f"WITH p AS MATERIALIZED ({one['part']}) {one['reader']}")
    # One shared part reads another one.
    file.query(f"WITH p AS MATERIALIZED ({parts[0]}), q AS MATERIALIZED (SELECT i, t, row_number() OVER (ORDER BY t, i) AS n FROM p WHERE few <> 3) "
               "SELECT count(*) AS n, sum(x.n * (y.n % 7)) AS h, sum(length(p.s)) AS s FROM q AS x JOIN q AS y ON x.n = y.n + 1 JOIN p ON p.i = x.i")


def widths(file):
    """Decimals of up to 18 digits take 4 or 8 bytes in a Parquet file, and stay so until the end. Those of a table take 16. Small files and a table bring both into what one step writes to disk."""
    n = 2000
    rows = [(i, None if i % 13 == 0 else f"key {i * 7919 % 750}", None if i % 11 == 0 else Decimal(i * 7919 % 200003 - 100000).scaleb(-2), Decimal((i * 104729 % 750 - 300) * 10**9).scaleb(-3)) for i in range(n)]
    file.parquet("p", pa.table(dict(zip("isde", zip(*rows))), pa.schema([("i", pa.int32()), ("s", pa.string()), ("d", pa.decimal128(9, 2)), ("e", pa.decimal128(17, 3))])), files=20, store_decimal_as_integer=True)
    file.statement("CREATE TABLE t AS SELECT (i + 2000)::INTEGER AS i, CASE WHEN i % 17 > 0 THEN 'key ' || (i * 104729 % 750) END AS s, CASE WHEN i % 7 > 0 THEN (i * 104729 % 200003 - 100000) * 0.01 END::DECIMAL(9, 2) AS d, "
                   "((i * 7919 % 750 - 300) * 1000000)::DECIMAL(17, 3) AS e FROM range(2000) AS r(i)")
    both = "(SELECT * FROM p WHERE i % 2 = 0 UNION ALL SELECT * FROM t UNION ALL SELECT * FROM p WHERE i % 2 = 1)"
    totals = "count(*) AS n, sum(x.d * (coalesce(y.i, 3) % 7)) AS d, sum(x.e * (coalesce(y.i, 3) % 5)) AS e, sum(y.d * (coalesce(x.i, 3) % 7)) AS f, min(y.e) AS g, max(x.d) AS h, count(x.d) AS c"
    for one in file.some(16, kind=["INNER", "LEFT", "RIGHT", "FULL"], key=["x.s = y.s", "x.e = y.e", "x.d = y.d", "x.e = y.e AND x.d < y.d"], sides=[(both, both), (both, "t"), ("p", both), ("t", both)]):
        file.query(f"SELECT {totals} FROM {one['sides'][0]} AS x {one['kind']} JOIN {one['sides'][1]} AS y ON {one['key']}")
    file.query(f"SELECT count(*) AS n, sum(c * (e + 1)) AS h, sum(d) AS d FROM (SELECT e, count(*) AS c, sum(d) AS d FROM {both} GROUP BY e)")
    file.query(f"SELECT count(*) AS n, sum(c * (coalesce(d, 7) + 1)) AS h, sum(e) AS e FROM (SELECT d, s, count(*) AS c, max(e) AS e FROM {both} GROUP BY d, s)")
    for order in ("d, i", "e DESC, i", "s, d, i"):
        file.query(f"SELECT sum(r * (d + 1)) AS a, sum(r * e) AS b, max(v) AS v, sum(v) AS w FROM (SELECT d, e, row_number() OVER (ORDER BY {order}) AS r, lag(d, 3) OVER (ORDER BY {order}) AS v FROM {both})")
    file.query(f"WITH p2 AS MATERIALIZED (SELECT i, s, d, e FROM {both} WHERE i % 5 > 0) SELECT count(*) AS n, sum(x.d * (y.i % 7)) AS d, sum(y.e * (x.i % 5)) AS e FROM p2 AS x JOIN p2 AS y ON x.s = y.s AND x.i < y.i")


FILES = {"joins": joins, "shared": shared, "widths": widths}
