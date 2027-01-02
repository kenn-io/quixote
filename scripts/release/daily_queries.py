"""daily_queries.py OLD NEW [--only PATTERN]: what people do every day, with two releases.

OLD and NEW are the Pythons of two environments, each with a release, PyArrow and numpy. The published benchmarks have few kinds of queries. They
did not show that counts of few short texts took twice as long in 0.10.0. This has more than 230 small ones: groups, distinct rows, sorts,
conditions, joins and windows. Each runs over 100,000 rows and over 1 or 5 million, from Arrow, from stored tables and from Parquet files, with
1, 4 and 16 threads. distinct_counts.py beside it has count(DISTINCT) alone.

Both releases run at the same time in processes of their own and take each case in turns, so that other work on the machine hits both. A case is
slower if its best time and its processor time both are, in three tries. A process can have bad luck with where its memory lies, and keeps it. So
at the end each of these cases is tried twice more in new processes, and counts only if it is slower there too. It ends with 1 then, or if an
answer differs. A query that waits for something takes longer without more processor time. So the worst case by the clock alone is named as well.

The rows of both answers are compared, in their order if the query has one, and a DOUBLE may differ in its last digits. That is done for the first
run of each case, and for the last run of each try if it has at most 100,000 rows. Of a LIMIT without an order only the number of rows counts.

What it cannot see: a loss of less than about a fifth in a single case, limits on memory, several files, writing files, and a wrong answer that
both releases give.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time

SIZES = {"small": 100_000, "middle": 1_000_000, "large": 5_000_000}
GROUPS = (10, 1_000, 50_000, 1_000_000)
SOURCES = ("arrow", "stored", "parquet")
THREADS = (1, 4, 16)
WORSE = 1.15
CLOCK = 5  # So many of the cases that are slower only by the clock are tried again.
FEW_ROWS = 100_000
ENOUGH = 8.0  # ms. A shorter query runs several times for one measurement.


def queries() -> list[tuple[str, str, str]]:
    """A name, the sizes that it runs with, and the statement. T is the table, U another one with the same ids, and D1000 has a row for each of 1,000 keys."""
    out = []

    def add(name: str, sql: str, sizes: str = "small large") -> None:
        out.append((name, sizes, sql))

    for g in GROUPS:
        for kind, key in (("number", f"k{g}"), ("sparse number", f"p{g}"), ("short text", f"s{g}"), ("long text", f"l{g}")):
            add(f"group by {kind}, {g:,}: count and sum", f"SELECT {key}, count(*) AS n, sum(v) AS s FROM T GROUP BY {key}", "small large" if g < 1_000_000 else "middle")
            add(f"distinct {kind}, {g:,}", f"SELECT DISTINCT {key} FROM T", "small large" if g < 1_000_000 else "middle")
        add(f"group by number, {g:,}: avg, min, max", f"SELECT k{g}, avg(x) AS a, min(v) AS b, max(v) AS c FROM T GROUP BY k{g}", "small large" if g < 1_000_000 else "middle")
        for order, letter in (("in turn", "t"), ("in order", "o")):
            add(f"group by number {order}, {g:,}: count and sum", f"SELECT k{letter}{g}, count(*) AS n, sum(v) AS s FROM T GROUP BY k{letter}{g}", "small large" if g < 1_000_000 else "middle")
    for g in (1_000, 50_000):
        for order, letter in (("in turn", "t"), ("in order", "o")):
            add(f"group by short text {order}, {g:,}: count and sum", f"SELECT s{letter}{g}, count(*) AS n, sum(v) AS s FROM T GROUP BY s{letter}{g}")
            add(f"distinct short text {order}, {g:,}", f"SELECT DISTINCT s{letter}{g} FROM T")
        add(f"group by short text, {g:,}: avg, min, max", f"SELECT s{g}, avg(x) AS a, min(v) AS b, max(v) AS c FROM T GROUP BY s{g}")
    add("group by text, 10: count alone", "SELECT s10, count(*) AS n FROM T GROUP BY s10")
    add("group by number, 1,000: count alone", "SELECT k1000, count(*) AS n FROM T GROUP BY k1000")
    add("group by INTEGER, 1,000", "SELECT i1000, count(*) AS n, sum(v) AS s FROM T GROUP BY i1000")
    add("group by date, 1,000", "SELECT day, count(*) AS n, sum(v) AS s FROM T GROUP BY day")
    add("group by month", "SELECT date_trunc('month', day) AS m, count(*) AS n, sum(x) AS s FROM T GROUP BY 1")
    add("group by year", "SELECT year(day) AS y, avg(x) AS a FROM T GROUP BY 1")
    add("group by key with NULLs", "SELECT kn, count(*) AS n, sum(vn) AS s FROM T GROUP BY kn")
    add("group by text with NULLs", "SELECT sn, count(*) AS n, sum(vn) AS s FROM T GROUP BY sn")
    add("group by BOOLEAN", "SELECT b, count(*) AS n, sum(v) AS s FROM T GROUP BY b")
    add("group by part of a text", "SELECT substr(s1000, 1, 5) AS p, count(*) AS n FROM T GROUP BY 1")
    add("group by upper", "SELECT upper(s1000) AS p, count(*) AS n FROM T GROUP BY 1")
    add("group by expression", "SELECT v % 100 AS p, count(*) AS n, sum(x) AS s FROM T GROUP BY 1")
    add("group with condition", "SELECT k1000, sum(x) AS s FROM T WHERE v < 300000 GROUP BY k1000")
    add("group and having", "SELECT k50000, count(*) AS n FROM T GROUP BY k50000 HAVING count(*) > 110")
    add("group and top 10", "SELECT k50000, sum(v) AS s FROM T GROUP BY k50000 ORDER BY s DESC, k50000 LIMIT 10")
    add("group text and top 10", "SELECT s50000, count(*) AS n FROM T GROUP BY s50000 ORDER BY n DESC, s50000 LIMIT 10")
    add("min and max of texts by 1,000", "SELECT k1000, min(s50000) AS a, max(s50000) AS b FROM T GROUP BY k1000")
    add("sum of DECIMAL by 1,000", "SELECT k1000, sum(m) AS a, avg(m) AS b FROM T GROUP BY k1000")
    for name, keys in (("10 and 1,000 numbers", "k10, k1000"), ("text and number", "s10, k1000"), ("two texts", "s1000, l10"), ("number and date", "k10, day"), ("many", "k1000, k50000")):
        add(f"group by two keys, {name}", f"SELECT {keys}, count(*) AS n, sum(v) AS s FROM T GROUP BY {keys}", "small large" if name != "many" else "middle")
    add("distinct two keys", "SELECT DISTINCT k10, s1000 FROM T")
    add("distinct dates", "SELECT DISTINCT day FROM T")
    add("distinct ids", "SELECT DISTINCT id FROM T", "small middle")

    for name, keys in (("number", "v"), ("number down", "v DESC"), ("DOUBLE", "x"), ("short text", "s1000000"), ("long text", "l50000"), ("two keys", "s1000, v"), ("date", "day, id")):
        add(f"sort by {name}", f"SELECT id, {keys.replace(' DESC', '').split(',')[0]} FROM T ORDER BY {keys}, id", "small middle")
        add(f"sort by {name}, first 10", f"SELECT id, {keys.replace(' DESC', '').split(',')[0]} FROM T ORDER BY {keys}, id LIMIT 10")
    add("sort by number, first 1,000", "SELECT id, v, s1000 FROM T ORDER BY v, id LIMIT 1000")
    add("sort by id in order, first 10", "SELECT seq, v FROM T ORDER BY seq DESC LIMIT 10")
    add("first 10 rows", "SELECT * FROM T LIMIT 10")

    for name, where in (("= number", "v = 777"), ("= number, 1 in 1,000", "k1000 = 7"), ("= text", "s1000 = 'n0000007'"), ("= long text", "l1000 = 'n0000007 and some more letters'"),
                        ("IN 3 numbers", "k1000 IN (5, 50, 500)"), ("IN 30 numbers", f"k1000 IN ({', '.join(str(i * 31) for i in range(30))})"), ("IN 3 texts", "s1000 IN ('n0000005', 'n0000050', 'n0000500')"),
                        ("BETWEEN numbers", "v BETWEEN 200000 AND 300000"), ("BETWEEN dates", "day BETWEEN DATE '2020-03-01' AND DATE '2020-04-30'"), ("LIKE start", "s50000 LIKE 'n00001%'"), ("LIKE middle", "s50000 LIKE '%77%'"),
                        ("LIKE end", "l1000 LIKE '%letters'"), ("<> text", "s10 <> 'n0000003'"), ("OR", "k1000 = 7 OR v < 1000"), ("AND", "k10 = 3 AND x > 0.5 AND v < 500000"), ("IS NULL", "vn IS NULL"), ("> DOUBLE", "x > 0.9")):
        add(f"where {name}: count", f"SELECT count(*) AS n FROM T WHERE {where}")
        add(f"where {name}: sum", f"SELECT sum(x) AS s, max(v) AS b FROM T WHERE {where}")
        add(f"where {name}: rows", f"SELECT id, s1000, v FROM T WHERE {where}", "small large" if "1 in" in name or "IN" in name or name in ("= number", "= text", "OR", "LIKE start") else "small middle")

    add("sum, min, max of numbers", "SELECT sum(v) AS a, min(v) AS b, max(v) AS c, count(*) AS n FROM T")
    add("sum, avg of DOUBLE", "SELECT sum(x) AS a, avg(x) AS b FROM T")
    add("sum of numbers with NULLs", "SELECT sum(vn) AS a, count(vn) AS n, avg(vn) AS b FROM T")
    add("sum of DECIMAL", "SELECT sum(m) AS a, max(m) AS b FROM T")
    add("min, max of texts", "SELECT min(s50000) AS a, max(s50000) AS b FROM T")
    add("min, max of dates", "SELECT min(day) AS a, max(day) AS b FROM T")
    add("sum of an expression", "SELECT sum(x * (1 - x)) AS a, sum(v + 1) AS b FROM T")
    add("sum with CASE", "SELECT sum(CASE WHEN k10 = 3 THEN x ELSE 0 END) AS a, count(CASE WHEN v > 500000 THEN 1 END) AS b FROM T")
    add("sum with FILTER", "SELECT sum(x) FILTER (WHERE k10 = 3) AS a, count(*) FILTER (WHERE v > 500000) AS b FROM T")
    add("count", "SELECT count(*) AS n FROM T")
    add("length of texts", "SELECT sum(length(l1000)) AS a FROM T")
    add("new columns", "SELECT id, x * 2 + v AS y, s1000 || '!' AS t, CAST(v AS VARCHAR) AS w FROM T", "small middle")
    add("date parts", "SELECT sum(month(day)) AS a, sum(day(day)) AS b FROM T")

    for g in (1_000, 50_000, 1_000_000):
        for kind, key, other in (("number", f"k{g}", "k"), ("sparse number", f"p{g}", "p"), ("short text", f"s{g}", "s")):
            size = "small large" if g < 1_000_000 else "middle"
            add(f"join with {g:,} rows by {kind}", f"SELECT count(*) AS n, sum(d.w) AS s FROM T JOIN D{g} AS d ON T.{key} = d.{other}", size)
            add(f"left join with {g:,} rows by {kind}", f"SELECT count(*) AS n, sum(d.w) AS s, sum(v) AS v FROM T LEFT JOIN D{g} AS d ON T.{key} = d.{other} AND d.w < 500", size)
            add(f"join with a part of {g:,} rows by {kind}", f"SELECT count(*) AS n, sum(x) AS s FROM T JOIN D{g} AS d ON T.{key} = d.{other} WHERE d.w < 50", size)
            add(f"IN with {g:,} rows by {kind}", f"SELECT count(*) AS n, sum(x) AS s FROM T WHERE {key} IN (SELECT {other} FROM D{g} WHERE w < 300)", size)
            add(f"NOT EXISTS with {g:,} rows by {kind}", f"SELECT count(*) AS n, sum(x) AS s FROM T WHERE NOT EXISTS (SELECT 1 FROM D{g} AS d WHERE d.{other} = T.{key} AND d.w < 300)", size)
    add("NOT IN with 1,000 rows", "SELECT count(*) AS n FROM T WHERE k1000 NOT IN (SELECT k FROM D1000 WHERE w < 300)")
    add("join and group by its name", "SELECT d.name, count(*) AS n, sum(v) AS s FROM T JOIN D1000 AS d ON T.k1000 = d.k GROUP BY d.name")
    add("join of three", "SELECT d.name, sum(v) AS s FROM T JOIN D1000 AS d ON T.k1000 = d.k JOIN D50000 AS e ON T.k50000 = e.k WHERE e.w < 500 GROUP BY d.name")
    add("join that returns rows", "SELECT id, v, d.name FROM T JOIN D50000 AS d ON T.k50000 = d.k WHERE d.w < 20")
    add("join by two keys", "SELECT count(*) AS n, sum(T.v) AS s FROM T JOIN U ON T.id = U.id AND T.k1000 = U.k1000", "small middle")
    for kind, key in (("number", "id"), ("text", "tid")):
        add(f"join of two large by {kind}", f"SELECT count(*) AS n, sum(U.v) AS s FROM T JOIN U ON T.{key} = U.{key}", "small middle")
        add(f"left join of two large by {kind}", f"SELECT count(*) AS n, sum(U.v) AS s FROM T LEFT JOIN U ON T.{key} = U.{key} AND U.v < 300000", "small middle")
        add(f"IN of two large by {kind}", f"SELECT count(*) AS n FROM T WHERE {key} IN (SELECT {key} FROM U WHERE v < 300000)", "small middle")
        add(f"NOT EXISTS of two large by {kind}", f"SELECT count(*) AS n FROM T WHERE NOT EXISTS (SELECT 1 FROM U WHERE U.{key} = T.{key} AND U.v < 300000)", "small middle")

    add("row_number by 1,000", "SELECT id, row_number() OVER (PARTITION BY k1000 ORDER BY v, id) AS n FROM T", "small middle")
    add("row_number by text", "SELECT id, row_number() OVER (PARTITION BY s1000 ORDER BY v, id) AS n FROM T", "small middle")
    add("row_number of all", "SELECT id, row_number() OVER (ORDER BY v, id) AS n FROM T", "small middle")
    add("running sum by 1,000", "SELECT id, sum(v) OVER (PARTITION BY k1000 ORDER BY id) AS n FROM T", "small middle")
    add("running sum by 50,000", "SELECT id, sum(v) OVER (PARTITION BY k50000 ORDER BY id) AS n FROM T", "small middle")
    add("running sum of all", "SELECT seq, sum(v) OVER (ORDER BY seq) AS n FROM T", "small middle")
    add("share of a group", "SELECT id, v * 1.0 / sum(v) OVER (PARTITION BY k1000) AS n FROM T", "small middle")
    add("lag by 1,000", "SELECT id, v - lag(v) OVER (PARTITION BY k1000 ORDER BY id) AS n FROM T", "small middle")
    add("average of 7 rows", "SELECT seq, avg(x) OVER (ORDER BY seq ROWS 6 PRECEDING) AS n FROM T", "small middle")
    add("newest of each", "SELECT k1000, id FROM (SELECT k1000, id, row_number() OVER (PARTITION BY k1000 ORDER BY v DESC, id) AS n FROM T) AS t WHERE n = 1", "small middle")

    add("union all", "SELECT count(*) AS n, sum(v) AS s FROM (SELECT k1000, v FROM T WHERE k10 = 1 UNION ALL SELECT k50000, v FROM T WHERE k10 = 2) AS t")
    add("union all and group", "SELECT k, sum(v) AS s FROM (SELECT k1000 AS k, v FROM T UNION ALL SELECT k1000, id FROM T) AS t GROUP BY k")
    add("union", "SELECT k1000 FROM T UNION SELECT k10 FROM T")
    add("CTE twice", "WITH c AS (SELECT k1000 AS k, sum(v) AS s FROM T GROUP BY 1) SELECT count(*) AS n, sum(a.s) AS s FROM c AS a JOIN c AS b ON a.k = b.k WHERE a.s >= b.s")
    add("CTE against its average", "WITH c AS (SELECT k50000 AS k, sum(v) AS s FROM T GROUP BY 1) SELECT count(*) AS n FROM c WHERE s > (SELECT avg(s) FROM c)")
    add("above the average", "SELECT count(*) AS n FROM T WHERE x > (SELECT avg(x) FROM T)")
    add("store a table", "CREATE OR REPLACE TABLE stored_again AS SELECT id, k1000, s1000, v, x FROM T WHERE k10 < 5", "small middle")
    return out


def make(folder: pathlib.Path) -> None:
    """The tables, as files. All releases read the same ones."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    def save(name: str, columns: dict) -> None:
        table = pa.table(columns)
        with pa.OSFile(str(folder / f"{name}.arrow"), "wb") as sink, pa.ipc.new_file(sink, table.schema) as writer:
            writer.write_table(table, max_chunksize=1_000_000)
        pq.write_table(table, folder / f"{name}.parquet")

    def short(keys) -> pa.Array:
        different = int(keys.max()) + 1
        return pa.array([f"n{i:07d}" for i in range(different)]).take(pa.array(keys))

    def long(keys) -> pa.Array:
        different = int(keys.max()) + 1
        return pa.array([f"n{i:07d} and some more letters" for i in range(different)]).take(pa.array(keys))

    for size, rows in SIZES.items():
        random = np.random.default_rng(7)
        seq = np.arange(rows)
        ids = random.permutation(rows)
        columns = {"id": ids, "seq": seq}
        for g in GROUPS:
            keys = random.integers(0, g, rows)
            columns |= {f"k{g}": keys, f"p{g}": keys * 1_000_003, f"kt{g}": seq % g, f"ko{g}": seq * g // rows}
            if g <= 50_000 or size != "large":
                columns |= {f"s{g}": short(keys), f"l{g}": long(keys)}
        for g in (1_000, 50_000):
            columns |= {f"st{g}": short(seq % g), f"so{g}": short(seq * g // rows)}
        if size == "large":  # Only to sort by it.
            columns["s1000000"] = short(columns["k1000000"])
        else:
            columns["tid"] = short(ids)
        v = random.integers(0, 1_000_000, rows)
        none = random.random(rows) < 0.1
        columns |= {"v": v, "x": random.random(rows), "i1000": pa.array(columns["k1000"].astype("int32")), "b": pa.array(v % 3 == 0),
                    "day": pa.array((18262 + random.integers(0, 1000, rows)).astype("int32")).cast(pa.date32()),
                    "vn": pa.array(v, mask=none), "kn": pa.array(columns["k1000"], mask=none), "sn": pa.array(short(columns["k1000"]).to_numpy(zero_copy_only=False), mask=none),
                    "m": pa.array(v).cast(pa.decimal128(20, 0)).cast(pa.decimal128(22, 2))}
        save(size, columns)
        if size != "large":
            other = random.permutation(rows)
            at = np.argsort(ids)
            save(f"{size}_other", {"id": other, "tid": short(other), "k1000": columns["k1000"][at[other]], "v": random.integers(0, 1_000_000, rows)})
    for g in (1_000, 50_000, 1_000_000):
        random = np.random.default_rng(8)
        keys = random.permutation(g)
        save(f"d{g}", {"k": keys, "p": keys * 1_000_003, "s": short(keys), "w": random.integers(0, 1000, g), "name": long(keys % 1000)})


def same_rows(old, new, ordered: bool) -> bool:
    """Whether two tables of PyArrow have the same rows, in the same order if that matters."""
    import pyarrow as pa
    import pyarrow.compute as pc

    def plain(table: pa.Table) -> pa.Table:
        columns = []
        for column in table.columns:
            kind = column.type.value_type if pa.types.is_dictionary(column.type) else column.type
            if pa.types.is_string(kind) or pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
                column = column.cast(pa.large_string())
            columns.append(column)
        return pa.table(columns, names=[str(i) for i in range(len(columns))])

    if old.num_rows != new.num_rows or old.column_names != new.column_names:
        return False
    old, new = plain(old), plain(new)
    if old.schema.types != new.schema.types:
        return False
    real = [str(i) for i, kind in enumerate(old.schema.types) if pa.types.is_floating(kind)]
    if not ordered and old.num_rows > 1:
        # By the exact columns first, because the last digits of a DOUBLE must not decide about the order.
        keys = [(name, "ascending") for name in [*(n for n in old.column_names if n not in real), *real]]
        old, new = old.sort_by(keys), new.sort_by(keys)
    for name in old.column_names:
        a, b = old[name], new[name]
        if name not in real:
            if not a.equals(b):
                return False
            continue
        if not pc.is_null(a).equals(pc.is_null(b)):
            return False
        # Everything is within a billionth of an infinity, so only two finite numbers may differ a little.
        most = pc.multiply(1e-9, pc.max_element_wise(pc.abs(a), pc.abs(b)))
        little = pc.and_(pc.and_(pc.is_finite(a), pc.is_finite(b)), pc.less_equal(pc.abs(pc.subtract(a, b)), most))
        equal = pc.or_(pc.equal(a, b), pc.and_(pc.is_nan(a), pc.is_nan(b)))
        if pc.all(pc.or_(equal, little)).as_py() is False:
            return False
    return True


def work(folder: pathlib.Path) -> None:
    """One release: takes a case from each line of the input and prints its best time, its processor time, and how many rows it has or its error."""
    import pyarrow as pa
    import quixote as qe

    print(json.dumps(qe.__version__), flush=True)
    names = [*SIZES, *(f"{size}_other" for size in SIZES if size != "large"), "d1000", "d50000", "d1000000"]
    runtime = session = None
    now = None
    there: set[str] = set()

    for line in sys.stdin:
        sql, source, threads, times, answer = json.loads(line)
        if now != (source, threads):
            if session:
                session.close()
                runtime.close()
            now = (source, threads)
            runtime = qe.Runtime(cpu_threads=threads)
            session = qe.Session(runtime)
            there.clear()
        for name in names:
            if name in there or not re.search(rf"\b{name}\b", sql):
                continue
            there.add(name)
            if source == "parquet":
                session.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{folder / name}.parquet')")
                continue
            table = pa.ipc.open_file(pa.memory_map(str(folder / f"{name}.arrow"))).read_all()
            session.register(name if source == "arrow" else "from_arrow", table)
            if source == "stored":
                session.execute(f"CREATE TABLE {name} AS SELECT * FROM from_arrow")
        best = processor = float("inf")
        try:
            stores = sql.startswith("CREATE")
            run = (lambda: session.execute(sql)) if stores else (lambda: session.sql(sql).collect())
            for _ in range(1 if not times else 3):
                wall, cpu = time.perf_counter(), time.process_time()
                for _ in range(times or 1):
                    result = run()
                best, processor = min(best, time.perf_counter() - wall), min(processor, time.process_time() - cpu)
                if best > 0.4:
                    break
            rows = (session.sql("SELECT * FROM stored_again").collect() if stores else result).to_arrow()
            found: int | str = rows.num_rows
            if not times or rows.num_rows <= FEW_ROWS:
                with pa.OSFile(answer, "wb") as sink, pa.ipc.new_file(sink, rows.schema) as writer:
                    writer.write_table(rows)
        except Exception as error:  # An old release does not know all of SQL.
            best = processor = 0.0
            found = f"{type(error).__name__}: {error}"[:160]
        print(json.dumps((best * 1000 / (times or 1), processor * 1000 / (times or 1), found)), flush=True)


def judge() -> None:
    """Takes the files with two answers and whether their order matters from each line of the input, and prints whether they are the same."""
    import pyarrow as pa

    for line in sys.stdin:
        old, new, ordered = json.loads(line)
        print(json.dumps(same_rows(*(pa.ipc.open_file(pa.memory_map(path)).read_all() for path in (old, new)), ordered)), flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("old")
    parser.add_argument("new")
    parser.add_argument("--only", default="", help="a pattern for the names of the cases, such as 'join.*stored'")
    parser.add_argument("--save", type=pathlib.Path, help="a file for all times")
    parser.add_argument("--folder", type=pathlib.Path, help="for the tables, about 4 GB; they stay there and are used again")
    options = parser.parse_args()
    with tempfile.TemporaryDirectory() as temporary:
        folder = options.folder or pathlib.Path(temporary)
        if not (folder / "done").exists():
            folder.mkdir(exist_ok=True)
            subprocess.run([options.new, "-I", __file__, "make", folder], check=True)
            (folder / "done").touch()
        return compare(folder, options)


def slower(old: tuple, new: tuple) -> tuple[bool, bool]:
    """Whether the new release was slower in one try, by the clock and the processor, and by the clock alone."""
    clock = new[0] > WORSE * old[0]
    return clock and new[1] > WORSE * old[1], clock


class Releases:
    """A process for the old release, one for the new, and one that compares their answers."""

    def __init__(self, folder: pathlib.Path, options: argparse.Namespace) -> None:
        def start(python: str, *what) -> subprocess.Popen:
            return subprocess.Popen([python, "-I", __file__, *what], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

        self.sides = [start(python, "work", folder) for python in (options.old, options.new)]
        self.judge = start(options.new, "judge")
        self.answers = [str(folder / f"answer-{os.getpid()}-{name}.arrow") for name in ("old", "new")]
        self.names = [self.hear(side) for side in self.sides]
        self.turn = 0

    @staticmethod
    def hear(side: subprocess.Popen) -> object:
        return json.loads(side.stdout.readline())

    def ask(self, *case) -> list[tuple]:
        self.turn += 1
        out: list = [(), ()]
        for i in (0, 1) if self.turn % 2 else (1, 0):
            print(json.dumps((*case, self.answers[i])), file=self.sides[i].stdin, flush=True)
            out[i] = tuple(self.hear(self.sides[i]))
        return out

    def same(self, ordered: bool) -> bool:
        print(json.dumps((*self.answers, ordered)), file=self.judge.stdin, flush=True)
        return bool(self.hear(self.judge))

    def wrong(self, sql: str, times: int, old: int | str, new: int | str, worked: bool) -> str:
        """What is wrong with the two answers, if anything. An old release does not know all of SQL, but if it `worked` before, it may not fail now."""
        if isinstance(new, str):
            return f"the new release fails with {new}"
        if isinstance(old, str):
            return f"the old release fails with {old}, and did not before" if worked else ""
        if old != new:
            return f"{old:,} and {new:,} rows"
        ordered = bool(re.search(r"ORDER BY [^()]*$", sql))
        if (times and new > FEW_ROWS) or (not ordered and re.search(r" LIMIT \d+$", sql)):
            return ""
        return "" if self.same(ordered) else "other rows"

    def measure(self, *case, tries: int = 3, worked: bool = False) -> tuple[list, bool, bool, str]:
        """The best times of both, whether the new one was slower in each try, whether it was so by the clock alone, and what is wrong with its answers."""
        first = self.ask(*case, 0)
        nothing = [list(x[:2]) for x in first]
        if (wrong := self.wrong(case[0], 0, first[0][2], first[1][2], worked)) or isinstance(first[0][2], str):
            return nothing, False, False, wrong
        rows: list = []
        both = clock = True
        times = min(50, max(1, math.ceil(ENOUGH / max(0.05, min(wall for wall, *_ in first)))))
        while clock and len(rows) < tries:
            old, new = self.ask(*case, times)
            if wrong := self.wrong(case[0], times, old[2], new[2], True):
                return nothing, False, False, wrong
            rows.append((old, new))
            both_now, clock = slower(old, new)
            both = both and both_now
        return [[min(row[i][k] for row in rows) for k in (0, 1)] for i in (0, 1)], both, clock, ""

    def close(self) -> None:
        for side in (*self.sides, self.judge):
            side.stdin.close()
            side.wait()
        for answer in self.answers:
            pathlib.Path(answer).unlink(missing_ok=True)


def ratio(case: dict) -> float:
    return case["times"][1][0] / case["times"][0][0]


def line(case: dict) -> str:
    (wall, cpu), (wall_now, cpu_now) = case["times"]
    return f"x{wall_now / wall:.2f}  {case['name']}: {wall:.2f} and {wall_now:.2f} ms, processor {cpu:.2f} and {cpu_now:.2f}\n       {case['run'][0]}"


def confirm(start, cases: list[dict]) -> None:
    """Tries each case in two pairs of new processes, and keeps what is true in all of them. `start` begins a pair."""
    for case in cases:
        for _ in range(2):
            releases = start()
            times, both, clock, wrong = releases.measure(*case["run"], tries=2, worked=True)
            releases.close()
            case["slower"] &= both
            case["clock"] &= clock
            case["wrong"] = case["wrong"] or wrong
            if wrong or not clock:
                break
            case["times"] = [[min(a, b) for a, b in zip(x, y, strict=True)] for x, y in zip(case["times"], times, strict=True)]


def report(cases: list[dict], first: int) -> int:
    """Prints what is left of the cases, of which `first` were slower at first, and returns the exit status."""
    compared = [case for case in cases if case["wrong"] or case["times"][0][0]]  # The old release cannot run the others.
    bad = [case for case in cases if case["wrong"]]
    worst = sorted((case for case in cases if case["slower"]), key=ratio, reverse=True)
    waits = sorted((case for case in cases if case["clock"] and not case["slower"] and case.get("again")), key=ratio, reverse=True)
    print(f"\n{len(worst)} of {len(compared)} cases are slower, and {len(bad)} wrong. {first - len(worst)} others were slower only in one process."
          + f" The old release cannot run {len(cases) - len(compared)} more." * (len(compared) < len(cases)))
    for case in bad:
        print(f"WRONG  {case['name']}: {case['wrong']}\n       {case['run'][0]}")
    for case in worst:
        print(line(case))
    for case in waits[:1]:
        print(f"By the clock alone, the worst is\n{line(case)}")
    ratios = sorted(ratio(case) for case in compared if not case["wrong"])
    if ratios:
        print(f"The middle case takes {ratios[len(ratios) // 2]:.2f} times as long, one in ten less than {ratios[len(ratios) // 10]:.2f}, and one in ten more than {ratios[-1 - len(ratios) // 10]:.2f}.")
    return int(bool(worst or bad or not compared))


def compare(folder: pathlib.Path, options: argparse.Namespace) -> int:
    releases = Releases(folder, options)
    print(f"Everyday queries, {releases.names[0]} and {releases.names[1]}", flush=True)
    cases = []
    for source in SOURCES:
        for threads in THREADS:
            began, before = time.perf_counter(), len(cases)
            for name, sizes, statement in queries():
                for size in sizes.split():
                    title = f"{name}, {SIZES[size]:,} rows, {source}, {threads} threads"
                    if not re.search(options.only, title):
                        continue
                    sql = statement
                    for word, table in (("FROM T", f"FROM {size} AS T"), ("JOIN U", f"JOIN {size}_other AS U"), ("FROM U", f"FROM {size}_other AS U"), (" D1", " d1"), (" D5", " d5")):
                        sql = sql.replace(word, table)
                    times, both, clock, wrong = releases.measure(sql, source, threads)
                    cases.append({"name": title, "run": (sql, source, threads), "times": times, "slower": both, "clock": clock, "wrong": wrong})
                    if wrong:
                        print(f"WRONG  {title}: {wrong}", flush=True)
            print(f"{source}, {threads} threads: {len(cases) - before} cases in {time.perf_counter() - began:.0f} s", flush=True)
    releases.close()
    if options.save:
        options.save.write_text(json.dumps(cases))
    first = [case for case in cases if case["slower"]]
    waits = sorted((case for case in cases if case["clock"] and not case["slower"]), key=ratio, reverse=True)[:CLOCK]
    for case in first + waits:
        case["again"] = True
    confirm(lambda: Releases(folder, options), first + waits)
    return report(cases, len(first))


if __name__ == "__main__":
    if sys.argv[1:2] == ["work"]:
        sys.exit(work(pathlib.Path(sys.argv[2])))
    if sys.argv[1:] == ["judge"]:
        sys.exit(judge())
    if sys.argv[1:2] == ["make"]:
        sys.exit(make(pathlib.Path(sys.argv[2])))
    sys.exit(main())
