"""changed_queries.py OLD NEW TABLES [--threads 8] [--parallel 1]: ordinary changes of a question and of its tables, with two releases.

OLD and NEW are the Pythons of two environments, each with a release, PyArrow and numpy. TABLES are those of benchmarks/tpch/generate.py at scale
factor 1. A benchmark asks each question in one way and over one set of files. So an engine can be fast for these and fall off when somebody puts
a condition outside of a view, or has keys with gaps. This asks about twenty questions in several ways each, over the tables as they are, with the
rows in random order, with keys that have large gaps or are DECIMAL(38,0), and with one NULL in a hundred values.

Both releases take each query in turns. It is slower if the best time and the best processor time both are, by more than 30 %, in three tries and
then in new processes as well. All ways of asking a question must give the same answer, and both releases the same one. Only what is slower, wrong
or refused is printed, and then it ends with 1. With --parallel 3, for three forms of the tables at once, and 24 free processors it takes two to
three minutes.

What it cannot see: a loss of less than a third in a single query, limits on memory, several files, and a wrong answer that both releases give in
each way of asking.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import decimal
import json
import pathlib
import subprocess
import sys
import tempfile
import time

FORMS = ("as they are", "random order", "keys with gaps", "DECIMAL keys", "1 % NULLs")
KEYS = {"l_orderkey", "l_partkey", "l_suppkey", "o_orderkey", "o_custkey", "c_custkey", "p_partkey", "s_suppkey", "ps_partkey", "ps_suppkey"}
UNIQUE = {"o_orderkey", "c_custkey", "p_partkey", "s_suppkey"}
COLUMNS = {
    "lineitem": ["l_orderkey", "l_partkey", "l_suppkey", "l_linenumber", "l_quantity", "l_extendedprice", "l_discount", "l_shipdate", "l_receiptdate", "l_returnflag", "l_shipmode", "l_shipinstruct"],
    "orders": ["o_orderkey", "o_custkey", "o_orderdate", "o_totalprice", "o_orderpriority"],
    "customer": ["c_custkey", "c_nationkey", "c_name"],
    "part": ["p_partkey", "p_name", "p_brand", "p_size"],
    "supplier": ["s_suppkey", "s_nationkey", "s_acctbal"],
    "partsupp": ["ps_partkey", "ps_suppkey", "ps_supplycost"],
    "nation": ["n_nationkey", "n_name", "n_regionkey"],
    "region": ["r_regionkey", "r_name"],
}
ROWS_IN_A_GROUP = 65_536  # Of Parquet files, as in those of the generator.
# With NULL in a key or a name, these ask for something else than the other ways of their question.
OTHERWISE_WITH_NULLS = {
    ("a join by a text", "by number"),
    ("no partner", "NOT IN"), ("the last order of each customer", "arg_max"), ("the last order of each customer", "join with max"),
    ("the last order of each customer", "NOT EXISTS"), ("above the average", "window"),
}
WORSE = 1.3
LEAST_MS = 3


def questions() -> dict[str, dict[str, str]]:
    """For each question the ways to ask it. All of them have the same answer, but for OTHERWISE_WITH_NULLS."""
    lines = "SELECT count(*) AS n, sum(l_extendedprice) AS s FROM "
    early = "o_orderdate < DATE '1992-06-01'"
    five = "l_orderkey = o_orderkey AND o_custkey = c_custkey AND c_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'ASIA'"
    customers = "SELECT count(*) AS n FROM customer "
    modes = "sum(CASE WHEN l_shipmode = '{}' THEN l_quantity {}END)"
    last = "SELECT count(*) AS n, sum(o_totalprice) AS s FROM "
    few_parts = "p_brand = 'Brand#11' AND p_size < 10"
    weights = "(VALUES ('AIR', 1), ('MAIL', 2)) AS v(m, weight)"
    weighted = "SELECT count(*) AS n, sum(weight * l_extendedprice) AS s, sum(s_acctbal) AS a FROM"
    named = "(SELECT c_name AS name FROM customer WHERE c_nationkey < 5) AS f"
    out = {
        "two tables": {
            "comma": f"{lines} lineitem, orders WHERE l_orderkey = o_orderkey AND {early}",
            "JOIN": f"{lines} lineitem JOIN orders ON l_orderkey = o_orderkey AND {early}",
            "the other first": f"{lines} orders JOIN lineitem ON o_orderkey = l_orderkey WHERE {early}",
            "WITH": f"WITH o AS (SELECT * FROM orders WHERE {early}) {lines} lineitem JOIN o ON l_orderkey = o_orderkey",
            "LEFT JOIN": f"{lines} lineitem LEFT JOIN orders ON l_orderkey = o_orderkey WHERE {early}",
            "IN": f"{lines} lineitem WHERE l_orderkey IN (SELECT o_orderkey FROM orders WHERE {early})",
            "EXISTS": f"{lines} lineitem WHERE EXISTS (SELECT * FROM orders WHERE o_orderkey = l_orderkey AND {early})",
            "count > 0": f"{lines} lineitem WHERE (SELECT count(*) FROM orders WHERE o_orderkey = l_orderkey AND {early}) > 0",
        },
        "five tables": {
            "small first": f"{lines} region, nation, customer, orders, lineitem WHERE {five}",
            "large first": f"{lines} lineitem, orders, customer, nation, region WHERE {five}",
            "mixed": f"{lines} customer, lineitem, region, orders, nation WHERE {five}",
            "IN in IN": f"{lines} lineitem WHERE l_orderkey IN (SELECT o_orderkey FROM orders WHERE o_custkey IN (SELECT c_custkey FROM customer WHERE c_nationkey IN "
                        "(SELECT n_nationkey FROM nation WHERE n_regionkey IN (SELECT r_regionkey FROM region WHERE r_name = 'ASIA'))))",
        },
        "two sides and one condition": {
            order: f"{lines} {tables} WHERE l_partkey = p_partkey AND l_suppkey = s_suppkey AND p_name LIKE '%green%'"
            for order, tables in (("large first", "lineitem, part, supplier"), ("small first", "supplier, part, lineitem"))
        },
        "a join by a text": {
            "by number": f"{last} orders JOIN customer ON o_custkey = c_custkey WHERE c_nationkey < 5",
            "text above number": f"{last} orders JOIN customer ON o_custkey = c_custkey JOIN {named} ON c_name = name",
            "text below number": f"{last} orders JOIN (SELECT c_custkey FROM customer JOIN {named} ON c_name = name) AS c ON o_custkey = c_custkey",
            "text, number, text": f"{last} orders JOIN customer ON o_custkey = c_custkey JOIN {named} ON c_name = name JOIN nation ON c_nationkey = n_nationkey "
                                  "JOIN (SELECT n_name AS again FROM nation) AS m ON n_name = again",
            "IN by text": f"{last} orders JOIN customer ON o_custkey = c_custkey WHERE c_name IN (SELECT name FROM {named})",
        },
        # The values of both small tables are used. If a query only asks for a partner, the engine does not join at all.
        "a join by a text and one by a number": {
            "conditions": "SELECT count(*) AS n, sum(CASE l_shipmode WHEN 'AIR' THEN 1 ELSE 2 END * l_extendedprice) AS s, sum(s_acctbal) AS a FROM lineitem JOIN supplier ON l_suppkey = s_suppkey "
                          "WHERE s_nationkey = 3 AND l_shipmode IN ('AIR', 'MAIL')",
            "number first": f"{weighted} lineitem JOIN supplier ON l_suppkey = s_suppkey JOIN {weights} ON l_shipmode = m WHERE s_nationkey = 3",
            "text first": f"{weighted} lineitem JOIN {weights} ON l_shipmode = m JOIN supplier ON l_suppkey = s_suppkey WHERE s_nationkey = 3",
            "small ones first": f"{weighted} {weights}, supplier, lineitem WHERE l_shipmode = m AND l_suppkey = s_suppkey AND s_nationkey = 3",
            "subquery": f"{weighted} (SELECT * FROM lineitem JOIN supplier ON l_suppkey = s_suppkey WHERE s_nationkey = 3) AS x JOIN {weights} ON l_shipmode = m",
        },
        "no partner": {
            "NOT EXISTS": customers + "WHERE NOT EXISTS (SELECT * FROM orders WHERE o_custkey = c_custkey)",
            "NOT IN": customers + "WHERE c_custkey NOT IN (SELECT o_custkey FROM orders)",
            "LEFT JOIN": customers + "LEFT JOIN orders ON o_custkey = c_custkey WHERE o_custkey IS NULL",
            "EXCEPT": "SELECT count(*) AS n FROM (SELECT c_custkey FROM customer EXCEPT SELECT o_custkey FROM orders) AS x",
        },
        "one year": {
            way: f"{lines} lineitem WHERE {where}" for way, where in {
                "two comparisons": "l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'",
                "BETWEEN": "l_shipdate BETWEEN DATE '1994-01-01' AND DATE '1994-12-31'",
                "NOT": "NOT (l_shipdate < DATE '1994-01-01' OR l_shipdate > DATE '1994-12-31')",
                "timestamps": "l_shipdate >= TIMESTAMP '1994-01-01' AND l_shipdate < TIMESTAMP '1995-01-01'",
                "extract": "extract(year FROM l_shipdate) = 1994",
                "date + interval": "l_shipdate + INTERVAL 1 YEAR >= DATE '1995-01-01' AND l_shipdate + INTERVAL 1 YEAR < DATE '1996-01-01'",
            }.items()
        },
        "two values": {
            "IN": f"{lines} lineitem WHERE l_shipmode IN ('AIR', 'MAIL')",
            "OR": f"{lines} lineitem WHERE l_shipmode = 'AIR' OR l_shipmode = 'MAIL'",
            "upper": f"{lines} lineitem WHERE upper(l_shipmode) IN ('AIR', 'MAIL')",
            "VALUES": f"{lines} lineitem JOIN (VALUES ('AIR'), ('MAIL')) AS v(m) ON l_shipmode = m",
        },
        "an OR over two tables": {
            "function in front": f"{lines} lineitem JOIN part ON p_partkey = l_partkey WHERE upper(l_shipinstruct) = 'COLLECT COD' AND "
                                 "((p_brand = 'Brand#11' AND l_quantity < 9) OR (p_brand = 'Brand#22' AND l_quantity > 42))",
            "function in each part": f"{lines} lineitem JOIN part ON p_partkey = l_partkey WHERE (p_brand = 'Brand#11' AND l_quantity < 9 AND upper(l_shipinstruct) = 'COLLECT COD') "
                                     "OR (p_brand = 'Brand#22' AND l_quantity > 42 AND upper(l_shipinstruct) = 'COLLECT COD')",
        },
        "parts of a sum": {
            "FILTER": "SELECT l_returnflag AS f, sum(l_quantity) FILTER (WHERE l_shipmode = 'AIR') AS a, sum(l_quantity) FILTER (WHERE l_shipmode = 'MAIL') AS m FROM lineitem GROUP BY l_returnflag",
            "CASE": f"SELECT l_returnflag AS f, {modes.format('AIR', '')} AS a, {modes.format('MAIL', '')} AS m FROM lineitem GROUP BY l_returnflag",
            "ELSE 0": f"SELECT l_returnflag AS f, {modes.format('AIR', 'ELSE 0 ')} AS a, {modes.format('MAIL', 'ELSE 0 ')} AS m FROM lineitem GROUP BY l_returnflag",
            "groups first": "SELECT f, sum(CASE WHEN k = 'AIR' THEN q END) AS a, sum(CASE WHEN k = 'MAIL' THEN q END) AS m FROM "
                            "(SELECT l_returnflag AS f, l_shipmode AS k, sum(l_quantity) AS q FROM lineitem GROUP BY l_returnflag, l_shipmode) AS g GROUP BY f",
        },
        "sums of products": {"one": "SELECT l_returnflag AS f, sum(l_extendedprice * (1 - l_discount)) AS s, avg(l_discount) AS d, count(*) AS n FROM lineitem GROUP BY l_returnflag"},
        "different values": {
            "DISTINCT": "SELECT count(*) AS n FROM (SELECT DISTINCT o_custkey FROM orders WHERE o_custkey IS NOT NULL) AS x",
            "GROUP BY": "SELECT count(*) AS n FROM (SELECT o_custkey FROM orders WHERE o_custkey IS NOT NULL GROUP BY o_custkey) AS x",
            "count(DISTINCT)": "SELECT count(DISTINCT o_custkey) AS n FROM orders",
            "UNION": "SELECT count(*) AS n FROM (SELECT o_custkey FROM orders WHERE o_custkey IS NOT NULL UNION SELECT o_custkey FROM orders WHERE o_custkey IS NOT NULL) AS x",
        },
        "suppliers of each part": {
            "alone": "SELECT count(*) AS n, sum(v) AS s FROM (SELECT ps_partkey, count(DISTINCT ps_suppkey) AS v FROM partsupp GROUP BY ps_partkey) AS g",
            "beside a sum": "SELECT count(*) AS n, sum(v) + 0 * count(w) AS s FROM (SELECT ps_partkey, count(DISTINCT ps_suppkey) AS v, sum(ps_supplycost) AS w FROM partsupp GROUP BY ps_partkey) AS g",
            "two groupings": "SELECT count(*) AS n, sum(v) AS s FROM (SELECT ps_partkey, count(ps_suppkey) AS v FROM (SELECT ps_partkey, ps_suppkey FROM partsupp GROUP BY ps_partkey, ps_suppkey) AS p GROUP BY ps_partkey) AS g",
        },
        "the last order of each customer": {
            "arg_max": "SELECT count(*) AS n, sum(p) AS s FROM (SELECT arg_max(o_totalprice, o_orderkey) AS p FROM orders GROUP BY o_custkey) AS x",
            "row_number": f"{last} (SELECT o_totalprice, row_number() OVER (PARTITION BY o_custkey ORDER BY o_orderkey DESC) AS r FROM orders) AS x WHERE r = 1",
            "DISTINCT ON": f"{last} (SELECT DISTINCT ON (o_custkey) o_custkey, o_totalprice FROM orders ORDER BY o_custkey, o_orderkey DESC) AS x",
            "join with max": f"{last} orders JOIN (SELECT o_custkey AS k, max(o_orderkey) AS m FROM orders GROUP BY o_custkey) AS x ON o_custkey = k AND o_orderkey = m",
            "max OVER": f"{last} (SELECT o_totalprice, o_orderkey, max(o_orderkey) OVER (PARTITION BY o_custkey) AS m FROM orders) AS x WHERE o_orderkey = m",
            "NOT EXISTS": f"{last} orders AS a WHERE NOT EXISTS (SELECT * FROM orders AS b WHERE b.o_custkey = a.o_custkey AND b.o_orderkey > a.o_orderkey)",
        },
        "above the average": {
            "subquery": "SELECT count(*) AS n FROM lineitem AS a WHERE l_quantity > (SELECT avg(l_quantity) FROM lineitem AS b WHERE b.l_partkey = a.l_partkey)",
            "join": "SELECT count(*) AS n FROM lineitem JOIN (SELECT l_partkey AS k, avg(l_quantity) AS a FROM lineitem GROUP BY l_partkey) AS g ON l_partkey = k WHERE l_quantity > a",
            "window": "SELECT count(*) AS n FROM (SELECT l_quantity, avg(l_quantity) OVER (PARTITION BY l_partkey) AS a FROM lineitem) AS x WHERE l_quantity > a",
        },
        "totals": {
            "ROLLUP": "SELECT l_returnflag AS a, l_shipmode AS b, sum(l_quantity) AS q FROM lineitem GROUP BY ROLLUP (l_returnflag, l_shipmode)",
            "UNION ALL": "SELECT l_returnflag AS a, l_shipmode AS b, sum(l_quantity) AS q FROM lineitem GROUP BY l_returnflag, l_shipmode UNION ALL "
                         "SELECT l_returnflag, NULL, sum(l_quantity) FROM lineitem GROUP BY l_returnflag UNION ALL SELECT NULL, NULL, sum(l_quantity) FROM lineitem",
        },
    }
    for name, condition in {"date - date": "l_receiptdate - o_orderdate > 60", "text || text": "l_shipmode || o_orderpriority <> 'AIR1-URGENT'"}.items():
        out[f"five tables and {name}"] = {
            order: f"{lines} {tables} WHERE l_orderkey = o_orderkey AND o_custkey = c_custkey AND c_nationkey = n_nationkey AND l_partkey = p_partkey AND n_name = 'PERU' AND p_brand = 'Brand#31' AND {condition}"
            for order, tables in (("small first", "nation, customer, orders, lineitem, part"), ("large first", "lineitem, orders, customer, nation, part"))
        }
    grouped = "SELECT {0}, sum(l_quantity) AS v FROM lineitem {1} GROUP BY {0}"
    numbered = "SELECT l_partkey, l_suppkey, l_shipmode, row_number() OVER (PARTITION BY {0} ORDER BY l_shipdate, l_orderkey, l_linenumber) AS v FROM lineitem {1}"
    for kind, view in (("groups", grouped), ("window", numbered)):
        for keys, where in (("l_partkey", "l_partkey = 1000"), ("l_shipmode, l_partkey", "l_shipmode = 'AIR'")):
            out[f"{kind} by {keys} and a condition on a key"] = {
                "inside": f"SELECT count(*) AS n, sum(v) AS s FROM ({view.format(keys, 'WHERE ' + where)}) AS g",
                "outside": f"SELECT count(*) AS n, sum(v) AS s FROM ({view.format(keys, '')}) AS g WHERE {where}",
            }
        out[f"{kind} and a join by the key"] = {
            "keys inside": f"SELECT count(*) AS n, sum(v) AS s FROM ({view.format('l_partkey', f'WHERE l_partkey IN (SELECT p_partkey FROM part WHERE {few_parts})')}) AS g",
            "as written": f"SELECT count(*) AS n, sum(v) AS s FROM ({view.format('l_partkey', '')}) AS g JOIN part ON p_partkey = l_partkey WHERE {few_parts}",
        }
    return out


def make(source: pathlib.Path, folder: pathlib.Path) -> None:
    """Writes the tables in each of their forms."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    def changed(table: pa.Table, form: str) -> pa.Table:
        random = np.random.default_rng(7)
        if form == "random order":
            return table.take(pa.array(random.permutation(table.num_rows)))
        columns = {}
        for name, column in zip(table.column_names, table.columns):
            if name in KEYS and form == "keys with gaps":
                column = pc.multiply(column, 1000)
            elif name in KEYS and form == "DECIMAL keys":
                column = column.cast(pa.decimal128(38, 0))
            elif name not in UNIQUE and table.num_rows > 100 and form == "1 % NULLs":
                column = pc.if_else(pa.array(random.random(table.num_rows) < 0.01), None, column)
            columns[name] = column
        return pa.table(columns)

    def write(job: tuple[str, str]) -> None:
        form, name = job
        table = changed(tables[name], form)
        # A dictionary tells how many different keys there are. Not all writers make one for a column with many values.
        pq.write_table(table, folder / form / f"{name}.parquet", compression="zstd", row_group_size=ROWS_IN_A_GROUP, use_dictionary=[c for c in table.column_names if c not in KEYS])

    tables = {name: pq.read_table(source / f"{name}.parquet", columns=columns) for name, columns in COLUMNS.items()}
    for form in FORMS:
        (folder / form).mkdir()
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(write, ((form, name) for form in FORMS for name in tables)))


def plain(value: object) -> str | None:
    """A value as text. A number looks the same in every type, and a DOUBLE has as many digits as do not depend on the order of a sum."""
    if isinstance(value, decimal.Decimal):
        return f"{value.normalize():f}"
    return value if value is None else f"{value:.9g}" if isinstance(value, float) else str(value)


def work(folder: pathlib.Path, threads: int) -> None:
    """One release: takes a query from each line of the input and prints the time, the processor time and the answer of each run, or its error."""
    import quixote as qe

    print(json.dumps(qe.__version__), flush=True)
    with qe.Runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        for name in COLUMNS:
            session.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{folder}/{name}.parquet')")
        for line in sys.stdin:
            runs: list[tuple] = []
            error = None
            try:
                for _ in range(3):
                    wall, cpu = time.perf_counter(), time.process_time()
                    result = session.sql(json.loads(line)).collect()
                    wall, cpu = (time.perf_counter() - wall) * 1000, (time.process_time() - cpu) * 1000
                    rows = [[plain(value) for value in row.values()] for row in result.to_arrow().to_pylist()]
                    runs.append((wall, cpu, sorted(rows, key=str)))
            except Exception as failure:  # An old release does not know all of SQL.
                error = f"{type(failure).__name__}: {failure}".splitlines()[0][:160]
            print(json.dumps((runs, error)), flush=True)


def slower(old: list, new: list) -> bool:
    """Whether the best time and the best processor time of the new release both are worse. More time alone can come from other work on the machine."""
    before, now = ([min(run[i] for run in runs) for i in (0, 1)] for runs in (old, new))
    return now[0] > max(WORSE * before[0], before[0] + LEAST_MS) and now[1] > WORSE * before[1]


def unsteady(answers: dict[str, list]) -> list[str]:
    """The ways of asking that did not have the same answer in each run."""
    return [f"{way}: not the same answer in each run" for way, found in answers.items() if any(answer != found[0] for answer in found)]


def disagreement(answers: dict[str, list], apart: set[str]) -> list[str]:
    """What the ways of one question say, if they do not agree. Those in `apart` ask for something else, and one without an answer says nothing."""
    firsts = {way: found[0] for way, found in answers.items() if found and way not in apart}
    if len({json.dumps(answer) for answer in firsts.values()}) < 2:
        return []
    return ["these ways do not agree: " + "; ".join(f"{way} {str(answer)[:60]}" for way, answer in firsts.items())]


class Releases:
    """Both releases, each in a process of its own, over the tables in one form."""

    def __init__(self, pythons: tuple[str, str], folder: pathlib.Path, threads: int):
        self.commands = [[python, "-I", __file__, "work", str(folder), str(threads)] for python in pythons]
        self.sides = [subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for command in self.commands]
        self.names = [json.loads(side.stdout.readline()) for side in self.sides]

    def run(self, at: int, sql: str) -> tuple[list, str | None]:
        """The runs of one release and its error, if any. If its process ends, that is one, and a new process takes its place."""
        side = self.sides[at]
        print(json.dumps(sql), file=side.stdin, flush=True)
        if line := side.stdout.readline():
            return tuple(json.loads(line))
        code = side.wait()
        self.sides[at] = subprocess.Popen(self.commands[at], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.sides[at].stdout.readline()
        return [], f"the process ended with {code}"

    def ask(self, sql: str) -> tuple[tuple[list, list], list]:
        """The runs of both releases and their errors. Up to three tries until the new one is not slower."""
        runs: tuple[list, list] = ([], [])
        errors = [None, None]
        for attempt in range(3):  # Chance does not strike the same side three times.
            for at in (0, 1) if attempt % 2 == 0 else (1, 0):
                more, errors[at] = self.run(at, sql)
                runs[at].extend(more)
            if any(errors) or not slower(*runs):
                break
        return runs, errors

    def close(self) -> None:
        for side in self.sides:
            side.stdin.close()
            side.wait()


def compare(pythons: tuple[str, str], folder: pathlib.Path, form: str, threads: int) -> tuple[list[str], list[str], list[float], int]:
    """All questions over the tables in one form: the names of the releases, what is wrong, how long the new one takes against the old one, and what only it can do."""
    found: list[str] = []
    slow: list[tuple[str, str, str]] = []
    times: list[tuple] = []
    seen: dict[tuple[str, str], tuple[list, list]] = {}
    new_only = 0

    def look(releases: Releases, question: str, way: str, sql: str) -> tuple[bool, bool]:
        """Asks both releases and notes what is wrong with their answers, also against those of an earlier look. Whether only the new one can do it, and whether it is slower."""
        runs, errors = releases.ask(sql)
        answers = seen.setdefault((question, way), ([], []))
        for side, more in zip(answers, runs):
            side.extend(run[2] for run in more)
        if errors[1]:
            found.append(f"REFUSED  {form}: {question}, {way}: {errors[1]}")
        elif not errors[0]:
            times.append(tuple([min(run[i] for run in side) for i in (0, 1)] for side in runs))
            if answers[0][0] != answers[1][0]:
                found.append(f"WRONG    {form}: {question}, {way}: {str(answers[0][0])[:80]} and {str(answers[1][0])[:80]}")
        return bool(errors[0]) and not errors[1], not any(errors) and slower(*runs)

    releases = Releases(pythons, folder, threads)
    for question, ways in questions().items():
        for way, sql in ways.items():
            is_new, is_slower = look(releases, question, way, sql)
            new_only += is_new
            if is_slower:
                slow.append((question, way, sql))
    releases.close()
    ratios = [now[0] / before[0] for before, now in times]
    if slow:  # A process can have bad luck with where its memory lies, and keeps it.
        second = Releases(pythons, folder, threads)
        for question, way, sql in slow:
            if look(second, question, way, sql)[1]:
                before, now = times[-1]
                found.append(f"slower   {form}: {question}, {way}: {before[0]:.0f} and {now[0]:.0f} ms, {before[1] / 1000:.2f} and {now[1] / 1000:.2f} s of CPU time")
        second.close()
    for question, ways in questions().items():
        apart = {way for other, way in OTHERWISE_WITH_NULLS if other == question} if form == "1 % NULLs" else set()
        for at, name in enumerate(releases.names):
            answers = {way: seen[question, way][at] for way in ways}
            found += [f"WRONG    {form}: {question}, {name}, {says}" for says in unsteady(answers) + disagreement(answers, apart)]
    return releases.names, list(dict.fromkeys(found)), ratios, new_only


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("old")
    parser.add_argument("new")
    parser.add_argument("tables", type=pathlib.Path)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--parallel", type=int, default=1)
    args = parser.parse_args()
    if missing := [name for name in COLUMNS if not (args.tables / f"{name}.parquet").exists()]:
        parser.error(f"{args.tables} has no {', '.join(missing)}. Make the tables with benchmarks/tpch/generate.py")
    with tempfile.TemporaryDirectory() as temporary, ThreadPoolExecutor(args.parallel) as pool:
        folder = pathlib.Path(temporary)
        subprocess.run([args.new, "-I", __file__, "make", str(args.tables), temporary], check=True)
        results = list(pool.map(lambda form: compare((args.old, args.new), folder / form, form, args.threads), FORMS))
    findings = [line for _, found, _, _ in results for line in found]
    ratios = sorted(ratio for _, _, some, _ in results for ratio in some)
    print("\n".join(findings) or "nothing is slower, wrong or refused")
    print(f"{' and '.join(results[0][0])}: {len(ratios)} queries that both answer, {args.threads} threads. The middle one takes {ratios[len(ratios) // 2]:.2f} times as long, "
          f"the best {ratios[0]:.2f}, the worst {ratios[-1]:.2f}. {sum(result[3] for result in results)} more only with the new release. {len(findings)} findings")
    return int(bool(findings))


if __name__ == "__main__":
    if sys.argv[1:2] == ["work"]:
        sys.exit(work(pathlib.Path(sys.argv[2]), int(sys.argv[3])))
    if sys.argv[1:2] == ["make"]:
        sys.exit(make(pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])))
    sys.exit(main())
