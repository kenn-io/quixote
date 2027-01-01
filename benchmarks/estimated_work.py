"""Finds queries that need much more CPU time than Quixote expects, so that they get too few threads.

    uv run python benchmarks/estimated_work.py [--seconds 60] [--seed 1] [--rows 4000000]

It runs random queries over a table in memory and the same rows in a Parquet file, and prints each one that took fewer threads
than it could, and used more than four times the estimate and more than half a second. What is not counted at all takes all
threads, so it is no error here. The costs and the list of what is counted are in src/query_work.cc.
"""
import argparse
import random
import tempfile
import time
from pathlib import Path

import quixote as qe

COLUMNS = """range * 7919 % {rows} AS i, range % 1000 AS k, range * 31 % 40000 AS m, range * 31 % 40000 * 1000000007 AS far,
    (range % 100003)::DOUBLE / 8 AS x, ((range % 9973) / 100)::DECIMAL(15, 2) AS c, DATE '1992-01-01' + (range % 2500)::INTEGER AS d,
    TIMESTAMP '2013-07-01 00:00:00' + INTERVAL '1 second' * (range % 2500000) AS ts, 'text ' || range % 100003 AS s,
    'text ' || repeat(md5((range % 300007)::VARCHAR), 12) AS t, CASE WHEN range % 3 > 0 THEN range % 77 END AS n, [range % 9, 1, 2, 3] AS l"""
NUMBERS = ["i", "k", "m", "n", "x", "c", "far", "i + k", "i % 97", "x * 2", "c * (1 - c)", "round(x)", "year(d)", "length(s)", "length(t)", "coalesce(n, 0)",
           "CASE WHEN k > 500 THEN i ELSE m END", "month(ts)", "c / 3", "i::DOUBLE", "nullif(k, 5)"]
TEXTS = ["s", "t", "substr(t, 1, 9)", "lower(s)", "upper(t)", "regexp_replace(t, 'a+', 'b')", "CASE WHEN k > 9 THEN t ELSE '' END", "coalesce(t, s)"]
OTHERS = ["d", "ts", "date_trunc('hour', ts)", "k > 5", "d + 3"]
CONDITIONS = ["k < 500", "x > 100", "c > 5", "d > DATE '1994-01-01'", "s <> ''", "t LIKE '%99%'", "s LIKE 'text 1%'", "regexp_matches(t, '9+8')", "n IS NOT NULL",
              "i % 3 = 1", "k IN (1, 2, 3)", "i BETWEEN 5 AND 900000", "s < t", "upper(t) <> ''", "i >= 0", "k >= 0 AND m >= 0 AND x >= 0"]
JOINS = ["a.i = b.i", "a.m = b.m", "a.far = b.far", "a.s = b.s", "a.m = b.m AND a.far = b.far", "a.i = b.i AND a.k = b.k", "a.i = b.m", "a.i + 1 = b.i"]
# What the estimate does not count, at least when this was written. If one of them is put on the list, this shows whether its cost is right.
MORE_NUMBERS = ["abs(i)", "sqrt(x)", "strpos(t, '99')", "list_sum(l)", "ascii(s)", "power(x, 2e0)"]
MORE_TEXTS = ["s || 'x'", "trim(t)", "i::VARCHAR", "split_part(t, 'a', 2)", "reverse(s)", "replace(t, 'ab', 'c')"]
MORE_CONDITIONS = ["t LIKE '%9%8%7%'", "l[1] = 3", "contains(t, '99')"]


def query(r: random.Random, big: str, rows: int) -> str:
    """One random query over the table `big`."""
    more = r.random() < 0.15
    numbers, texts, conditions = NUMBERS + more * MORE_NUMBERS * 2, TEXTS + more * MORE_TEXTS, CONDITIONS + more * MORE_CONDITIONS * 3
    value, key = lambda: r.choice(numbers), lambda: r.choice(numbers + texts * 2 + OTHERS)
    where = lambda: " WHERE " + " AND ".join(r.sample(conditions, r.randint(1, 3))) if r.random() < 0.6 else ""
    total = lambda: r.choice(["sum({0})", "min({0})", "max({0})", "avg({0})", "count({0})", "count(DISTINCT {0})"] + more * ["stddev_samp({0})"]).format(value()) if r.random() < 0.8 \
        else r.choice(["min({0})", "max({0})", "count(DISTINCT {0})"]).format(r.choice(texts))
    named = lambda parts: ", ".join(f"{part} AS v{at}" for at, part in enumerate(parts))
    rest = "i, k, m, far, n, x, c, d, ts, s, t" + more * ", l"
    source = big if r.random() < 0.7 else r.choice([f"(SELECT {rest} FROM {big}{where()} LIMIT {r.choice([1000, rows - 5])}) AS u", f"(SELECT DISTINCT {rest} FROM {big} WHERE k < 300) AS u",
                                                    f"(SELECT {rest} FROM {big}{where()} UNION ALL SELECT {rest} FROM {big}{where()}) AS u"])
    shape = r.choice([0, 0, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 7, 8, 8] + more * [5] * 5)
    if shape == 0:
        return f"SELECT {named([total() for _ in range(r.randint(1, 4))])} FROM {source}{where()}"
    if shape in (1, 2):
        keys = [key() for _ in range(r.randint(1, 3))]
        inner = f"SELECT {named(keys)}, count(*) AS rows, {total()} AS total FROM {source}{where()} GROUP BY {', '.join(str(at + 1) for at in range(len(keys)))}"
        return r.choice([f"SELECT count(*), max(rows) FROM ({inner}) AS g", f"{inner} ORDER BY rows DESC, v0 LIMIT 10", f"SELECT rows, count(*) AS n FROM ({inner}) AS g GROUP BY rows ORDER BY n DESC LIMIT 5"])
    if shape == 3:
        return f"SELECT {r.choice([rest, named([key(), value(), key()])])} FROM {source}{where()} ORDER BY {r.choice(['i', 'k', 's', 't', 'x', 'd, i'])}{r.choice([' DESC', ''])} LIMIT {r.choice([1, 10, 1000, 10000, 100000])}{r.choice(['', '', ' OFFSET 5000'])}"
    if shape == 4:
        return f"SELECT count(*), max(v0) FROM (SELECT DISTINCT {named([r.choice(numbers + texts), value()])} FROM {source}{where()}) AS g"
    if shape == 5:
        function = r.choice([f"row_number() OVER (PARTITION BY k ORDER BY {r.choice(['i', 'x', 's'])})", "sum(x) OVER (PARTITION BY m ORDER BY i)", "lag(i) OVER (ORDER BY i)"])
        return f"SELECT count(*), max(w) FROM (SELECT {function} AS w FROM {source}{where()}) AS g"
    few = f"(SELECT * FROM {big} WHERE i < {r.choice([1000, 100000, 400000])}) AS b"
    if shape == 6:
        test = r.choice(["EXISTS", "NOT EXISTS"])
        return f"SELECT count(*), sum(a.x) FROM {big} AS a WHERE a.i < {rows // r.choice([1, 10])} AND {test} (SELECT 1 FROM {few} WHERE {r.choice(JOINS)}{r.choice(['', ' AND a.t < b.t', ' AND a.k <> b.k'])})"
    joined = f"{big} AS a {r.choice(['JOIN', 'LEFT JOIN'])} {few} ON {r.choice(JOINS)}{r.choice(['', '', ' AND a.k < b.k', ' AND a.t <> b.t'])} WHERE a.i < {rows // r.choice([1, 10])}"
    if shape == 7:
        return f"SELECT count(*), sum(a.x + b.x), max({r.choice(['b.t', 'a.s', 'b.i'])}) FROM {joined}"
    return f"SELECT {r.choice(['b.t', 'b.s', 'a.k', 'a.t', 'b.d'])} AS v, count(*) AS n FROM {joined} GROUP BY v ORDER BY n DESC, v LIMIT 10"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--rows", type=int, default=4_000_000)
    parser.add_argument("--threads", type=int, default=128, help="of the runtime; above 32, or nothing is estimated")
    options = parser.parse_args()
    r = random.Random(options.seed)
    counts = {"all threads": 0, "fewer": 0, "too low": 0, "refused": 0}
    ratios = []
    with tempfile.TemporaryDirectory() as folder, qe.Runtime(cpu_threads=options.threads) as runtime, qe.Session(runtime) as session:
        session.execute(f"CREATE TABLE memory AS SELECT {COLUMNS.format(rows=options.rows)} FROM range({options.rows})")
        session.sql("SELECT * FROM memory").write_parquet(Path(folder) / "file.parquet", row_group_rows=50_000)
        session.register("file", str(Path(folder) / "file.parquet"))
        most = session.sql("SELECT max(list_sum(l)) FROM memory").collect(profile=True).profile.query_threads  # Its work is unknown.
        end = time.monotonic() + options.seconds
        while time.monotonic() < end:
            sql = query(r, r.choice(["memory", "file"]), options.rows)
            try:
                profile = session.sql(sql).collect(profile=True).profile
            except (RuntimeError, ValueError) as error:
                counts["refused"] += 1
                print(f"refused: {str(error).splitlines()[0][:120]}\n    {sql}")
                continue
            estimated, used = profile.estimated_cpu_ns / 1e9, profile.total_cpu_ms / 1e3
            counts["fewer" if profile.query_threads < most else "all threads"] += 1
            if not estimated:
                continue
            ratios.append(used / estimated)
            if profile.query_threads == most:
                continue
            if used > max(0.5, 4 * estimated):
                counts["too low"] += 1
                print(f"{used / estimated:6.1f} times: {used:.2f} s, not {estimated:.2f}, with {profile.query_threads} threads\n    {sql}", flush=True)
    ratios.sort()
    print(counts, "used / estimated:", ", ".join(f"{share:.0%} below {ratios[int(share * (len(ratios) - 1))]:.2f}" for share in (0.1, 0.5, 0.9, 0.99)) if ratios else "nothing")


if __name__ == "__main__":
    main()
