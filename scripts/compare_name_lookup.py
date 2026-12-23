#!/usr/bin/env -S uv run --no-sync python
"""Compare where names come from in SQL with DuckDB, over every combination of a few forms.

A name can be a column, a field of a struct column, an alias or a table alias, and it can exist in
several places at once. Random statements rarely hit the combinations that go wrong, so this runs all
of them. Run it after a change to how the SQL planner looks up names:

    uv run --no-sync python scripts/compare_name_lookup.py             # all, about a minute
    uv run --no-sync python scripts/compare_name_lookup.py on --show 5

It fails if Quixote gives an answer that DuckDB does not give: other rows, or rows where DuckDB reports an
error, unless that error is a known limit of DuckDB. Statements that Quixote refuses are only counted.
"""
import argparse
import collections
from concurrent.futures import ProcessPoolExecutor
import decimal
import itertools
import multiprocessing
import os
import re
import zlib

import pyarrow as pa

INT = pa.int64()


def ints(*values):
    return pa.array(values, INT)


def in_subqueries(body):
    """`body` around t, which has a column v that `body` can also mean as an alias."""
    yield f"SELECT id, (SELECT count(*) FROM ({body}) s) AS n FROM t"
    yield f"SELECT id FROM t WHERE EXISTS ({body})"
    yield f"SELECT id, id * 7 AS v FROM (SELECT id FROM t) t WHERE EXISTS (SELECT 1 FROM ({body}) s)"


ALIAS_TABLES = {
    "t": pa.table({"id": ints(1, 2, 3, 4), "v": ints(1000, -1000, 3, None)}),
    "u": pa.table({"k": ints(1, 2, 2, 3, None), "w": ints(10, 20, 20, 7, 5)}),
}
SOURCES = ["(SELECT k, w FROM u)", "(SELECT w, k, k AS v FROM u)", "(SELECT * REPLACE (k + 0 AS k) FROM u)"]


def having():
    """An alias v that is also an outer column, in GROUP BY and HAVING of a subquery."""
    values = ["max(v)", "max(v + 1)", "sum(k + v)", "max(k)", "v + 1", "count(*)"]
    lists = ["k AS v, {} AS w", "w AS g, k AS v, {} AS w", "k AS v, * REPLACE ({} AS w)", "k AS v, * EXCLUDE (w), {} AS w",
             "* EXCLUDE (w), w AS g, k AS v, {} AS w", "* EXCLUDE (k), k AS v, {} AS k", "q.* EXCLUDE (w), k AS v, {} AS w",
             "k AS v, q.* REPLACE ({} AS w)", "*, k AS v, {} AS b", "k AS v, {} AS b", "k AS v, {} AS b, b AS w",
             "w, k AS v, {} AS b", "* REPLACE (w + 1 AS w), k AS v, {} AS b"]
    groups = ["ALL", "1", "1, 2", "1, 2, 3", "k", "k, w", "q.k, q.w", "v", "v, w", "g, v", "ROLLUP (k), w", "ROLLUP (v)",
              "GROUPING SETS ((k), (w))", "k, v"]
    conditions = ["w > 15", "w > 1", "b > 15", "max(v) > 15", "max(w) > 15", "w + 1 > 16", "k > 1", "v > 1", "max(b) > 15",
                  "count(*) > 0 AND w > 15", "grouping(k) = 0 AND w > 1"]
    for value, source, items, group, condition in itertools.product(values, SOURCES, lists, groups, conditions):
        yield from in_subqueries(f"SELECT {items.format(value)} FROM {source} q GROUP BY {group} HAVING {condition}")


def qualify():
    """The same alias in QUALIFY and in the windows of a subquery."""
    values = ["v + 1", "w + v", "row_number() OVER (ORDER BY v, w)", "sum(w) OVER (PARTITION BY v)", "count(*) OVER z"]
    lists = ["k AS v", "k AS v, {} AS b", "w AS v, {} AS b", "k AS v, * REPLACE ({} AS w)", "k AS v, * EXCLUDE (w), {} AS w",
             "*, k AS v", "w + 0 AS w, k AS v, {} AS b"]
    groups = ["", "GROUP BY v", "GROUP BY 1", "GROUP BY k, w", "GROUP BY v, w", "GROUP BY 1, 2"]
    windows = ["", "WINDOW z AS (PARTITION BY v)", "WINDOW y AS (PARTITION BY v), z AS (y ORDER BY w)", "WINDOW z AS (ORDER BY w, k)"]
    conditions = ["row_number() OVER (ORDER BY k, w) < 3", "row_number() OVER (ORDER BY k, w) < 3 AND v > 1",
                  "v + 0 * count(*) OVER () > 1", "count(*) OVER (PARTITION BY v) > 1", "b > 1",
                  "b + 0 * count(*) OVER () > 1", "count(*) OVER z > 1", "sum(w) OVER z + v > 25",
                  "w > 7 AND count(*) OVER () > 0", "max(v) > 1 AND count(*) OVER () > 0",
                  "count(*) FILTER (WHERE v > 1) OVER () > 0"]
    for value, source, items, group, window, condition in itertools.product(values, SOURCES[:2], lists, groups, windows, conditions):
        items = items.format(value)
        if "OVER z" in items + condition and not window:
            continue
        yield from in_subqueries(f"SELECT {items} FROM {source} q {group} {window} QUALIFY {condition}")


# What a table says about the name n: nothing, a number, a struct with or without a field f, its own
# alias, or alias and column at once.
KINDS = ["none", "int", "struct", "other", "alias", "both"]
ROLES = {"p": 1, "l": 2, "r": 3, "z": 4}


def named_tables():
    tables = {"u": pa.table({"k": ints(1, 2, 3), "q": ints(0, 2, 3)})}
    for role, seed in ROLES.items():
        values = [x * seed * 7 % 5 for x in (1, 2, 3)]
        columns = {
            "none": {"o": values}, "int": {"n": values}, "struct": {"n": [{"f": x, "k": x + 1} for x in values]},
            "other": {"n": [{"g": x} for x in values]}, "alias": {"f": values},
            "both": {"f": values, "n": [{"f": x + 1, "k": x} for x in values]},
        }
        for kind, more in columns.items():
            tables[f"{role}_{kind}"] = pa.table({"k": ints(1, 2, 3), **more})
    return tables


def joined(roles, kinds, layouts, uses, names):
    """Each layout of the tables of `roles` with each use of each name. {l} is a table, {lk} its name."""
    for combination in itertools.product(kinds, repeat=len(roles)):
        if sum(kind in ("alias", "both") for kind in combination) > 1:
            continue  # two tables with one alias
        words = {}
        for role, kind in zip(roles, combination):
            words[role + "k"] = "n" if kind in ("alias", "both") else role
            words[role] = f"{role}_{kind} AS {words[role + 'k']}"
        for layout, name, use in itertools.product(layouts, names, uses):
            yield layout, use, name, words


def on():
    """A name in ON that tables before, in and after the join have."""
    layouts = [
        "{p}, {l} JOIN {r} ON {lk}.k = {rk}.k AND {on} JOIN {z} ON {zk}.k = {lk}.k WHERE {pk}.k = {lk}.k",
        "{p} JOIN ({l} JOIN {r} ON {lk}.k = {rk}.k AND {on}) ON {pk}.k = {lk}.k JOIN {z} ON {zk}.k = {lk}.k",
        "{l} JOIN {r} ON {lk}.k = {rk}.k AND {on} JOIN {z} ON {zk}.k = {lk}.k CROSS JOIN {p}",
        "{l} JOIN {r} ON {lk}.k = {rk}.k AND {on}, {z}, {p} WHERE {zk}.k = {lk}.k",
        "{p} JOIN ({z} JOIN ({l} JOIN {r} ON {lk}.k = {rk}.k AND {on}) ON {zk}.k = {lk}.k) ON {pk}.k = {lk}.k",
    ]
    conditions = [
        "{x} > 1", "{x} = 2", "EXISTS (SELECT 1 FROM u WHERE u.q = {x})", "EXISTS (SELECT 1 FROM u WHERE u.q < {x})",
        "{x} IN (SELECT q FROM u)", "{lk}.k IN (SELECT u.k FROM u WHERE u.q <= {x})",
        "2 = (SELECT count(*) FROM u WHERE u.q <= {x})", "EXISTS (SELECT 1 FROM u GROUP BY k HAVING max(q + {x}) > 4)",
        "{x} IS NOT NULL", "EXISTS (SELECT 1 FROM u WHERE u.k = {lk}.k AND {x} IS NOT NULL)",
    ]
    for layout, condition, name, words in joined("plrz", ["none", "int", "struct", "alias"], layouts, conditions, ["n", "n.f"]):
        condition = condition.format(x=name, **words)
        yield "SELECT count(*), sum({lk}.k * {rk}.k) FROM ".format(**words) + layout.format(on=condition, **words)


def outer():
    """A name in the ON of an outer, semi or anti join, where each condition can belong to one side."""
    layouts = [
        "{l} %s JOIN {r} ON {on} JOIN {z} ON {zk}.k = {lk}.k", "{l} %s JOIN {r} ON {on} CROSS JOIN {z}",
        "{z} JOIN ({l} %s JOIN {r} ON {on}) ON {zk}.k = {lk}.k", "{l} %s JOIN {r} ON {lk}.k = {rk}.k AND {on}, {z}",
    ]
    layouts = [layout % join for layout in layouts for join in ("LEFT", "RIGHT", "FULL", "SEMI", "ANTI")]
    conditions = ["{x} > 1", "{lk}.k = {x}", "{x} = {rk}.k", "{x} + {lk}.k > {rk}.k", "{x} IS NOT NULL",
                  "({x} = 2 OR {x} = {rk}.k)"]
    for layout, condition, name, words in joined("lrz", KINDS, layouts, conditions, ["n", "n.f", "n.k"]):
        condition = condition.format(x=name, **words)
        yield "SELECT count(*), sum({lk}.k) FROM ".format(**words) + layout.format(on=condition, **words)


def clauses():
    """A name in the other clauses of a statement over a join."""
    layouts = [
        "{l} JOIN {r} ON {lk}.k = {rk}.k JOIN {z} ON {zk}.k = {lk}.k", "{l}, {r}, {z}",
        "{l} LEFT JOIN {r} ON {lk}.k = {rk}.k JOIN {z} ON {zk}.k = {lk}.k", "{l} JOIN {r} USING (k) JOIN {z} USING (k)",
        "({l} JOIN {r} ON {lk}.k = {rk}.k) CROSS JOIN {z}",
    ]
    statements = [
        "SELECT count(*), sum({lk}.k) FROM {tables} WHERE {x} > 1", "SELECT count(*), sum({lk}.k) FROM {tables} WHERE {x} = {lk}.k",
        "SELECT count(*), sum({x}) FROM {tables}", "SELECT {x} AS o, count(*) FROM {tables} GROUP BY {x}",
        "SELECT max({lk}.k), 1 FROM {tables} GROUP BY {lk}.k HAVING max({x}) > 2",
        "SELECT {lk}.k, 1 FROM {tables} ORDER BY {x}, 1 LIMIT 1",
        "SELECT count(*), 1 FROM {tables} WHERE EXISTS (SELECT 1 FROM u WHERE u.q = {x})",
        "SELECT count(*), 1 FROM {tables} WHERE {x} IN (SELECT q FROM u)",
        "SELECT count(*), 1 FROM {tables} WHERE {x} > 1 OR {x} = {rk}.k",
        "SELECT count(*), 1 FROM {tables} WHERE coalesce({x}, 0) + 1 > {zk}.k",
        "SELECT count(*), 1 FROM {tables} WHERE EXISTS (SELECT 1 FROM u AS n WHERE n.k = {lk}.k AND {x} IS NOT NULL)",
    ]
    for layout, statement, name, words in joined("lrz", KINDS, layouts, statements, ["n", "n.f", "n.k"]):
        yield statement.format(tables=layout.format(**words), x=name, **words)


FAMILIES = {"having": (having, lambda: ALIAS_TABLES), "qualify": (qualify, lambda: ALIAS_TABLES),
            "on": (on, named_tables), "outer": (outer, named_tables), "clauses": (clauses, named_tables)}

# Errors of DuckDB for statements that have a meaning. Quixote may answer these.
GROUPED_ALIAS = "aliases cannot be used as part of an expression in the GROUP BY"
DUCKDB_LIMITS = {"having": (GROUPED_ALIAS, "Referenced column x not found in FROM clause"), "qualify": (GROUPED_ALIAS,)}


def answer(run, refusals):
    """The sorted rows, or the error without the names and positions in it."""
    try:
        rows = run()
    except refusals as error:
        text = re.sub(r"^SQL error at line \d+, column \d+: ", "", str(error).split("\n")[0])
        return re.sub(r"""(["'])[\w.]+\1""", "x", text)[:110]
    number = lambda x: float(x) if isinstance(x, (int, decimal.Decimal)) else x
    return sorted((tuple(number(x) for x in row) for row in rows), key=str)


def classify(duckdb, quixote):
    if isinstance(quixote, str):
        return "both refuse" if isinstance(duckdb, str) else "only DuckDB answers"
    return "only Quixote answers" if isinstance(duckdb, str) else "same" if duckdb == quixote else "different"


WRONG = ("different", "only Quixote answers")


def compare(family, part, parts, every, show):
    """One part of a family: the counts by kind, the errors behind them, and examples of a wrong answer."""
    import duckdb
    import quixote as qe

    statements, tables = FAMILIES[family]
    kinds, errors, examples = collections.Counter(), collections.Counter(), []
    with duckdb.connect(config={"threads": 1}) as con, qe.Session(qe.Runtime(cpu_threads=1, io_threads=1)) as session:
        for name, table in tables().items():
            con.register(name, table)
            session.register(name, table)
        for sql in itertools.islice(statements(), part, None, parts):
            if zlib.crc32(sql.encode()) % every:  # a fixed step would leave out whole forms
                continue
            theirs = answer(lambda: con.execute(sql).fetchall(), duckdb.Error)
            ours = answer(lambda: [tuple(row.values()) for row in pa.table(session.sql(sql).collect()).to_pylist()],
                          (ValueError, TypeError, NotImplementedError))
            kind = classify(theirs, ours)
            if kind == "only Quixote answers" and any(limit in theirs for limit in DUCKDB_LIMITS.get(family, ())):
                kind = "only Quixote answers, a limit of DuckDB"
            kinds[kind] += 1
            if kind.startswith("only"):
                errors[f"{kind}: {ours if isinstance(ours, str) else theirs}"] += 1
            if kind in WRONG and len(examples) < show:
                examples.append(f"{sql}\n  DuckDB  {theirs}\n  Quixote {ours}")
    return kinds, errors, examples


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("families", nargs="*", metavar="family", help=f"any of {', '.join(FAMILIES)}; all by default")
    parser.add_argument("--jobs", type=int, default=min(8, os.cpu_count() or 1))
    parser.add_argument("--every", type=int, default=1, help="run about one statement of this many")
    parser.add_argument("--show", type=int, default=3, help="print this many wrong answers of each family")
    args = parser.parse_args()
    if unknown := set(args.families) - set(FAMILIES):
        parser.error(f"unknown family: {', '.join(sorted(unknown))}")
    wrong = 0
    parts = args.jobs * 4  # small ones keep all processes busy
    with ProcessPoolExecutor(args.jobs, mp_context=multiprocessing.get_context("spawn")) as pool:
        for family in args.families or FAMILIES:
            results = [pool.submit(compare, family, part, parts, args.every, args.show) for part in range(parts)]
            kinds, errors, examples = collections.Counter(), collections.Counter(), []
            for result in results:
                more_kinds, more_errors, more_examples = result.result()
                kinds += more_kinds
                errors += more_errors
                examples += more_examples
            print(f"{family}: {kinds.total()} statements")
            for kind, count in kinds.most_common():
                print(f"  {count:7} {kind}")
            for error, count in errors.most_common(12):
                print(f"          {count:7} {error}")
            for example in examples[:args.show]:
                print(example)
            wrong += sum(kinds[kind] for kind in WRONG)
    if wrong:
        raise SystemExit(f"{wrong} statements give an answer that DuckDB does not give")


if __name__ == "__main__":
    main()
