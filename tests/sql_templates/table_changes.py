"""UPDATE, DELETE and MERGE: which rows change, and that a statement that fails changes none. tests/sql/tables has stories about them."""
import itertools

from generate import text

A, B, N, C = (1, 10, "a"), (2, 20, "b"), (None, 30, "n"), (3, 40, "c")
NAMES, JOIN = ["k int32", "v int32", "note utf8"], "MERGE INTO t USING s ON t.k = s.k "

# How many rows change, and all rows afterwards.
UPDATES = [
    ("UPDATE t SET v = v + k, k = v", 4, [(10, 11, "a"), (20, 22, "b"), (30, None, "n"), (40, 43, "c")]),
    ("UPDATE t SET note = note || v WHERE k >= 2", 2, [A, (2, 20, "b20"), N, (3, 40, "c40")]),
    ("UPDATE t SET v = '7' WHERE k IS NULL", 1, [A, B, (None, 7, "n"), C]),
    ("UPDATE t SET v = 0 WHERE false", 0, [A, B, N, C]),
    ("UPDATE t SET v = v WHERE k = 1", 1, [A, B, N, C]),
    # NULL is not true.
    ("UPDATE t SET v = 0 WHERE k <> 2", 2, [(1, 0, "a"), B, N, (3, 0, "c")]),
    ("DELETE FROM t WHERE k <> 2", 2, [B, N]),
    ("DELETE FROM t WHERE NOT (k = 2)", 2, [B, N]),
    ("DELETE FROM t", 4, []),
    ("DELETE FROM t WHERE v > 100", 0, [A, B, N, C]),
    # Subqueries see the table as it was, in the condition and in the values.
    ("DELETE FROM t WHERE v > (SELECT avg(v) FROM t)", 2, [A, B]),
    ("DELETE FROM t WHERE k IN (SELECT k + 1 FROM t)", 2, [A, N]),
    ("UPDATE t SET v = (SELECT sum(o.v) FROM t o WHERE o.k <= t.k) WHERE EXISTS (SELECT 1 FROM t o WHERE o.k > t.k)", 2, [A, (2, 30, "b"), N, C]),
    ("UPDATE t SET v = (SELECT max(v) FROM t), note = (SELECT min(note) FROM t)", 4, [(1, 40, "a"), (2, 40, "a"), (None, 40, "a"), (3, 40, "a")]),
    # A cast fails only for the rows that change.
    ("UPDATE t SET v = CAST(replace(note, 'b', '5') AS INTEGER) WHERE k = 2", 1, [A, (2, 5, "b"), N, C]),
    # One condition keeps rows from the next, as in a SELECT.
    ("UPDATE t SET v = 0 WHERE k = 2 AND CAST(replace(note, 'b', '5') AS INTEGER) = 5", 1, [A, (2, 0, "b"), N, C]),
    ("DELETE FROM t WHERE k = 2 AND CAST(replace(note, 'b', '5') AS INTEGER) = 5", 1, [A, N, C]),
    ("DELETE FROM t WHERE v <> 20 AND 100 // (v - 20) > 6", 1, [A, B, C])]

# How many rows change, those that were there, in their order, and new ones, which come after them in any order.
MERGES = [(JOIN + clauses, *rest) for clauses, *rest in [
    ("WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)", 3, [A, (2, 200, "b"), N, C], [(None, 300, None), (5, 500, None)]),
    ("WHEN MATCHED THEN DELETE", 1, [A, N, C], []),
    ("WHEN MATCHED THEN UPDATE SET k = t.k + s.k, v = t.k + 1, note = 'x' || note", 1, [A, (4, 3, "xb"), N, C], []),
    ("WHEN NOT MATCHED THEN INSERT VALUES (k, v + 1, 'new')", 2, [A, B, N, C], [(None, 301, "new"), (5, 501, "new")]),
    ("WHEN NOT MATCHED BY TARGET AND v > 300 THEN INSERT (note, k) VALUES (v, k)", 1, [A, B, N, C], [(5, None, "500")]),
    ("WHEN NOT MATCHED BY SOURCE THEN DELETE", 3, [B], []),
    ("WHEN NOT MATCHED BY SOURCE AND k IS NULL THEN UPDATE SET k = 0, v = v + 1", 1, [A, B, (0, 31, "n"), C], []),
    ("WHEN NOT MATCHED BY SOURCE AND v > 30 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED BY SOURCE THEN UPDATE SET note = NULL "
     "WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.v, 'new')", 6, [(1, 10, None), (2, 200, "b"), (None, 30, None)], [(None, 300, "new"), (5, 500, "new")]),
    # The first clause that fits takes the row, whatever it does. A condition that is NULL does not fit.
    ("WHEN MATCHED AND s.v > 100 THEN DO NOTHING WHEN MATCHED THEN DELETE", 0, [A, B, N, C], []),
    ("WHEN MATCHED AND NULL THEN DELETE WHEN MATCHED THEN UPDATE SET v = 0", 1, [A, (2, 0, "b"), N, C], []),
    ("WHEN NOT MATCHED AND k IS NULL THEN DO NOTHING WHEN NOT MATCHED THEN INSERT (k) VALUES (k)", 1, [A, B, N, C], [(5, None, None)]),
    ("WHEN MATCHED THEN DO NOTHING", 0, [A, B, N, C], []),
    ("WHEN MATCHED AND t.v = 0 THEN DO NOTHING WHEN NOT MATCHED AND k = 5 THEN INSERT (k) VALUES (k)", 1, [A, B, N, C], [(5, None, None)]),
    # Values convert to the type of the column, as in INSERT and UPDATE.
    ("WHEN MATCHED THEN UPDATE SET v = '7' WHEN NOT MATCHED THEN INSERT VALUES ('9', 1.0, NULL)", 3, [A, (2, 7, "b"), N, C], [(9, 1, None), (9, 1, None)]),
]] + [(f"MERGE INTO t USING {source}", *rest) for source, *rest in [
    # The target can be read again. All of the statement sees it as it was.
    ("t AS s ON t.k = s.k + 1 WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.k + 1, s.v, 'new')", 4,
     [A, (2, 10, "b"), N, (3, 20, "c")], [(None, 30, "new"), (4, 40, "new")]),
    ("(SELECT k + 1 AS k FROM t WHERE k < 3) s ON t.k = s.k WHEN MATCHED THEN DELETE", 2, [A, N], []),
    ("(VALUES (1, 5), (9, 6)) AS s(k, v) ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)", 2, [(1, 5, "a"), B, N, C], [(9, 6, None)]),
    ("s JOIN (SELECT 5 AS k, 'five' AS name) n ON s.k = n.k ON t.k = s.k WHEN NOT MATCHED THEN INSERT VALUES (n.k, s.v, name)", 1, [A, B, N, C], [(5, 500, "five")]),
    # Each row of the table that matches changes, and each new row counts, also with equal keys.
    ("(VALUES (1), (2), (2)) s(k) ON t.k = s.k + 2 AND s.k = 1 OR t.k = 1 AND s.k = 1 WHEN MATCHED THEN UPDATE SET v = 0 WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k)", 4,
     [(1, 0, "a"), B, N, (3, 0, "c")], [(2, None, None), (2, None, None)]),
    # One statement removes a row and adds one with the same key.
    ("(VALUES (2, false), (2, true)) s(k, new) ON t.k = s.k AND NOT s.new WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.k, 0, 'again')", 2, [A, N, C], [(2, 0, "again")]),
    # NULL matches NULL if the condition says so.
    ("s ON t.k IS NOT DISTINCT FROM s.k WHEN MATCHED THEN UPDATE SET v = s.v", 2, [A, (2, 200, "b"), (None, 300, "n"), C], []),
    # Any condition can join the tables.
    ("s ON false WHEN NOT MATCHED BY SOURCE THEN DELETE WHEN NOT MATCHED THEN INSERT (v) VALUES (s.v)", 7, [], [(None, 200, None), (None, 300, None), (None, 500, None)]),
    ("s ON t.k < s.k AND s.k < 5 WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k) WHEN NOT MATCHED BY SOURCE THEN UPDATE SET note = 'alone'", 6,
     [(1, 200, "a"), (2, 20, "alone"), (None, 30, "alone"), (3, 40, "alone")], [(5, None, None), (None, None, None)]),
    ("(SELECT 1) ON true WHEN MATCHED THEN UPDATE SET v = 0", 4, [(1, 0, "a"), (2, 0, "b"), (None, 0, "n"), (3, 0, "c")], []),
    # A side without rows.
    ("(SELECT * FROM s WHERE false) s ON t.k = s.k WHEN MATCHED THEN DELETE WHEN NOT MATCHED BY SOURCE AND t.k = 1 THEN DELETE WHEN NOT MATCHED THEN INSERT (k) VALUES (0)", 1, [B, N, C], []),
]]

TWICE, ALONE = "column assigned twice in UPDATE: V", "has no value in WHEN NOT MATCHED"
CALLS = "cannot use aggregate or window functions or unnest"
REFUSED = [
    ("UPDATE t: SQL error at line 1, column 18: invalid cast: a string cannot be converted to int32", "UPDATE t SET v = CAST(note AS INTEGER) WHERE k = 1"),
    ("DELETE from t: SQL error at line 1, column 21: invalid cast: a string cannot be converted to int32", "DELETE FROM t WHERE CAST(note AS INTEGER) = 1"),
    ("UPDATE t: SQL error at line 1, column 18: scalar subquery returned more than one row", "UPDATE t SET v = (SELECT v FROM t)"),
    ("unknown column in UPDATE: nope", "UPDATE t SET nope = 1"), (TWICE, "UPDATE t SET v = 1, V = 2"), (CALLS, "UPDATE t SET v = sum(v)"), (CALLS, "UPDATE t SET v = row_number() OVER ()"),
    ("unknown column: other.v", "UPDATE t SET v = other.v"), ("table does not exist: nope", "UPDATE nope SET v = 1"), ("cannot DELETE from seen: it is not a stored table", "DELETE FROM seen"),
    # Names of our own are none of the user's.
    ("unknown column: __qx_value0", "UPDATE t SET k = 9, v = __qx_value0"), ("unknown column: __qx_place", "DELETE FROM t WHERE __qx_place = 1"),
    ("unknown column: __qx_place", JOIN + "WHEN MATCHED THEN UPDATE SET v = __qx_place"), ("unknown column: __qx_value0", JOIN + "WHEN MATCHED THEN UPDATE SET k = 9, v = __qx_value0"),
    ("expected WHEN [NOT] MATCHED, got end of input", JOIN), ("expected keyword on, got 'WHEN'", "MERGE INTO t USING s WHEN MATCHED THEN DELETE"),
    ("INSERT needs WHEN NOT MATCHED", JOIN + "WHEN MATCHED THEN INSERT (k) VALUES (1)"), ("INSERT needs WHEN NOT MATCHED", JOIN + "WHEN NOT MATCHED BY SOURCE THEN INSERT (k) VALUES (1)"),
    ("WHEN NOT MATCHED has no row of the table to change; use INSERT, or WHEN NOT MATCHED BY SOURCE", JOIN + "WHEN NOT MATCHED THEN DELETE"),
    ("expected SOURCE or TARGET, got 'SOMEONE'", JOIN + "WHEN NOT MATCHED BY SOMEONE THEN DELETE"),
    ("this clause is never used, because the WHEN MATCHED in line 1 before it has no condition", JOIN + "WHEN MATCHED THEN DELETE WHEN MATCHED AND s.v = 1 THEN DO NOTHING"),
    ("unknown column in UPDATE: nope", JOIN + "WHEN MATCHED THEN UPDATE SET nope = 1"), (TWICE, JOIN + "WHEN MATCHED THEN UPDATE SET v = 1, V = 2"),
    ("unknown column in INSERT: nope", JOIN + "WHEN NOT MATCHED THEN INSERT (k, nope) VALUES (1, 2)"), ("column listed twice in INSERT: K", JOIN + "WHEN NOT MATCHED THEN INSERT (k, K) VALUES (1, 2)"),
    ("INSERT has 2 columns but 1 value", JOIN + "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (1)"), ("INSERT has 3 columns but 2 values", JOIN + "WHEN NOT MATCHED THEN INSERT VALUES (1, 2)"),
    ("so VALUES has one row", JOIN + "WHEN NOT MATCHED THEN INSERT (k) VALUES (1), (2)"),
    # Each kind of clause sees the rows that it has.
    ("ambiguous column reference: k", JOIN + "WHEN MATCHED THEN UPDATE SET v = k + 1"), (f"t.k {ALONE}, where", JOIN + "WHEN NOT MATCHED THEN INSERT (k) VALUES (t.k)"),
    (f"t.v {ALONE}, where", JOIN + "WHEN NOT MATCHED AND t.v = 1 THEN DO NOTHING"), (f"s.v {ALONE} BY SOURCE, where", JOIN + "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = s.v"),
    ("unknown column: t.k", JOIN + "WHEN NOT MATCHED THEN INSERT (k) VALUES ((SELECT max(q.k) FROM s q WHERE q.k < t.k))"),
    (CALLS, JOIN + "WHEN MATCHED THEN UPDATE SET v = sum(s.v)"), (CALLS, JOIN + "WHEN MATCHED AND count(*) > 1 THEN DELETE"), (CALLS, JOIN + "WHEN NOT MATCHED THEN INSERT (k) VALUES (row_number() OVER ())"),
    # With one name for both, a condition could mean either.
    ("are both called t; give one of them an alias", "MERGE INTO t USING t ON true WHEN MATCHED THEN DELETE"),
    ("are both called x; give one of them an alias", "MERGE INTO t AS x USING (s AS y JOIN s AS X ON x.k = y.k) ON true WHEN MATCHED THEN DELETE"),
    ("table does not exist: nope", "MERGE INTO nope USING s ON true WHEN MATCHED THEN DELETE"), ("cannot MERGE INTO seen: it is not a stored table", "MERGE INTO seen USING s ON true WHEN MATCHED THEN DELETE")]


def start(file):
    """The table in three batches, so that some have no change."""
    file.statement("CREATE OR REPLACE TABLE t AS " + " UNION ALL ".join(f"SELECT * FROM (VALUES {', '.join(f'({text(k)}::INTEGER, {v}::INTEGER, {note!r})' for k, v, note in rows)}) x(k, v, note)"
                                                                         for rows in ([A, B], [N], [C])))


def see(file, kept, added=(), names=NAMES):
    file.query("SELECT * FROM t", names, [*kept, *added], nosort=not added)
    if added and kept:
        file.query(f"SELECT * FROM t LIMIT {len(kept)}", names, kept, nosort=True)


def updates(file):
    for sql, count, rows in UPDATES:
        start(file)
        file.statement(sql, count, duckdb=False)
        see(file, rows)


def merges(file):
    file.statement("CREATE TABLE s (k INTEGER, v INTEGER)")
    file.statement("INSERT INTO s VALUES (2, 200), (NULL, 300), (5, 500)")
    for sql, count, kept, added in MERGES:
        start(file)
        file.statement(sql, count, duckdb=False)
        see(file, kept, added)
    start(file)
    file.statement("CREATE VIEW seen AS SELECT * FROM t")
    for message, sql in REFUSED:
        file.refused("Invalid", message, sql)
        see(file, [A, B, N, C])
    file.refused("NotImplemented", "UPDATE SET * is not supported; assign each column", JOIN + "WHEN MATCHED THEN UPDATE SET *")
    file.refused("NotImplemented", "INSERT * is not supported; write the VALUES", JOIN + "WHEN NOT MATCHED THEN INSERT *")


def conflicts(file):
    """What DuckDB does otherwise: it lets two rows change one row, and computes the values of a clause for rows that do not get there."""
    def begin(source):
        start(file)
        file.statement("CREATE OR REPLACE TABLE s (k INTEGER, v INTEGER)")
        file.statement(f"INSERT INTO s VALUES {source}")

    begin("(2, 200), (NULL, 300), (5, 500), (2, 201), (5, 501)")
    changes = {"UPDATE SET v = s.v": [A, (2, 201, "b"), N, C], "DELETE": [A, N, C]}
    file.refused("Invalid", "more than one row", *(f"{JOIN}WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k) WHEN MATCHED THEN {change}" for change in changes),
                 JOIN + "WHEN MATCHED AND s.v = 200 THEN UPDATE SET v = 1 WHEN MATCHED THEN DELETE")
    see(file, [A, B, N, C])
    for change, kept in changes.items():
        # Only rows that change something count. New rows are all added, also with equal keys.
        start(file)
        file.statement(f"{JOIN}WHEN MATCHED AND s.v = 200 THEN DO NOTHING WHEN MATCHED THEN {change} WHEN NOT MATCHED AND k = 5 THEN INSERT (k, v) VALUES (k, v)", 3, duckdb=False)
        see(file, kept, [(5, 500, None), (5, 501, None)])

    # Only rows of a clause can fail in it.
    start(file)
    file.statement("CREATE TABLE raw (k INTEGER, x VARCHAR)")
    file.statement("INSERT INTO raw VALUES (1, 'word'), (2, '7'), (8, '8'), (9, 'text')")
    file.statement("MERGE INTO t USING raw ON t.k = raw.k WHEN MATCHED AND x = 'word' THEN UPDATE SET note = x WHEN MATCHED AND CAST(x AS INTEGER) > 5 THEN UPDATE SET v = CAST(x AS INTEGER) "
                   "WHEN NOT MATCHED AND x = 'text' THEN INSERT (k, note) VALUES (raw.k, x) WHEN NOT MATCHED THEN INSERT (k, v) VALUES (raw.k, CAST(x AS INTEGER))", 4, duckdb=False)
    see(file, [(1, 10, "word"), (2, 7, "b"), N, C], [(8, 8, None), (9, None, "text")])

    # Subqueries see the table as it was. There are two names for 3, but only the row without a key gets to the last one.
    begin("(2, 200), (NULL, 300), (5, 500)")
    file.statement("CREATE TABLE names (k INTEGER, name VARCHAR)")
    file.statement("INSERT INTO names VALUES (2, 'two'), (5, 'five'), (3, 'three'), (3, 'drei')")
    name = "(SELECT name FROM names n WHERE n.k = {}.k)"
    file.statement(f"{JOIN}WHEN MATCHED AND EXISTS (SELECT 1 FROM names n WHERE n.k = s.k) THEN UPDATE SET v = (SELECT max(v) FROM t), note = {name.format('t')} "
                   f"WHEN NOT MATCHED AND s.k IN (SELECT k FROM names) THEN INSERT VALUES (s.k, (SELECT count(*) FROM t q WHERE q.k < s.k), {name.format('s')}) "
                   f"WHEN NOT MATCHED BY SOURCE AND t.k IS NULL THEN UPDATE SET note = {name.format('t')}", 3, duckdb=False)
    see(file, [A, (2, 40, "two"), (None, 30, None), C], [(5, 3, "five")])


# Models of the statements: SQL beside what it means for a row. Both tables have the columns k and v, small numbers with NULLs.
def nullable(f):
    return lambda *x: None if None in x else f(*x)


def store(file, name, rows):
    """A table whose rows are in several batches, of which some have none."""
    cuts = sorted(file.random.sample(range(len(rows) + 1), min(len(rows), file.random.randrange(5))))
    parts = [rows[a:b] for a, b in zip([0, *cuts], [*cuts, len(rows)])]
    file.statement(f"CREATE OR REPLACE TABLE {name} AS " + " UNION ALL ".join(
        f"SELECT k::INTEGER AS k, v::INTEGER AS v FROM (VALUES {', '.join(f'({text(k)}, {text(v)})' for k, v in part)}) x(k, v)" if part else "SELECT 1::INTEGER AS k, 1::INTEGER AS v WHERE false"
        for part in parts), duckdb=False)


SET = {"k": lambda k, v: k, "v * 2 + 1": lambda k, v: nullable(lambda v: v * 2 + 1)(v), "k + v": nullable(int.__add__), "coalesce(v, -1)": lambda k, v: -1 if v is None else v, "NULL": lambda k, v: None}
WHERE = {"k > 3": lambda k, v: k is not None and k > 3, "v IS NULL": lambda k, v: v is None, "k <> v": lambda k, v: None not in (k, v) and k != v, "true": lambda k, v: True,
         "k = 5 OR v < 2": lambda k, v: k == 5 or (v is not None and v < 2), "k IN (SELECT x FROM few)": lambda k, v: k in (1, 4, 6), "v = (SELECT max(x) FROM few)": lambda k, v: v == 6}


def random_updates(file):
    """Several statements one after the other on one table, so that they meet the batches that the ones before have made."""
    random = file.random
    file.statement("CREATE TABLE few AS SELECT * FROM (VALUES (1), (4), (6), (NULL)) x(x)")
    for _ in range(40):
        rows = [tuple(random.choice([None, *range(8)]) for _ in "kv") for _ in range(random.randrange(1, 60))]
        store(file, "t", rows)
        for _ in range(6):
            where, fits = random.choice(list(WHERE.items()))
            count = sum(fits(*row) for row in rows)
            if random.random() < 0.3:
                sql, rows = "DELETE FROM t", [row for row in rows if not fits(*row)]
            else:
                values = {c: random.choice(list(SET.items())) for c in random.sample([0, 1], random.randrange(1, 3))}
                sql = "UPDATE t SET " + ", ".join(f"{'kv'[c]} = {value}" for c, (value, _) in values.items())
                rows = [tuple(values[c][1](*row) if c in values else row[c] for c in (0, 1)) if fits(*row) else row for row in rows]
            file.statement(f"{sql} WHERE {where}", count, duckdb=False)
            see(file, rows, names=NAMES[:2])


ON = {"t.k = s.k": lambda t, s: None is not t[0] == s[0], "s.k = t.k AND s.v > 1": lambda t, s: None not in (t[0], s[0], s[1]) and t[0] == s[0] and s[1] > 1,
      "t.k = s.k AND t.v <> s.v": lambda t, s: None not in t + s and t[0] == s[0] and t[1] != s[1], "t.k + 1 = s.k AND t.v = 2": lambda t, s: None not in (*t, s[0]) and t[0] + 1 == s[0] and t[1] == 2,
      "t.k > s.k": lambda t, s: None not in (t[0], s[0]) and t[0] > s[0], "false": lambda t, s: False}
SEEN = {"MATCHED": "ts", "NOT MATCHED": "s", "NOT MATCHED BY SOURCE": "t"}


def value(random, seen):
    side, column = random.choice(seen), random.randrange(2)
    name = f"{side}.{'kv'[column]}"
    return random.choice([(name, lambda row: row[side][column]), (f"{name} * 2 + 1", lambda row: nullable(lambda x: x * 2 + 1)(row[side][column])), ("7", lambda row: 7), ("NULL", lambda row: None)])


def condition(random, seen):
    (a, f), limit = value(random, seen), random.randrange(6)
    return random.choice([(f"{a} > {limit}", lambda row: nullable(int.__gt__)(f(row), limit)), (f"{a} IS NULL", lambda row: f(row) is None), (f"{a} <> {limit}", lambda row: nullable(int.__ne__)(f(row), limit))])


def clauses_of(random):
    """For each kind the clauses in their order. Those of different kinds can stand in any order."""
    kinds = {kind: [] for kind in SEEN}
    for kind, seen in SEEN.items():
        for left in reversed(range(random.randrange(3))):
            when = condition(random, seen) if left or random.random() < 0.6 else None
            action = random.choice(["DO NOTHING", "INSERT"] if kind == "NOT MATCHED" else ["DO NOTHING", "DELETE", "UPDATE", "UPDATE"])
            values = {c: value(random, seen) for c in random.sample([0, 1], random.randrange(1, 3))}
            sql = f"WHEN {kind}{f' AND {when[0]}' if when else ''} THEN {action}"
            if action == "UPDATE":
                sql += " SET " + ", ".join(f"{'kv'[c]} = {v}" for c, (v, _) in values.items())
            elif action == "INSERT":
                sql += f" ({', '.join('kv'[c] for c in values)}) VALUES ({', '.join(v for v, _ in values.values())})"
            kinds[kind].append((sql, when and when[1], action, values))
    order = [kind for kind, clauses in kinds.items() for _ in clauses]
    random.shuffle(order)
    left = {kind: iter(clauses) for kind, clauses in kinds.items()}
    return kinds, " ".join(next(left[kind])[0] for kind in order)


def merged(target, source, on, kinds):
    """How many rows change, those that stay, in order, and the new ones. Nothing if one row would change twice."""
    changes, added = {}, []
    pairs = [("MATCHED", i, {"t": t, "s": s}) for i, t in enumerate(target) for s in source if on(t, s)]
    pairs += [("NOT MATCHED", None, {"s": s}) for s in source if not any(on(t, s) for t in target)]
    pairs += [("NOT MATCHED BY SOURCE", i, {"t": t}) for i, t in enumerate(target) if not any(on(t, s) for s in source)]
    for kind, i, row in pairs:
        _, _, action, values = next((clause for clause in kinds[kind] if not clause[1] or clause[1](row)), (None, None, "DO NOTHING", {}))
        new = {c: f(row) for c, (_, f) in values.items()}
        if action == "INSERT":
            added.append((new.get(0), new.get(1)))
        elif action != "DO NOTHING":
            if i in changes:
                return None
            changes[i] = None if action == "DELETE" else tuple(new.get(c, target[i][c]) for c in (0, 1))
    return len(changes) + len(added), [row for row in (changes.get(i, row) for i, row in enumerate(target)) if row], added


def random_merges(file):
    random, outcomes = file.random, {"refused": 0, "changed": 0, "same": 0}
    for made in itertools.count():
        # As many as it takes to test each of them, because a seed can be short of one.
        if made >= 250 and min(outcomes.values()) > 10:
            break
        target, source = ([tuple(random.choice([None, *range(5)]) for _ in "kv") for _ in range(random.randrange(9))] for _ in range(2))
        (on, joins), (kinds, clauses) = random.choice(list(ON.items())), clauses_of(random)
        if not clauses:
            continue
        store(file, "t", target)
        store(file, "s", source)
        sql, result = f"MERGE INTO t USING s ON {on} {clauses}", merged(target, source, joins, kinds)
        if result:
            file.statement(sql, result[0], duckdb=False)
        else:
            file.refused("Invalid", "more than one row", sql)
        see(file, *(result[1:] if result else [target]), names=NAMES[:2])
        outcomes["refused" if not result else "changed" if result[0] else "same"] += 1


FILES = {f.__name__: f for f in (updates, merges, conflicts, random_updates, random_merges)}
