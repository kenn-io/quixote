"""Aggregates over so many groups that a small limit writes them to disk, where the rows of a group are far apart. Several threads and several files each have a part
of it."""

ROWS, GROUPS = 21_000, 7_001
# No key is there twice in a group, so there is one right row.
KEYS = {"BIGINT": "{n} - 500000", "UBIGINT": "9223372036854275808::UBIGINT + {n}::UBIGINT", "DOUBLE": "({n} - 500000) / 7", "DECIMAL(12, 2)": "(({n} - 500000) * 0.01)::DECIMAL(12, 2)"}
TYPES = {"TINYINT": "i % 100", "SMALLINT": "i % 9000", "INTEGER": "i", "BIGINT": "i * 104729", "UTINYINT": "i % 250", "UBIGINT": "18446744073709551615 - i::UBIGINT", "FLOAT": "i / 4",
         "DOUBLE": "i / 8", "DECIMAL(15, 2)": "i * 0.01", "DECIMAL(38, 0)": "(i - 10000)::DECIMAL(38, 0) * 10000000000000000000000000", "BOOLEAN": "i % 3 = 0", "DATE": "DATE '2000-01-01' + (i % 9000)::INTEGER",
         "VARCHAR": "'é🌍 ' || i", "BLOB": "encode('ü' || i)"}


def kept(file):
    for kind, key in KEYS.items():
        name = kind.split("(")[0].lower()
        file.statement(f"CREATE TABLE {name} AS SELECT i * 7919 % {GROUPS} AS g, CASE WHEN i % 11 <> 0 THEN {key.format(n='(i * 104729 % 1000003)')} END AS k, "
                       f"CASE WHEN i % 3 <> 0 THEN i - 10000 END AS v, {TYPES['DECIMAL(38, 0)']} AS w FROM range({ROWS}) t(i)")
        file.query(f"SELECT g, arg_min(v, k) AS a, arg_max(v, k) AS b, first(v ORDER BY k NULLS LAST) AS c, arg_max(w, k) AS d, count(DISTINCT v) AS e, min(k) AS f, max(k) AS h "
                   f"FROM {name} WHERE k IS NOT NULL GROUP BY g")
        file.query(f"SELECT g, count(DISTINCT v) AS a, count(DISTINCT k) AS b FROM {name} GROUP BY g ORDER BY b, a, g DESC LIMIT 20", nosort=True)
        file.query(f"SELECT g FROM {name} GROUP BY g ORDER BY arg_min(v, k) DESC NULLS LAST, g LIMIT 20", nosort=True)


def values(file):
    """One value of each type in each group, in the first or in the last third of the rows."""
    columns = ", ".join(f"CASE WHEN i // {GROUPS} = {n} THEN {value} END::{kind} AS v{n}_{j}" for j, (kind, value) in enumerate(TYPES.items()) for n in (j % 3,))
    file.statement(f"CREATE TABLE t AS SELECT i % {GROUPS} AS g, i, {columns} FROM range({GROUPS * 3}) t(i)")
    picks = [f"any_value(v{j % 3}_{j}) AS x{j}" for j in range(len(TYPES))]
    for part in (picks[:7], picks[7:]):
        file.query(f"SELECT g, {', '.join(part)}, count(*) AS n FROM t GROUP BY g")


def spreads(file):
    """Finite and other numbers in the parts of a group, and parts so far from each other that the difference is infinite."""
    file.statement(f"CREATE TABLE t AS SELECT i % {GROUPS} AS g, CASE WHEN i % {GROUPS} % 50 = 3 THEN 'inf'::DOUBLE WHEN i % {GROUPS} % 50 = 4 AND i > {GROUPS} THEN '-inf'::DOUBLE "
                   f"WHEN i % {GROUPS} % 50 = 5 THEN 'nan'::DOUBLE WHEN i % {GROUPS} % 50 = 6 THEN CASE WHEN i < {GROUPS} THEN 1e308 ELSE -1e308 END WHEN i % 5 <> 1 THEN (i // {GROUPS} * 3 + i % 4) / 4 END AS x FROM range({GROUPS * 3}) t(i)")
    for call in ("var_pop", "var_samp", "stddev_pop", "stddev_samp"):
        # An answer that is no number has to be one of the groups with such numbers.
        file.query(f"SELECT g, CASE WHEN g % 50 BETWEEN 3 AND 6 THEN isnan({call}(x))::VARCHAR ELSE round({call}(x), 9)::VARCHAR END AS a FROM t GROUP BY g",
                   duckdb=f"SELECT g, CASE WHEN g % 50 BETWEEN 3 AND 6 THEN 'true' ELSE round({call}(x) FILTER (WHERE abs(x) < 1e300), 9)::VARCHAR END AS a FROM t GROUP BY g")
        file.query(f"SELECT g, round({call}(x), 9) AS a FROM t WHERE g % 50 > 6 GROUP BY g ORDER BY a DESC NULLS LAST, g LIMIT 20", nosort=True)


FILES = {"kept": kept, "values": values, "spreads": spreads}
