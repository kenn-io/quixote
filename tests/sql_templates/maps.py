# SPDX-License-Identifier: MIT
"""MAP {key: value} and MAP(keys, values), what is read from them, and where they can stand."""
from lists import query, table

ROWS = 30
KEYS = [None if i % 11 == 4 else [f"k{(i * 7 + j) % 40}" for j in range(i % 6)] for i in range(ROWS)]


def rows():
    def items(values):
        return "NULL" if values is None else f"[{', '.join('NULL' if v is None else repr(v) for v in values)}]"
    for i in range(ROWS):
        keys = KEYS[i]
        yield ", ".join(map(str, [
            i, "NULL" if i % 7 == 3 else f"'key {i % 5}'", "NULL" if i % 4 == 1 else i - 9, i / 4, i / 4, f"DATE '2024-01-{i + 1:02}'", items(keys),
            items(None if i % 13 == 6 else [None if j == 2 else i + j for j in range(len(keys or []))]), f"{{'a': {i}, 'b': [{i}, NULL]}}",
            # More keys than are compared in pairs, in no order. In one row the first one comes again.
            items([f"{j * 17 % 50} {i}" for j in range(50)] + ([f"0 {i}"] if i == 20 else []))]))


T = ("id BIGINT, k VARCHAR, n INTEGER, f DOUBLE, d DECIMAL(8, 2), day DATE, ks VARCHAR[], vs BIGINT[], s STRUCT(a BIGINT, b BIGINT[]), many VARCHAR[]", ",\n  ".join(f"({row})" for row in rows()))

VALUES = [
    "MAP {'a': 1, 'b': 2}", "map{'a':n}", "MAP {}", "MAP()", "MAP {'a': NULL, 'b': n}", "MAP {id: k}", "MAP {f: n, 0.1 + id: 1}", "MAP {d: day}", "MAP {day: d, day + 1::INTEGER: 0}",
    "MAP {id: s, -1: {'a': 7, 'b': [8]}}", "MAP {s: id}", "MAP {[id, n]: [k]}", "MAP {'x': MAP {id: k}, 'y': MAP {}, 'z': NULL}", "MAP {coalesce(k, 'none'): n, 'k' || id: id}",
    "MAP {'b': 1, 'a': 2}", "MAP(['a', 'b'], [n, id])", "MAP(ks, vs)", "MAP(ks, ks)", "MAP(['x' || id], [s])", "MAP(NULL, ks)", "MAP([], [])", "MAP(ks[2:], vs[2:])",
    "MAP([id, id + 1], [ks, NULL])", "[MAP {'a': id}, MAP {}, NULL]", "{'m': MAP(ks, vs), 'n': n}", "coalesce(MAP(ks, vs), MAP {'none': 0})", "coalesce(MAP(ks, vs), MAP {})",
    "CASE WHEN id % 3 = 0 THEN MAP {'a': id} WHEN id % 3 = 1 THEN MAP {} END", "MAP {'a': id}['a']", "MAP {'a': id, 'b': n}[k]",
    "MAP {'key 1': id, 'key 2': n, 'key 3': NULL}[k]", "MAP {'key 1': 'x', 'key 4': k}[k]", "MAP {3: 'x', -5: 'y'}[n]", "MAP {3: 1, 4: 2}[f]", "MAP {1.25: 1, 2: 7}[d]",
    "MAP {DATE '2024-01-03': 1.5, DATE '2024-01-09': 2}[day]", "MAP {true: 1}[n > 3]", "MAP {0.5::DOUBLE: 1}[f]", "MAP {[1]: 2}[[id]]", "MAP {'a': 1}[NULL]", "MAP(ks, vs)['k7']", "MAP {id: k}[id]",
    "map_keys(MAP {'a': n, 'b': 1})", "map_values(MAP {'a': n, id::VARCHAR: 1})", "map_keys(MAP(ks, vs))", "map_values(MAP(ks, vs))[2:]",
    "CASE WHEN id % 2 = 0 THEN map_keys(MAP {'a': n, 'b': 1}) ELSE ['c', k] END", "CASE WHEN id % 2 = 1 THEN map_keys(MAP {'a': n, 'b': 1}) ELSE ['c', k] END",
    "CASE WHEN id % 3 = 0 THEN map_keys(MAP {'a': 'b'}) ELSE map_values(MAP {'a': 'b'}) END", "[map_keys(MAP {'a': 'b'}), ['x'], map_values(MAP {'y': k})]",
    "cardinality(MAP(ks, vs))", "MAP {'a': n} = MAP {'a': id - 9}", "MAP {'a': 1, 'b': 2} = MAP {'b': 2, 'a': 1}", "MAP(many[1:50], many[1:50])",
]

# DuckDB gives a whole number beside a decimal more digits, and counts in UBIGINT.
THEIRS = {"MAP {day: d, day + 1::INTEGER: 0}": "MAP {day: d, day + 1::INTEGER: 0::DECIMAL(8, 2)}", "cardinality(MAP(ks, vs))": "cardinality(MAP(ks, vs))::BIGINT",
          "MAP {DATE '2024-01-03': 1.5, DATE '2024-01-09': 2}[day]": "MAP {DATE '2024-01-03': 1.5, DATE '2024-01-09': 2.0}[day]"}

STATEMENTS = [
    "SELECT MAP {'a': id % 2} AS m, count(*) AS c FROM t GROUP BY m ORDER BY c, m", "SELECT max(MAP {'a': id}) AS m, min(MAP(ks, vs)) AS n FROM t",
    "SELECT count(DISTINCT MAP {id % 3: 'x'}) AS c FROM t", "SELECT id FROM t WHERE MAP {'key 1': 1, 'key 2': 2}[k] = 2 ORDER BY id", "SELECT id FROM t ORDER BY MAP {'a': -id}",
    "SELECT * FROM (VALUES (1, MAP {'a': 1}), (2, MAP {'b': 2, 'c': NULL})) v(i, m) ORDER BY i", "SELECT MAP(list(id ORDER BY id), list(f ORDER BY id)) AS m FROM t WHERE id < 5",
    "SELECT MAP {'top': (SELECT max(id) FROM t)} AS m", "SELECT map, MAP {'a': map}['a'] AS x FROM (VALUES (1), (2)) AS map(map) WHERE map.map > 1",
]

# Only the rows that are read can fail, each with the condition that leaves these out.
GOOD = {"MAP {k: id}": "k IS NOT NULL", "MAP {id: 1, 7: 2}": "id <> 7", "MAP(many, many)": "id <> 20", "MAP(ks, vs)": "id < 100"}

SAME, NULL_KEY, PAIRS = "the keys of a map must be different", "a key of a map cannot be NULL", "MAP requires as many values as keys"
REFUSED = {
    ("Invalid", NULL_KEY): ["MAP {NULL: 1}", "MAP {k: 1}", "MAP {'key 1': 1, NULL: 2}[k]"],
    ("Invalid", SAME): ["MAP {'a': 1, 'a': 2}", "MAP {1: 'x', 1.0: 'y'}", "MAP {id: 1, 7: 2}", "MAP {0.0::DOUBLE: 1, -0.0::DOUBLE: 2}", "MAP {'nan'::DOUBLE: 1, 'nan'::DOUBLE: 2}", "MAP(many, many)",
                        "MAP {'key 1': 1, 'key 1': 2}[k]"],
    ("Invalid", PAIRS): ["MAP(['a', 'b'], [1])", "MAP(ks, many)"], ("Invalid", "invalid integer division"): ["MAP {'none': 1 // (id - 5), 'key 1': 2}[k]", "MAP {1 // (id - 5): 1}"],
    ("Invalid", "a list of keys and a list of values"): ["MAP(ks)"], ("Type", "a list of keys and a list of values, got int64"): ["MAP(id, ks)"],
    ("Invalid", "'x' cannot be converted to int64"): ["MAP {'a': 1, 'b': 'x'}"], ("Invalid", "expected ':'"): ["MAP {'a': 1, 'b'}"], ("Invalid", "expected '}'"): ["MAP {'a': 1"],
}


def values(file):
    table(file, *T)
    for one in file.all(value=VALUES, rows=["", "WHERE id % 3 = 1 "]):
        ours, theirs = (f"SELECT id, {value} AS x FROM t {one['rows']}ORDER BY id" for value in (one["value"], THEIRS.get(one["value"], one["value"])))
        query(file, ours, theirs)


def statements(file):
    table(file, *T)
    for sql in STATEMENTS:
        query(file, sql)
    for value, good in GOOD.items():
        query(file, f"SELECT id, CASE WHEN {good} THEN {value} END AS x FROM t ORDER BY id")
        query(file, f"SELECT id, {value} AS x FROM t WHERE {good} ORDER BY id")
    for (kind, message), refused in REFUSED.items():
        file.refused(kind, message, *refused, form="SELECT {} FROM t")


FILES = {"values": values, "statements": statements}
