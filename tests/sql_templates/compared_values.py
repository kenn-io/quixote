"""A value keeps its value when it is compared with one of another type: in BETWEEN, and as an element of a list or a key of a map."""
import itertools

SETUP = ["""CREATE TABLE t (id BIGINT, i INTEGER, b BIGINT, u UBIGINT, d DECIMAL(3,1), f DOUBLE, ts TIMESTAMP, il INTEGER[], ul UTINYINT[], fl DOUBLE[], gl FLOAT[], dl DECIMAL(3,1)[],
  al DATE[], bl UBIGINT[], m MAP(INTEGER, VARCHAR), md MAP(DECIMAL(3,1), VARCHAR))""",
         """INSERT INTO t VALUES
  (0, 1, 1, 1, 1.5, 1.0, '2024-01-01'::TIMESTAMP, [1, 3], [1], [1.0], [0.1], [1.5], ['2024-01-01'::DATE], [18446744073709551615, 5], MAP([1, 3], ['a', 'c']), MAP([1.5::DECIMAL(3,1)], ['a'])),
  (1, 10, 1000, 18446744073709551615, 10.0, 2.5, '2024-01-02 12:00:00'::TIMESTAMP, [2, 3], [], [2.5, 10], [2.5, 10], [2.5, 10.0], ['2024-01-02'::DATE], [0, 9223372036854775808], MAP([2], ['b']), MAP([10.0::DECIMAL(3,1)], ['b'])),
  (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, [NULL, 2], NULL, NULL, NULL, NULL, NULL, NULL, NULL)"""]

BETWEEN = [
    # An integer beside a decimal bound: 10 has more digits than 1.
    "1 BETWEEN 10 AND 2.5", "-1 BETWEEN -10 AND 2.5", "1 BETWEEN 2.5 AND 10", "2.5 BETWEEN 1 AND 10", "100 NOT BETWEEN 2.5 AND 1000", "1 BETWEEN 10 AND 2.5::DOUBLE",
    "5 BETWEEN b AND 9.5", "5 BETWEEN i AND 9.5", "5 BETWEEN b AND d", "5 NOT BETWEEN d AND b", "1 BETWEEN u AND 2.5", "i BETWEEN b AND d", "b BETWEEN 1 AND 2.5",
    "b BETWEEN NULL AND 2.5", "5 BETWEEN b AND '9.5'"]
# An element or a key can only be equal to a value of its own type. Rounded, 2.46 would be there, and -1 has the bits of the largest UBIGINT.
FOUND = {
    "il": ["2.5", "2.0", "2", "2.5::DOUBLE", "1e10", "99999999999", "'nan'::DOUBLE", "b", "d", "f", "'3'", "NULL", "NULL::DOUBLE"],
    "ul": ["256", "-1", "2", "2.5", "i", "d"], "fl": ["10", "2.5", "d"], "gl": ["0.1", "0.1::DOUBLE", "10", "d", "f"], "dl": ["1000", "10", "2.55", "2.50", "b", "f", "id * 0 + 2.46", "(id * 0 + 2.46)::DOUBLE"], "bl": ["-1", "id - 1", "u", "5", "f"],
    "al": ["TIMESTAMP '2024-01-01 12:00:00'", "TIMESTAMP '2024-01-01'", "ts", "'2024-01-01'", "TIMESTAMP_NS '1677-09-21 12:00:00'"]}
KEYS = {"m": ["2.5", "3.0", "3", "99999999999", "d", "b", "'3'", "f", "NULL::DOUBLE"], "md": ["1.5", "1.55", "1000", "i", "b", "f", "id * 0 + 1.46"]}


def constants(file):
    for sql in SETUP:
        file.statement(sql)
    asked = BETWEEN + [f"list_contains({l}, {v})" for l, values in FOUND.items() for v in values] + [f"{m}[{v}]" for m, values in KEYS.items() for v in values]
    for some in itertools.batched(asked, 10):
        file.query(f"SELECT id, {', '.join(f'{e} AS x{n}' for n, e in enumerate(some))} FROM t ORDER BY id")
    for condition in ("list_contains(il, 2.5)", "NOT list_contains(il, 2.5)", "m[2.5] IS NULL", "5 BETWEEN b AND 9.5"):
        file.query(f"SELECT id FROM t WHERE {condition} ORDER BY id")
    file.query("SELECT m['3'] AS v FROM t ORDER BY id")
    # Another name for m[...], which gives a list in DuckDB.
    file.query("SELECT id, element_at(m, 3) AS a, element_at(m, 2.5) AS b, element_at(md, 10) AS c FROM t ORDER BY id", ["id int64", "a utf8", "b utf8", "c utf8"],
               [(0, "c", None, None), (1, None, None, "b"), (2, None, None, None)])
    # A list without elements, or none, does not need the value. DuckDB divides.
    for value in ("(1 // (id - id))::DOUBLE", "1 // (id - id)"):
        file.query(f"SELECT list_contains(il, {value}) AS v FROM t WHERE il IS NULL UNION ALL SELECT list_contains(ul, {value}) FROM t WHERE len(ul) = 0",
                   ["v boolean"], [(None,), (False,)])
    file.refused("Invalid", "cannot be converted", "list_contains(il, 'x')", "m['x']", form="SELECT {} FROM t")
    file.refused("Invalid", "expected ISO date", "list_contains(al, 'x')", form="SELECT {} FROM t")
    file.refused("Invalid", "division", "list_contains(il, 1 // (id - 1))", "m[1 // (id - 1)]", form="SELECT {} FROM t")


KINDS = {"INTEGER": ["0", "1", "-5", "2147483647"], "UBIGINT": ["0", "1", "9223372036854775808", "18446744073709551615"], "DOUBLE": ["0.5", "-1.0", "'inf'", "'nan'"],
         "DECIMAL(5,2)": ["0.50", "1.00", "-3.25", "999.99"], "VARCHAR": ["''", "'a'", "'ab'", "'a text of more than twelve'"], "BLOB": ["''", "'a'", "'\\xFF'", "'\\x00'"],
         "DATE": ["'1969-12-31'", "'2024-01-01'", "'2024-01-02'", "'2025-01-01'"], "BOOLEAN": ["false", "true"]}


def columns(file):
    """A value of each row in the list and the map of that row, and what is found there once more."""
    for number, (kind, texts) in enumerate(KINDS.items()):
        pool = [f"{value}::{kind}" for value in texts]
        pick = lambda k: "NULL" if k % 7 == 3 else pool[k % len(pool)]  # noqa: E731
        list_of = lambda values: f"[{', '.join(values)}]::{kind}[]"  # noqa: E731
        rows = []
        for k in range(90):
            items = "NULL" if k % 11 == 4 else list_of(pick(k * 5 + j) for j in range(k % 5))
            pairs = "NULL" if k % 13 == 6 else f"MAP({list_of(pool[:k % 5])}, {list_of(pick(k + j) for j in range(min(k % 5, len(pool))))})"
            rows.append(f"({k}, {pick(k)}, {items}, {pairs})")
        file.statement(f"CREATE TABLE t{number} (nr BIGINT, v {kind}, l {kind}[], m MAP({kind}, {kind}))")
        file.statement(f"INSERT INTO t{number} VALUES\n  " + ",\n  ".join(rows))
        file.compare(f"t{number}", ["list_contains(l, v)", "m[v]", "m[m[v]]"])


FILES = {"constants": constants, "columns": columns}
