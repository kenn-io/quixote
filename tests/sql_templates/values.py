"""Rows of VALUES, NULLs without a type, and texts that become numbers."""
from decimal import Decimal as D
import re

import pyarrow as pa

ROWS = [
    "(1), (2), (3)", "(3), (NULL), (1)", "(NULL), (NULL)", "(1, 'a'), (2, NULL), (NULL, 'c')",
    # A column has one type for all of its rows.
    "(1), (2.5), (-3)", "(1), (3000000000)", "(1.5), (2.25::DOUBLE)", "(true), ('f'), (NULL)", "('a'), (''), ('ä€😀'), ('it''s')", "('a'::BLOB), ('\\xAA'::BLOB)", "(1.10), (22.333)",
    "(TIME '01:02:03'), ('04:05:06')", "(TIMESTAMP '2024-01-02 03:04:05'), (DATE '2024-01-02')", "(1), ('2')", "(DATE '2024-01-01'), ('2024-02-02')",
    # Constants that take a computation.
    "(-1), (1 + 2 * 3), (CAST('7' AS INTEGER)), (length('abcd'))", "('a' || 'b'), (upper('c')), (nullif('x', 'x'))", "(DATE '2024-01-31' + 1), (make_date(2020, 2, 29))",
    "(CASE WHEN 1 < 2 THEN 5 END), (coalesce(NULL, 6))",
    # Structs, and nulls of nested types.
    "(struct_pack(a := 1, b := 'x')), (NULL), (struct_pack(a := 2, b := ''))", "(1, NULL::BIGINT[]), (2, NULL)"]
# Fifty rows of these at once.
NESTED = {
    "a INTEGER[], b STRUCT(x DOUBLE, y VARCHAR[]), c DATE[][]": [
        "([1, NULL], {'x': 1, 'y': ['p', '']}, [['2024-01-02'], [], NULL])", "([], {'y': NULL}, [])", "(NULL, NULL, NULL)", "([2.4, '7'], {'y': [], 'x': 2.5}, [[NULL]])",
        "(coalesce([1 + 2], []), {'x': NULL, 'y': ['a' || 'b', NULL]}, [[DATE '2024-02-29' + 1]])"],
    "a STRUCT(k BIGINT, v STRUCT(d DECIMAL(9,2), b BLOB, t TIMESTAMP))[], b BOOLEAN[]": [
        "([{'k': 9007199254740993, 'v': {'d': '1.255', 'b': X'00FF', 't': '2024-01-02 03:04:05'}}, NULL], [true, NULL, 1 < 0])", "([{'v': NULL, 'k': 1}, {'k': NULL}], [])"]}
FORMS = ["VALUES {}", "SELECT * FROM (VALUES {}) v", "WITH x AS (VALUES {}) SELECT * FROM x UNION ALL SELECT * FROM x", "VALUES {} LIMIT 2 OFFSET 1"]
IN_QUERIES = [
    "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) v(n, s) WHERE n > 1", "SELECT sum(n) AS s, max(s) AS m FROM (VALUES (1, 'a'), (2, 'b')) v(n, s)",
    "SELECT * FROM (VALUES (1), (2), (1)) v(n) JOIN (VALUES (1, 'x'), (2, 'y')) w(n, s) USING (n)",
    "SELECT * FROM (VALUES (1), (2)) v(n) WHERE n IN (VALUES (2), (3), (NULL))", "SELECT * FROM (VALUES (3, 'c'), (1, 'a'), (2, 'b')) v(n, s) ORDER BY 1 DESC",
    "WITH RECURSIVE r(n) AS (VALUES (1), (2), (5) UNION ALL SELECT n + 3 FROM r WHERE n < 9) SELECT * FROM r",
    "SELECT a, (SELECT count(*) FROM (VALUES (1), (2), (2)) v(n) WHERE n = a) AS c FROM (VALUES (1), (2), (3)) t(a) ORDER BY a"]


def names(theirs):
    """DuckDB counts columns without a name from 0, and has a type for a NULL that has none. A BIGINT beside a decimal has 19 digits."""
    return [(re.sub(r"^col(\d+)$", lambda m: f"col{int(m[1]) + 1}", name), kind.replace("null", "int32").replace("(11, 1)", "(20, 1)")) for name, kind in theirs]


def rows(file):
    for values in ROWS:
        for form in FORMS:
            # The rows come as they are written, also without ORDER BY.
            file.query(form.format(values), names, whole="int64", nosort=True)
    for sql in IN_QUERIES:
        file.query(sql, whole="int64")
    # An element of a list is computed when the row is read, so such a row is no row of constants and interrupts the others.
    structs = ["{'a': %d}" % k if k % 3 else "NULL" for k in range(60)]
    mixed = ", ".join(f"({k}, {struct}, {f'([{k}])[1]' if k % 7 == 3 or k > 55 else k})" for k, struct in enumerate(structs))
    file.query(f"VALUES {mixed}", names, whole="int64", nosort=True)
    for number, (columns, values) in enumerate(NESTED.items()):
        file.statement(f"CREATE TABLE nested{number} ({columns})")
        file.statement(f"INSERT INTO nested{number} VALUES {', '.join(values[k % len(values)] for k in range(50))}")
        file.query(f"SELECT * FROM nested{number}", nosort=True)
    file.query("SELECT * FROM (VALUES ([1], {'a': 1}), ([2.5, NULL], {'b': 'x'}), ([], NULL)) v(l, s)", names, whole="int64", nosort=True)


# A column that is a bare NULL takes the type of what it meets, as the NULL itself does.
SOURCES = ["(SELECT NULL AS h) q, u", "(SELECT k AS j, NULL AS h FROM u) q, u", "(SELECT h FROM (SELECT NULL AS h) p) q, u", "(SELECT k AS j, NULL AS h, count(*) AS n FROM u GROUP BY k) q, u",
           "(SELECT NULL AS h UNION ALL SELECT NULL) q, u", "u LEFT JOIN (SELECT 1 AS j, NULL AS h) q ON j = k"]
OTHERS = ["'x'", "u.s", "3", "1.5", "true", "DATE '2024-01-01'", "u.d", "u.l", "TIMESTAMP '2024-01-01'"]
WITH_NULL = [
    "h IN ('x', 'y')", "h NOT IN ('x')", "'x' IN (h, 'x')", "h BETWEEN 'a' AND 'b'", "coalesce(h, 'x')", "coalesce(h, u.d)", "nullif('x', h)",
    "greatest(h, 'x')", "CASE WHEN k = 1 THEN h ELSE 'x' END", ("CASE h WHEN 'x' THEN 1 ELSE 2 END", "int64"), "[h, 'x']", ("h || 'x'", "utf8"),
    "length(h)", "h IN (SELECT s FROM u)", "h = ANY (SELECT s FROM u)", "(SELECT max(v.s) FROM u v WHERE v.s <> h)", "strftime(h, '%Y')",
    "bool_and(h) OVER ()"]
PLACES = ["SELECT count(*) AS n FROM (SELECT NULL AS h) q JOIN u ON q.h = u.s", "SELECT count(*) AS n FROM u LEFT JOIN (SELECT NULL AS h) q ON q.h = u.s",
          "SELECT count(*) AS n FROM u WHERE NOT EXISTS (SELECT 1 FROM (SELECT NULL AS h) q WHERE q.h = u.s)", "SELECT k, y FROM u, LATERAL (SELECT coalesce(h, u.s) AS y FROM (SELECT NULL AS h) q) l",
          "WITH c AS (SELECT NULL AS h) SELECT count(*) AS n FROM c WHERE h = 'x' OR h IS NULL"]


def untyped_nulls(file):
    file.statement("CREATE TABLE u AS SELECT nr, nr AS k, CASE nr WHEN 1 THEN 'x' ELSE 'a' END AS s, CASE nr WHEN 1 THEN DATE '2022-01-08' END AS d, CASE nr WHEN 1 THEN [1::BIGINT] END AS l FROM (SELECT i::BIGINT AS nr FROM range(1, 3) r(i)) q")
    for source in SOURCES:
        file.query("SELECT k, " + ", ".join(f"h = {other} AS a{k}, {other} <> h AS b{k}, h IS DISTINCT FROM {other} AS c{k}" for k, other in enumerate(OTHERS)) + f" FROM {source}")
        for other in OTHERS:
            if other != "u.l":  # A join by lists is not supported.
                file.query(f"SELECT k FROM {source} WHERE h = {other}")
    file.compare("u, (SELECT NULL AS h) q", WITH_NULL, rows=" WHERE k = 2")
    for sql in PLACES:
        file.query(sql)
    # Where nothing else gives it a type, it is an INTEGER.
    for expression, kind in {"h": "int32", "max(h)": "int32", "sum(h)": "int64", "max(h) OVER ()": "int32", "sum(h) OVER ()": "int64", "abs(h)": "int32", "CASE WHEN true THEN h END": "int32"}.items():
        file.query(f"SELECT {expression} AS r FROM (SELECT NULL AS h) q", [f"r {kind}"], [[None]])


NUMBER = re.compile(r"[ \t\n\r\v\f]*([-+]?)([0-9]*)(?:(\.)([0-9]*))?(?:[eE]([-+]?[0-9]+))?[ \t\n\r\v\f]*")
WHOLE = {"TINYINT": (-(2**7), 2**7 - 1), "INTEGER": (-(2**31), 2**31 - 1), "BIGINT": (-(2**63), 2**63 - 1), "UBIGINT": (0, 2**64 - 1)}
DECIMALS = {"DECIMAL(4, 1)": (4, 1), "DECIMAL(18, 4)": (18, 4), "DECIMAL(18, 18)": (18, 18), "DECIMAL(38, 10)": (38, 10)}


def expected(text, type_name):
    match = NUMBER.fullmatch(text)
    if not match or not (match[2] or match[4]):
        return None
    sign, whole, point, fraction, exponent = match.groups()
    scale = DECIMALS[type_name][1] if type_name in DECIMALS else 0
    power = int(exponent or 0)
    if not -32768 <= power <= 32767:
        return None
    scaled = int(whole + (fraction or ""))
    shift = power + scale - len(fraction or "")
    if scaled and shift > 40:
        return None
    # Halves are rounded away from zero.
    scaled = scaled * 10 ** min(shift, 40) if shift >= 0 else (scaled * 2 + 10 ** min(-shift, 100)) // (2 * 10 ** min(-shift, 100))
    if sign == "-":
        scaled = -scaled
    if type_name in DECIMALS:
        return D(f"{scaled}e-{scale}") if abs(scaled) < 10 ** DECIMALS[type_name][0] else None
    low, high = WHOLE[type_name]
    # -0 is a number without a sign, but -0.4 is not.
    if low == 0 and sign == "-" and (point or exponent or scaled):
        return None
    return scaled if low <= scaled <= high else None


def written(rng):

    def digits(count):
        return "".join(rng.choices("0123456789", k=count)) if rng.random() < 0.8 else rng.choice("09") * count

    # Eight digits are read at once, and a result of up to 18 is computed on the way.
    lengths = [0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 18, 19, 20, 24]
    for _ in range(1200):
        text = rng.choice(["", "", "-", "+"]) + digits(rng.choice(lengths))
        if rng.random() < 0.5:
            text += "." + digits(rng.choice([0, 1, 2, 4, 5, 8, 9, 18, 19]))
        if rng.random() < 0.1:
            text += rng.choice("eE") + rng.choice(["", "-", "+"]) + digits(rng.choice([0, 1, 2]))
        if rng.random() < 0.1:
            text = rng.choice([" ", "\t\n"]) + text + rng.choice(["", " "])
        if text and rng.random() < 0.15:
            at = rng.randrange(len(text))
            text = text[:at] + rng.choice([".", "-", " ", "a", "/", ":", "é", "e", ","]) + text[at + rng.randrange(2) :]
        yield text


EDGES = ["", " ", "-", "+", ".", "-.", "0", "-0", "-0.4", "-0.5", "0.5", ".5", "5.", "12345678", "12345678.", "1234567:", "/2345678", "1.2.3"]
EDGES += ["999999999999999999", "999999999999999999.5", "9223372036854775807", "9223372036854775808", "-9223372036854775808"]
EDGES += ["-9223372036854775809", "18446744073709551615", "18446744073709551616", "127.4", "127.5", "-128.4", "-128.5", "0" * 30 + "7"]


def numbers(file):
    """Against exact arithmetic. DuckDB refuses some valid numbers, and rounds others twice."""
    source = EDGES + list(written(file.random))
    file.arrow("t", pa.table({"s": source}))
    for kind in [*WHOLE, *DECIMALS]:
        arrow = pa.decimal128(*DECIMALS[kind]) if kind in DECIMALS else {"TINYINT": pa.int8(), "INTEGER": pa.int32(), "BIGINT": pa.int64(), "UBIGINT": pa.uint64()}[kind]
        file.table_of(f"SELECT nr, TRY_CAST(s AS {kind}) AS v FROM t ORDER BY nr", pa.table({"nr": range(len(source)), "v": pa.array([expected(text, kind) for text in source], arrow)}))


FILES = {"rows": rows, "untyped_nulls": untyped_nulls, "numbers": numbers}
