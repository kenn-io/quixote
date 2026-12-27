"""Operators and casts of whole numbers, against Python's arithmetic. DuckDB would not do: it fails where Quixote goes around at the
end of a type."""
import functools
import math

BITS = {"TINYINT": 8, "SMALLINT": 16, "INTEGER": 32, "BIGINT": 64, "UTINYINT": 8, "USMALLINT": 16, "UINTEGER": 32, "UBIGINT": 64}
ROWS = 600  # At least. The engine evaluates 256 at once, so they fill two of its blocks and a part of a third.
# The result has the wider one of two types.
PAIRS = [("TINYINT", "BIGINT"), ("BIGINT", "TINYINT"), ("UTINYINT", "BIGINT"), ("INTEGER", "BIGINT"), ("UINTEGER", "BIGINT"),
         ("TINYINT", "SMALLINT"), ("UTINYINT", "INTEGER"), ("SMALLINT", "UTINYINT"), ("USMALLINT", "UTINYINT"), ("UTINYINT", "UINTEGER")]


def limits(kind):
    bits = BITS[kind]
    return (0, 2**bits - 1) if kind[0] == "U" else (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1)


def arrow(kind):
    return f"{'u' if kind[0] == 'U' else ''}int{BITS[kind]}"


def quotient(a, b):
    return abs(a) // abs(b) * (1 if (a < 0) == (b < 0) else -1)


def operators(kind):
    """The operators that have a value for all numbers of a type, and those that fail for some, which is None."""
    low, high = limits(kind)
    bits = BITS[kind]
    around = lambda x: (x - low) % (high - low + 1) + low  # noqa: E731
    fits = lambda x: x if low <= x <= high else None  # noqa: E731
    always = {
        "a + b": lambda a, b: around(a + b), "a - b": lambda a, b: around(a - b), "a * b": lambda a, b: around(a * b),
        "a & b": lambda a, b: a & b, "a | b": lambda a, b: a | b, "xor(a, b)": lambda a, b: a ^ b,
        "a >> b": lambda a, b: a >> b if 0 <= b < bits else 0,
        "a / b": lambda a, b: float(a) / float(b) if b else math.copysign(math.inf, a) if a else math.nan,
        "a < b": lambda a, b: a < b, "a <= b": lambda a, b: a <= b, "a = b": lambda a, b: a == b, "a <> b": lambda a, b: a != b}
    fails = {
        "a % b": lambda a, b: a - b * quotient(a, b) if b else None, "a // b": lambda a, b: fits(quotient(a, b)) if b else None,
        "a << b": lambda a, b: None if a < 0 or b < 0 or a and b >= bits else fits(a << (b if a else 0))}
    alone = {"~a": lambda a, b: around(~a), "sign(a)": lambda a, b: (a > 0) - (a < 0), "round(a)": lambda a, b: a, "floor(a)": lambda a, b: a}
    alone |= {f"trunc(a, {-n})": lambda a, b, tens=10**n: tens * quotient(a, tens) for n in (1, 3, 18, 19, 20)} | ({"-a": lambda a, b: around(-a)} if low else {})
    # A half goes away from zero.
    rounds = {f"round(a, {-n})": lambda a, b, tens=10**n: fits(tens * quotient(a + (tens // 2 if a > 0 else -tens // 2), tens)) for n in (1, 2, 4, 9, 18, 19, 20)}
    return always, fails, alone, {"abs(a)": lambda a, b: fits(abs(a))} | rounds


def result(expression, kind):
    if any(word in expression for word in (" < ", " <= ", " = ", " <> ")):
        return "boolean"
    return "float64" if " / " in expression else arrow(kind)


def numbers(file, kind):
    low, high = limits(kind)
    known = {low, low + 1, high - 1, high, 0, 1, 2, 7, BITS[kind] - 1, BITS[kind]} | ({-1, -2, -7} if low else set())
    if BITS[kind] == 64:  # The engine divides in 32 bits if both numbers fit.
        known |= {2**31, 2**32, 2**32 + 5}
    return [*sorted(known), *(file.random.randint(low, high) for _ in range(3)), None]


def value(f, a, b):
    return None if a is None or b is None else f(a, b)


def repeat(file, name, columns, source, pairs):
    """A table with the rows of `source` several times, and these rows."""
    copies = ROWS // len(pairs) + 1
    file.statement(f"CREATE TABLE {name} (i BIGINT, {', '.join(f'{column} {kind}' for column, kind in columns.items())})")
    file.statement(f"INSERT INTO {name} SELECT r.i * {len(pairs)} + n, {', '.join(columns)} FROM range({copies}) AS r(i), {source}")
    return [(copy * len(pairs) + n, a, b) for copy in range(copies) for n, (a, b) in enumerate(pairs)]


def ask_all(file, table, expressions, rows):
    """`expressions` has the function and the type of each. `rows` has i, a and b."""
    names = ["i int64", *(f"x{k} {kind}" for k, (_, kind) in enumerate(expressions.values()))]
    for where, keep in (("", 10), (" WHERE i % 10 < 7", 7)):
        file.query("SELECT i, " + ", ".join(f"{e} AS x{k}" for k, e in enumerate(expressions)) + f" FROM {table}{where} ORDER BY i",
                   names, [(i, *(value(f, a, b) for f, _ in expressions.values())) for i, a, b in rows if i % 10 < keep])


MESSAGES = {"a % b": "invalid modulo", "a // b": "invalid integer division", "a << b": "left shift out of range"}


def ask_one(file, table, expression, f, kind, works, rows):
    """An operator that fails for some rows, which a filter or a NULL hides. The second filter drops so many that the others are picked one by one.
    All rows together fail, where some are beside a NULL, and each of these rows alone."""
    bad = [i for i, a, b in rows if None not in (a, b) and f(a, b) is None]
    for where in ["", *(f" WHERE i = {i}" for i in file.random.sample(bad, min(6, len(bad))))] if bad else []:
        file.refused("Invalid", MESSAGES.get(expression, "overflow"), f"SELECT {expression} AS x FROM {table}{where}")
    good = [(i, a, b) for i, a, b in rows if None in (a, b) or f(a, b) is not None]
    for some, keep in (("", 10), (" AND i % 10 < 7", 7)):
        file.query(f"SELECT i, {expression} AS x FROM {table} WHERE {works}{some} ORDER BY i", ["i int64", f"x {kind}"], [(i, value(f, a, b)) for i, a, b in good if i % 10 < keep])
    file.query(f"SELECT i, {expression} AS x FROM (SELECT * REPLACE (CASE WHEN {works} THEN a END AS a) FROM {table}) AS q ORDER BY i",
               ["i int64", f"x {kind}"], [(i, value(f, a, b)) for i, a, b in rows])


def ask(file, left, right, always, fails, kind):
    """All pairs of numbers, with NULLs in both columns, in the first one, in none, and in none as declared."""
    for form, (nulls, declared) in enumerate((("ab", ""), ("a", ""), ("", ""), ("", " NOT NULL"))):
        pairs = [(a, b) for a in numbers(file, left) for b in numbers(file, right) if (a is not None or "a" in nulls) and (b is not None or "b" in nulls)]
        columns = {"a": left + declared, "b": right + declared} | {f"works{k}": "BOOLEAN" for k in range(len(fails))}
        file.table(f"pairs{form}", {"n": "BIGINT", **columns}, [(n, a, b, *(None in (a, b) or f(a, b) is not None for f in fails.values())) for n, (a, b) in enumerate(pairs)])
        rows = repeat(file, f"t{form}", columns, f"pairs{form}", pairs)
        ask_all(file, f"t{form}", {e: (f, result(e, kind)) for e, f in always.items()}, rows)
        for k, (e, f) in enumerate(fails.items()):
            ask_one(file, f"t{form}", e, f, arrow(kind), f"works{k}", rows)


def one_type(kind, file):
    always, fails, alone, alone_fails = operators(kind)
    ask(file, kind, kind, always, fails, kind)
    casts = {to: (lambda a, b, ends=limits(to): a if ends[0] <= a <= ends[1] else None) for to in BITS}
    expressions = {e: (f, "int8" if e == "sign(a)" else arrow(kind)) for e, f in alone.items()} | {"a::DOUBLE": (lambda a, b: float(a), "float64")}
    expressions |= {f"TRY_CAST(a AS {to})": (f, arrow(to)) for to, f in casts.items()}
    for form, (column, declared) in enumerate(((numbers(file, kind), ""), (numbers(file, kind)[:-1], ""), (numbers(file, kind)[:-1], " NOT NULL"))):
        file.table(f"one{form}", {"n": "BIGINT", "a": kind}, enumerate(column))
        rows = repeat(file, f"s{form}", {"a": kind + declared}, f"one{form}", [(a, 0) for a in column])
        ask_all(file, f"s{form}", expressions, rows)
        for e, f, to in [*((e, f, kind) for e, f in alone_fails.items()), *((f"a::{to}", f, to) for to, f in casts.items())]:
            good = [a for a in column if value(f, a, 0) is not None]
            ask_one(file, f"s{form}", e, f, arrow(to), f"(a BETWEEN {min(good)} AND {max(good)} OR a IS NULL)", rows)


def two_types(left, right, file):
    wide = max(left, right, key=BITS.get)
    always, fails, _, _ = operators(wide)
    ask(file, left, right, always, fails, wide)


def bounds(file):
    """Constants at the ends of a type and beyond them. If one took the type of the column, it would come back at the other end."""
    for kind in BITS:
        low, high = limits(kind)
        file.table(kind.lower() + "s", {"nr": "BIGINT", "x": kind}, enumerate([low, 1, high, None]))
        constants = sorted({low - 1, low, 1, high, high + 1, -(2**63), 2**63 - 1})
        expressions = [form.format(op, c) for c in constants for op in ("=", "<>", "<", "<=", ">", ">=") for form in ("x {0} {1}", "{1} {0} x")]
        expressions += [f"x BETWEEN {a} AND {b}" for a in constants for b in constants]
        expressions += [f"x {word} ({values})" for word in ("IN", "NOT IN") for values in (f"{low}, {high}", f"{low - 1}, 1, {high + 1}", f"{high}, NULL", f"{high + 1}, NULL")]
        file.compare(kind.lower() + "s", expressions)
        # DuckDB does not know this word.
        file.query(f"SELECT nr, x BETWEEN SYMMETRIC {high + 1} AND 1 AS inside FROM {kind.lower()}s ORDER BY nr", ["nr int64", "inside boolean"], [[0, False], [1, True], [2, True], [3, None]])


FILES = {kind.lower(): functools.partial(one_type, kind) for kind in BITS} | {f"{a}_and_{b}".lower(): functools.partial(two_types, a, b) for a, b in PAIRS} | {"bounds": bounds}
