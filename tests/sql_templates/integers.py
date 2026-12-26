"""Operators and casts of whole numbers, against Python's arithmetic. DuckDB would not do: it fails where Quixote goes around at the
end of a type."""
import functools
import math

BITS = {"TINYINT": 8, "SMALLINT": 16, "INTEGER": 32, "BIGINT": 64, "UTINYINT": 8, "USMALLINT": 16, "UINTEGER": 32, "UBIGINT": 64}
COPIES = 14  # The rows fill several of the blocks that the engine evaluates at once.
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
    alone = {"~a": lambda a, b: around(~a), "sign(a)": lambda a, b: (a > 0) - (a < 0)} | ({"-a": lambda a, b: around(-a)} if low else {})
    return always, fails, alone, {"abs(a)": lambda a, b: fits(abs(a))}


def result(expression, kind):
    if any(word in expression for word in (" < ", " <= ", " = ", " <> ")):
        return "boolean"
    return "float64" if " / " in expression else arrow(kind)


def numbers(file, kind):
    low, high = limits(kind)
    known = {low, low + 1, high - 1, high, 0, 1, 2, 7, BITS[kind] - 1, BITS[kind]} | ({-1, -2, -7} if low else set())
    return [*sorted(known), *(file.random.randint(low, high) for _ in range(3)), None]


def ask(file, left, right, always, fails, kind):
    """All pairs of numbers: many operators side by side, and each that can fail alone, over the rows where it does not."""
    pairs = [(a, b) for a in numbers(file, left) for b in numbers(file, right)]
    value = lambda f, a, b: None if None in (a, b) else f(a, b)  # noqa: E731
    works = [[value(f, a, b) is not None for f in fails.values()] for a, b in pairs]
    file.table("pairs", {"n": "BIGINT", "a": left, "b": right, **{f"works{k}": "BOOLEAN" for k in range(len(fails))}},
               [(n, a, b, *w) for n, ((a, b), w) in enumerate(zip(pairs, works))])
    file.statement(f"CREATE TABLE t AS SELECT r.i * {len(pairs)} + n AS i, pairs.* FROM range({COPIES}) AS r(i), pairs")
    rows = [(copy * len(pairs) + n, a, b, works[n]) for copy in range(COPIES) for n, (a, b) in enumerate(pairs)]
    file.query("SELECT i, " + ", ".join(f"{e} AS x{k}" for k, e in enumerate(always)) + " FROM t ORDER BY i",
               ["i int64", *(f"x{k} {result(e, kind)}" for k, e in enumerate(always))], [(i, *(value(f, a, b) for f in always.values())) for i, a, b, _ in rows])
    for k, (e, f) in enumerate(fails.items()):
        # A filter that drops few rows, and one that drops so many that the others are picked one by one.
        for some, keep in (("", 10), (" AND i % 10 < 7", 7)):
            file.query(f"SELECT i, {e} AS x FROM t WHERE works{k}{some} ORDER BY i", ["i int64", f"x {arrow(kind)}"], [(i, f(a, b)) for i, a, b, w in rows if w[k] and i % 10 < keep])


def one_type(kind, file):
    always, fails, alone, alone_fails = operators(kind)
    ask(file, kind, kind, always, fails, kind)
    column = numbers(file, kind)
    file.table("one", {"n": "BIGINT", "a": kind}, enumerate(column))
    file.statement(f"CREATE TABLE s AS SELECT r.i * {len(column)} + n AS i, a FROM range(200) AS r(i), one")
    rows = [(copy * len(column) + n, a) for copy in range(200) for n, a in enumerate(column)]
    value = lambda f, a: None if a is None else f(a, 0)  # noqa: E731
    alone["a::DOUBLE"] = lambda a, b: float(a)
    casts = {to: (lambda a, b, ends=limits(to): a if ends[0] <= a <= ends[1] else None) for to in BITS}
    alone |= {f"TRY_CAST(a AS {to})": f for to, f in casts.items()}
    kinds = {f"TRY_CAST(a AS {to})": arrow(to) for to in BITS} | {"a::DOUBLE": "float64", "sign(a)": "int8"}
    file.query("SELECT i, " + ", ".join(f"{e} AS x{k}" for k, e in enumerate(alone)) + " FROM s ORDER BY i",
               ["i int64", *(f"x{k} {kinds.get(e, arrow(kind))}" for k, e in enumerate(alone))], [(i, *(value(f, a) for f in alone.values())) for i, a in rows])
    for e, f, to in [*((e, f, kind) for e, f in alone_fails.items()), *((f"a::{to}", f, to) for to, f in casts.items())]:
        good = [a for a in column if value(f, a) is not None]
        for some, keep in (("", 10), (" AND i % 10 < 7", 7)):
            file.query(f"SELECT i, {e} AS x FROM s WHERE a BETWEEN {min(good)} AND {max(good)}{some} ORDER BY i", ["i int64", f"x {arrow(to)}"], [(i, f(a, 0)) for i, a in rows if a in good and i % 10 < keep])


def two_types(left, right, file):
    wide = max(left, right, key=BITS.get)
    always, fails, _, _ = operators(wide)
    ask(file, left, right, always, fails, wide)


FILES = {kind.lower(): functools.partial(one_type, kind) for kind in BITS} | {f"{a}_and_{b}".lower(): functools.partial(two_types, a, b) for a, b in PAIRS}
