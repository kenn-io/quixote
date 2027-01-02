"""Each operator with each pair of types that it takes, and each function with each type. The arithmetic of the kernels is in
tests/native; this is about which operator and which result a pair of types gets."""

WHOLE = {"TINYINT": ["-3", "0", "100"], "INTEGER": ["7", "0", "-70000"], "BIGINT": ["3", "0", "-9007199254740993"], "UTINYINT": ["3", "1", "200"],
         "UBIGINT": ["3", "1", "18446744073709551615"]}
NUMBERS = WHOLE | {"FLOAT": ["1.5", "0", "-0.25"], "DOUBLE": ["2.5", "0.0", "-1e10"], "DECIMAL(9,2)": ["1.25", "0", "-300.10"],
                   "DECIMAL(38,10)": ["3", "0", "-12345678901234567890.5"]}
MOMENTS = {"DATE": ["'2024-02-29'", "'2000-01-01'", "'1969-12-31'"], "TIMESTAMP": ["'2024-02-29 13:14:15.5'", "'2000-01-01'", "'1969-12-31 23:59:59'"],
           "TIMESTAMPTZ": ["'2024-02-29 00:00:00+00'", "'2000-01-01 00:00:00+00'", "'1969-12-31 23:59:59+00'"]}
BOOLEAN, TEXT = {"BOOLEAN": ["true", "false", "true"]}, {"VARCHAR": ["'7'", "''", "'2024-02-29'"]}
TIME, BLOB = {"TIME": ["'13:14:15.5'", "'00:00:00'", "'23:59:59.999999'"]}, {"BLOB": ["'ab'", "''", "'b'"]}
ALL = NUMBERS | MOMENTS | BOOLEAN | TEXT | TIME | BLOB
# Types that can be compared with each other.
GROUPS = [NUMBERS, MOMENTS, BOOLEAN, TEXT, TIME, BLOB]

COMPARISONS = ["a = b", "a <> b", "a < b", "a <= b", "a > b", "a >= b", "a IS DISTINCT FROM b", "a IN (b, NULL)", "nullif(a, b)"]
CHOICES = ["coalesce(a, b)", "ifnull(a, b)", "greatest(a, b)", "least(a, b)", "CASE WHEN a IS NULL THEN b ELSE a END"]
ARITHMETIC = ["a + b", "a - b", "a * b", "a // nullif(b, 0)", "a % nullif(b, 0)"]
OF_ALL = ["a IS NULL", "a::VARCHAR", "a BETWEEN a AND a", "list(a ORDER BY a)", "min(a)", "max(a)", "count(DISTINCT a)", "first(a ORDER BY a DESC)"]
OF_NUMBERS = ["abs(a)", "sign(a)", "sqrt(abs(a))", "isnan(a)", "NOT a", "a IS TRUE", "round(avg(a), 6)", "stddev(a)::REAL"]
OF_FRACTIONS = ["-a", "floor(a)", "ceil(a)", "round(a)", "sum(a)", "median(a)"]
OF_TIMES = [f"{part}(a)::BIGINT" for part in ("hour", "minute", "second", "millisecond", "microsecond")] + ["date_part('hour', a)::BIGINT", "epoch(a)", "epoch_us(a)", "epoch_ns(a)"]
OF_DAYS = [f"{part}(a)::BIGINT" for part in ("year", "quarter", "month", "week", "day", "dayofweek", "isodow", "dayofyear", "isoyear", "yearweek")] + ["last_day(a)"] + [
    f"date_trunc('{part}', a)::TIMESTAMP" for part in ("hour", "day", "month")]


def values(left, right=None):
    """Each value of `left` beside each one of `right`, and beside NULL."""
    cast = lambda kind, all_values: [f"{v}::{kind}" for v in all_values] + [f"NULL::{kind}"]  # noqa: E731
    rows = [(a, b) for a in cast(*left) for b in cast(*right)] if right else [(a,) for a in cast(*left)]
    return f"(VALUES {', '.join('(' + ', '.join(row) + ')' for row in rows)}) AS t({'a, b' if right else 'a'})"


def pairs(file):
    for group in GROUPS:
        for left in group.items():
            for right in group.items():
                # A FLOAT with another number, and UBIGINT with a number that can be negative, get a wider type here than in DuckDB.
                types = {left[0], right[0]}
                wider = len(types) == 2 and ("FLOAT" in types and "DOUBLE" not in types or "UBIGINT" in types and types & {"TINYINT", "INTEGER", "BIGINT"})
                ask = COMPARISONS[:-1] if wider else COMPARISONS + CHOICES
                file.query(f"SELECT {', '.join(f'{e} AS x{k}' for k, e in enumerate(ask))} FROM {values(left, right)}")


def arithmetic(file):
    """Only small numbers, as DuckDB fails where Quixote goes around at the end of a type."""
    for left, some in WHOLE.items():
        for right, others in WHOLE.items():
            for e in ARITHMETIC:
                small = e[2] in "+-*"
                a, b = (left, some[:1] if small else some), (right, others[1:2] if small else others)
                file.query(f"SELECT ({e})::DECIMAL(38,0) AS x FROM {values(a, b)}")


def one_type(file):
    for kind in ALL.items():
        ask = [*OF_ALL, *(["a || ''"] if kind[0] != "BLOB" else []), *(OF_NUMBERS if kind[0] in NUMBERS else []), *(OF_DAYS if kind[0] in MOMENTS else []),
               *(OF_TIMES if kind[0] in MOMENTS | TIME else []),
               *(OF_FRACTIONS if kind[0] in NUMBERS and kind[0] not in WHOLE else [])]
        for group in (True, False):
            some = [e for e in ask if e.startswith(("list(", "min(", "max(", "count(", "first(", "round(avg(", "stddev(", "sum(", "median(")) == group]
            file.query(f"SELECT {', '.join(f'{e} AS x{k}' for k, e in enumerate(some))} FROM {values(kind)}")


FILES = {"pairs": pairs, "arithmetic": arithmetic, "one_type": one_type}
