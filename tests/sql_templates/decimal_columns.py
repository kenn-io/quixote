"""Decimals that a Parquet file keeps in 32 or 64 bits: sums of products, sums and averages of groups, and constants of other scales."""
from decimal import Context, Decimal
from fractions import Fraction
import functools
import operator

import pyarrow as pa

ROWS = 2100  # Two blocks of 1,024 and a part of one. Row groups end inside of them.
TYPES = {"in_32_bits": (9, 2), "in_64_bits": (15, 2), "with_18_digits": (18, 0)}


def values(random, digits):
    """Most have a small product. Some need 32, 64 or all bits, and the sum of neighbors can be zero."""
    top = 10**digits - 1
    out = []
    while len(out) < ROWS:
        out += random.choice([lambda: [v := random.randint(-999, 999), -v] * 4, lambda: [random.randint(-99999, 99999) for _ in range(8)], lambda: [random.choice([top, -top, min(2**31, top), min(2**32, top), 0, 1]) for _ in range(6)]])()
    return out[:ROWS]


# Each sum with its value of a row that has both columns, in whole numbers. `one` is the number for 1.
SUMS = {"a * b": lambda a, b, one: a * b, "a * (1 - b)": lambda a, b, one: a * (one - b), "(a + 2) * (1 - b)": lambda a, b, one: (a + 2 * one) * (one - b)}


def decimal(number, scale):
    return Decimal(number).scaleb(-scale, Context(prec=76))


def total(some, scale):
    return f"{decimal(sum(some), scale):f}" if some else None


def products(name, nulls, file):
    """SUM(a * b) and SUM(a * (1 - b)), over all rows, under conditions on other columns and in groups, against Python."""
    digits, scale = TYPES[name]
    kind = pa.decimal128(digits, scale)
    a, b = ([None if nulls and file.random.random() < 0.1 else v for v in values(file.random, digits)] for _ in "ab")
    # Whole stretches of 64 rows that a condition takes, and some that it drops. New groups come near the end.
    f = [i // 64 % 4 if i % 640 < 256 else file.random.randrange(4) for i in range(ROWS)]
    k = [file.random.randrange(4) if i < 1500 else i % 40 for i in range(ROWS)]
    table = pa.table({"i": pa.array(range(ROWS), pa.int64()), "f": pa.array(map(Decimal, f), kind), "k": pa.array(k, pa.int64()), **{column: pa.array([None if v is None else decimal(v, scale) for v in numbers], kind) for column, numbers in (("a", a), ("b", b))}})
    file.parquet("t", table, store_decimal_as_integer=True, use_dictionary=False, row_group_size=1500, compression="none")
    file.parquet("coded", table, store_decimal_as_integer=True, row_group_size=700)
    conditions = {"": lambda i: True, " WHERE f >= 0 AND f < 7": lambda i: True, " WHERE f >= 1 AND f < 3": lambda i: 1 <= f[i] < 3, " WHERE f = 2": lambda i: f[i] == 2, " WHERE f < 0": lambda i: False,
                  " WHERE i = 77": lambda i: i == 77, " WHERE i < 1": lambda i: i < 1, " WHERE i < 1500 AND i > 1498": lambda i: i == 1499, " WHERE i < 1000 AND f = 1": lambda i: i < 1000 and f[i] == 1, " WHERE i < 1000 AND i % 3 = 1": lambda i: i < 1000 and i % 3 == 1}
    calls = ", ".join(f"sum({sql}) AS s{n}" for n, sql in enumerate(SUMS)) + ", sum(a) AS whole, avg(a) AS mean, count(a) AS n"
    kinds = [*(f"s{n} decimal128(38, {2 * scale})" for n in range(len(SUMS))), f"whole decimal128(38, {scale})", "mean float64", "n int64"]

    def answer(rows):
        both, some = [(a[i], b[i]) for i in rows if a[i] is not None and b[i] is not None], [a[i] for i in rows if a[i] is not None]
        return [*(total([value(*pair, 10**scale) for pair in both], 2 * scale) for value in SUMS.values()), total(some, scale), float(Fraction(sum(some), len(some) * 10**scale)) if some else None, len(some)]

    for where, keep in conditions.items():
        rows, groups = [i for i in range(ROWS) if keep(i)], {}
        for i in rows:
            groups.setdefault(k[i], []).append(i)
        whole, grouped = answer(rows), [[key, *answer(groups[key])] for key in sorted(groups)]
        for source in ("t", "coded"):
            # A sum alone takes another way than several.
            for sql, value, column in zip(SUMS, whole, kinds):
                file.query(f"SELECT sum({sql}) AS {column.split()[0]} FROM {source}{where}", [column], [[value]])
            file.query(f"SELECT {calls} FROM {source}{where}", kinds, [whole])
            file.query(f"SELECT k, {calls} FROM {source}{where} GROUP BY k ORDER BY k", ["k int64", *kinds], grouped)


def refused(file):
    """A product or a difference that needs more digits than there are, but only in a row that counts."""
    for digits in (9, 18):
        table = pa.table({"a": pa.array([Decimal(90), Decimal(1), None], pa.decimal128(digits, 0)), "b": pa.array([Decimal(0), Decimal(1), Decimal(2)], pa.decimal128(digits, 1)), "f": [0, 1, 1]})
        file.parquet(f"t{digits}", table, store_decimal_as_integer=True)
        large = f"a * ({12 * 10**35}.0 - b)"
        file.query(f"SELECT sum(CASE WHEN a < 2 THEN {large} ELSE 0 END) AS s FROM t{digits}", ["s decimal128(38, 1)"], [[f"{12 * 10**35 - 1}.0"]])
        file.query(f"SELECT sum({large}) AS s FROM t{digits} WHERE f = 1", ["s decimal128(38, 1)"], [[f"{12 * 10**35 - 1}.0"]])
        file.refused("Invalid", "decimal arithmetic overflow", f"SELECT sum({large}) FROM t{digits}", f"SELECT f, sum({large}) FROM t{digits} GROUP BY f", f"SELECT sum({large}) FROM t{digits} WHERE f = 0")
        # The difference alone is too large, although the product would be 0.
        file.parquet(f"less{digits}", pa.table({"a": pa.array([Decimal(0)], pa.decimal128(digits, 0)), "b": pa.array([Decimal(-1)], pa.decimal128(digits, 1)), "f": [0]}), store_decimal_as_integer=True)
        file.refused("Invalid", "decimal arithmetic overflow", *(f"SELECT sum(a * ({'9' * 37}.9 - b)) FROM less{digits}{where}" for where in ("", " WHERE f = 0", " GROUP BY f")))


# Shorter and longer than the scale of a column, and one that DECIMAL(38,10) cannot hold.
LITERALS = ["1", "0", "-1", "10", "1.5", "1.005", "0.0000000001", "12345678901234567890123456789"]
SIGNS = {"<": operator.lt, "<=": operator.le, "=": operator.eq, "<>": operator.ne, ">": operator.gt, ">=": operator.ge}


def constants(file):
    """Comparisons with constants of every scale, on either side, as the first condition and after another one."""
    for number, (digits, scale) in enumerate([(9, 0), (9, 2), (15, 2), (38, 10)]):
        numbers = [Decimal(v) for v in (0, 1, -1, 10)] + [None if file.random.random() < 0.1 else Decimal(file.random.randrange(-3000, 3000)).scaleb(-2 if scale else 0) for _ in range(1500)]
        file.parquet(f"t{number}", pa.table({"i": pa.array(range(len(numbers)), pa.int64()), "d": pa.array(numbers, pa.decimal128(digits, scale))}), store_decimal_as_integer=True, row_group_size=600)
        for text in LITERALS:
            for sign, compare in SIGNS.items():
                for one, found in ((f"d {sign} {text}", lambda d: compare(d, Decimal(text))), (f"{text} {sign} d", lambda d: compare(Decimal(text), d))):  # noqa: B023
                    rows = [i for i, d in enumerate(numbers) if d is not None and found(d)]
                    for condition, kept in ((one, rows), (f"i % 3 <> 1 AND {one}", [i for i in rows if i % 3 != 1])):
                        file.query(f"SELECT count(*) AS n, sum(i) AS s FROM t{number} WHERE {condition}", ["n int64", "s int64"], [[len(kept), sum(kept) if kept else None]])
                    file.query(f"SELECT count(*) FILTER (WHERE {one}) AS n, count({one}) AS known FROM t{number}", ["n int64", "known int64"], [[len(rows), sum(d is not None for d in numbers)]])


FILES = {f"products_{name}{'_and_nulls' if nulls else ''}": functools.partial(products, name, nulls) for name in TYPES for nulls in (False, True)} | {"refused": refused, "constants": constants}
