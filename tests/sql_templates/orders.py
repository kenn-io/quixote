"""ORDER BY with and without LIMIT, and the peers of windows, by keys of every type. Equal rows keep their order in Quixote, which SQL
does not ask for. So the answers come from a stable sort in Python, and not from DuckDB."""
import datetime as dt
from decimal import Context, Decimal
import functools
import itertools
import math
import struct

import pyarrow as pa

from check_sql_tests import rows_of

ORDERS = {"ASC NULLS LAST": (False, False), "ASC NULLS FIRST": (False, True), "DESC NULLS LAST": (True, False), "DESC NULLS FIRST": (True, True)}


def rank(value):
    """What sorts like the value: NaN is the greatest number, and -0.0 equals 0.0."""
    return (math.isnan(value), 0.0 if math.isnan(value) else value + 0.0) if isinstance(value, float) else value


def ordered(columns, rows, keys):
    """The rows by several keys, from the last one to the first. Each is a name and one of ORDERS."""
    for name, order in reversed(keys):
        column, (descending, nulls_first) = columns[name], ORDERS[order]
        some = sorted((row for row in rows if column[row] is not None), key=lambda row: rank(column[row]), reverse=descending)
        none = [row for row in rows if column[row] is None]
        rows = none + some if nulls_first else some + none
    return rows


class Table:
    """The values of an Arrow table, and how the test program writes them."""

    def __init__(self, table):
        self.columns = table.to_pydict()
        self.places = {column: place for place, column in enumerate(self.columns)}
        self.names, self.rows = rows_of(table)

    def pick(self, what, rows):
        places = list(self.places.values()) if what == "*" else [self.places[name] for name in what.split(", ")]
        return [self.names[place] for place in places], [[self.rows[row][place] for place in places] for row in rows]


def by(keys):
    return " ORDER BY " + ", ".join(f"{name} {order}" for name, order in keys)


# Few or many different values of each type, with the ones at its ends, and texts of which one is the start of another.
SORTED = 1500


def values(random):
    stems = ["", "a", "a\0", "abcdefg", "abcdefgh", "abcdefg\0", "shared prefix that is long " * 3, "ü"]
    word = lambda: random.choice(stems) + "".join(random.choice("ab\0é") for _ in range(random.randrange(4)))  # noqa: E731
    # Every NaN is one value, whatever its sign and its other bits.
    nans = [struct.unpack("d", struct.pack("Q", bits))[0] for bits in (0x7FF8000000000000, 0xFFF8000000000000, 0xFFF8000020000000, 0x7FF8000040000000)]
    odd = [0.0, -0.0, *nans, math.inf, -math.inf, 5e-324, -5e-324, 1.5, -1.5]
    make = {
        "wide": (pa.int64(), lambda: random.choice([-2**63, 2**63 - 1, random.getrandbits(64) - 2**63])),
        "unsigned": (pa.uint64(), lambda: random.choice([0, 2**63, 2**64 - 1, random.getrandbits(64)])),
        "narrow": (pa.int32(), lambda: random.randrange(-3, 4)), "tiny": (pa.int8(), lambda: random.randrange(-128, 128)),
        "real": (pa.float64(), lambda: random.choice([*odd, random.uniform(-9, 9)])),
        "single": (pa.float32(), lambda: random.choice([*odd[:8], *struct.unpack("f", struct.pack("f", random.uniform(-9, 9)))])),
        "word": (pa.string(), word), "large": (pa.large_string(), word), "raw": (pa.binary(), lambda: word().encode()),
        "few": (pa.string(), lambda: random.choice(["", "é", "é\0"])),
        # Some differ only in the lower 64 bits.
        "money": (pa.decimal128(38, 2), lambda: Decimal(random.choice([1, 2**63 - 1, 2**63, 2**64 - 1, 10**38 - 1, 1 - 10**38, random.randrange(-10**30, 10**30)])).scaleb(-2, Context(prec=38))),
        "price": (pa.decimal128(9, 2), lambda: Decimal(random.randrange(-500, 500)).scaleb(-2)),
        "day": (pa.date32(), lambda: dt.date.fromordinal(730000 + random.randrange(-400, 400))),
        "stamp": (pa.timestamp("us"), lambda: dt.datetime(1970, 1, 1) + dt.timedelta(microseconds=random.randrange(-2**40, 2**50))),
        "flag": (pa.bool_(), lambda: random.random() < 0.5)}
    columns = {name: pa.array([None if random.random() < 0.1 else one() for _ in range(SORTED)], kind) for name, (kind, one) in make.items()}
    return pa.table({"id": pa.array(range(SORTED), pa.int64()), **columns})


def sort(number, file):
    """By one key, or by several. Some have a limit, for which the engine sorts in another way."""
    arrow = values(file.random)
    file.parquet("t", arrow)
    table = Table(arrow)
    keys = list(table.columns)[1:]
    chosen = [[(key, order)] for key in keys for order in ORDERS] if number == 1 else [
        [(key, file.random.choice(list(ORDERS))) for key in file.random.sample(keys, file.random.randrange(2, 5))] for _ in range(60)]
    for chosen_keys in chosen:
        rows = ordered(table.columns, range(SORTED), chosen_keys)
        file.answer(f"SELECT id FROM t{by(chosen_keys)}", *table.pick("id", rows))
        # The other columns go with their rows.
        for what, limit, offset in (("id", 1, 0), ("*", 10, 0), ("id", 200, 20)):
            file.answer(f"SELECT {what} FROM t{by(chosen_keys)} LIMIT {limit} OFFSET {offset}", *table.pick(what, rows[offset:offset + limit]))
    # For most of the rows, the engine sorts them all and cuts the order, and it has another way for keys with few values.
    for names in (["narrow"], ["flag", "narrow"], ["tiny", "flag"], ["word", "price"]) if number == 2 else ():
        for order in ORDERS:
            chosen_keys = [(name, order) for name in names]
            rows = ordered(table.columns, range(SORTED), chosen_keys)
            for limit in (SORTED // 2, SORTED - 1, SORTED + 1):
                file.answer(f"SELECT id FROM t{by(chosen_keys)} LIMIT {limit}", *table.pick("id", rows[:limit]))


ROWS, GROUP = 4096, 256


@functools.cache
def mixed():
    """A table for files with 256 rows in a row group."""
    mix = [(i * 1237) % ROWS for i in range(ROWS)]  # Each number once, in a scattered order.
    some = lambda every, kind, one: pa.array([None if i % every == 0 else one(m) for i, m in enumerate(mix)], kind)  # noqa: E731
    return pa.table({
        "id": pa.array(range(ROWS), pa.int64()), "ties": some(19, pa.int64(), lambda m: m % 23 - 11),
        "i8": some(29, pa.int8(), lambda m: m % 256 - 128), "i16": some(31, pa.int16(), lambda m: m * 15 - 30000),
        "i32": pa.array([m - 2000 for m in mix], pa.int32()), "i64": some(37, pa.int64(), lambda m: (m - 2048) * 2**51),
        "u8": some(41, pa.uint8(), lambda m: m % 256), "u16": some(43, pa.uint16(), lambda m: m * 15),
        # The upper half of an unsigned type is negative in the file.
        "u32": some(47, pa.uint32(), lambda m: m * 2**20), "u64": some(53, pa.uint64(), lambda m: m * 2**52),
        "day": some(59, pa.date32(), lambda m: dt.date(1999, 12, 1) + dt.timedelta(days=m)),
        "ts": some(61, pa.timestamp("us"), lambda m: dt.datetime(1969, 12, 31, 23) + dt.timedelta(seconds=m)),
        "dec9": some(67, pa.decimal128(9, 2), lambda m: Decimal(m - 2048).scaleb(-2)),
        "dec18": some(71, pa.decimal128(18, 3), lambda m: Decimal((m - 2048) * 10**12).scaleb(-3)),
        "dec30": some(73, pa.decimal128(30, 3), lambda m: Decimal((m - 2048) * 10**20).scaleb(-3)),
        "f64": some(79, pa.float64(), lambda m: math.nan if m % 97 == 0 else m / 7 - 200), "word": some(83, pa.string(), lambda m: f"w{m % 300:03d}"),
        # Different texts stand in the pages, and texts that repeat in a dictionary.
        "url": pa.array([f"http://{'google' if m % 9 == 0 else 'example'}.test/{m}" for m in mix]), "phrase": pa.array(["" if m % 3 else f"phrase {m % 40}" for m in mix]),
        # Most begin alike, for longer than the bound that a sort shares with the scan.
        "long": some(89, pa.string(), lambda m: "p" * (m % 5 * 16) + ["", "é", "z", "\0"][m % 4] + str(m % 700)),
        "large": some(7, pa.large_string(), lambda m: f"é{m % 50}" if m % 2 else ""), "raw": some(97, pa.binary(), lambda m: bytes([m % 256, 255, m % 7]) * (m % 30)),
        # These have a range of their own in each row group. One group has only NULLs, and in the last two columns only two of the last rows are NULL.
        "sorted": pa.array([None if i // GROUP == 5 else f"{'k' * 60}{i // 3:06d}" for i in range(ROWS)]),
        **{f"up{bits}": pa.array([None if i in (4000, 4050) else i // 3 * 2 ** (bits - 11) for i in range(ROWS)], kind) for bits, kind in ((32, pa.uint32()), (64, pa.uint64()))}})


PAGES = dict(row_group_size=GROUP, data_page_size=256, write_batch_size=32, dictionary_pagesize_limit=2048)
LAYOUTS = {"plain": PAGES, "no_statistics": PAGES | {"write_statistics": False}, "page_index": PAGES | {"write_page_index": True},
           # Pages of 32 texts beside pages of 64 or 128 numbers.
           "uneven_pages": dict(row_group_size=GROUP, data_page_size=512, write_batch_size=32, use_dictionary=False), "four_files": PAGES | {"files": 4},
           # Other forms of a page.
           "second_version": PAGES | {"data_page_version": "2.0", "compression": "gzip"}, "lz4": PAGES | {"compression": "lz4", "use_dictionary": False},
           "differences": PAGES | {"compression": "none", "use_dictionary": False, "column_encoding": {
               "id": "DELTA_BINARY_PACKED", "ties": "DELTA_BINARY_PACKED", "f64": "BYTE_STREAM_SPLIT", "url": "DELTA_BYTE_ARRAY", "phrase": "DELTA_LENGTH_BYTE_ARRAY"}}}
# Each reads the key only for the order, for the filter too, or does not give it back.
SHAPES = [("id, {}", "url LIKE '%google%'", lambda row, key: "google" in row["url"], 7, 0),
          ("id", "phrase <> '' AND {} IS NOT NULL", lambda row, key: row["phrase"] and row[key] is not None, 5, 3),
          ("*", "phrase <> ''", lambda row, key: row["phrase"], 9, 0), ("id, url", "true", lambda row, key: True, 6, 0)]
NEW_YEAR = dt.datetime(1970, 1, 1, 0, 0, 30)
FEW = (200, 250, 1000, 1500, 1700, 2030, 2200, 2500, 3000, 3300, 3500, 3830, 4000, 4090)
# Conditions on other columns, and such that keep too few rows for a bound, or just enough.
BESIDE = [("i32 BETWEEN -500 AND 900 AND url LIKE '%google%'", lambda r: -500 <= r["i32"] <= 900 and "google" in r["url"], "ts, id"),
          ("(i32 < -1500 OR url LIKE '%/77%') AND phrase <> ''", lambda r: (r["i32"] < -1500 or "/77" in r["url"]) and r["phrase"], "day DESC, id"),
          ("url LIKE '%google%' AND phrase NOT LIKE '%1%'", lambda r: "google" in r["url"] and "1" not in r["phrase"], "i64"),
          ("id IN (5, 900, 4000)", lambda r: r["id"] in (5, 900, 4000), "ts DESC"), (f"id IN {FEW}", lambda r: r["id"] in FEW, "ts"),
          ("id + 1 > 4090", lambda r: r["id"] + 1 > 4090, "ts"),
          ("ts > TIMESTAMP '1970-01-01 00:00:30' AND url LIKE '%google%'", lambda r: r["ts"] and r["ts"] > NEW_YEAR and "google" in r["url"], "ts"),
          ("ts IS NULL", lambda r: r["ts"] is None, "ts, id"), ("url LIKE '%nothing%'", lambda r: False, "ts")]


@functools.cache
def questions():
    """The first rows of a file, for each key and form of query. The answers are the same for each layout."""
    table, answers = Table(mixed()), []
    rows = [dict(zip(table.columns, row)) for row in zip(*table.columns.values())]
    def ask(what, condition, found, keys, limit, offset=0):
        found = ordered(table.columns, found, keys)[offset:offset + limit]
        answers.append((f"SELECT {what} FROM t WHERE {condition}{by(keys)} LIMIT {limit} OFFSET {offset}", *table.pick(what, found)))

    for key, (what, condition, keep, limit, offset) in itertools.product(list(table.columns)[1:], SHAPES):
        found = [row["id"] for row in rows if keep(row, key)]
        for order in ORDERS:
            # Equal rows are decided by a second key, or by their place.
            ask(what.format(key), condition.format(key), found, [(key, order), *([("id", "DESC NULLS LAST")] if what == "*" else [])], limit, offset)
    for condition, keep, order in BESIDE:
        keys = [(key.split()[0], "DESC NULLS LAST" if "DESC" in key else "ASC NULLS LAST") for key in order.split(", ")]
        for what in ("id, ts", "*"):
            ask(what, condition, [row["id"] for row in rows if keep(row)], keys, 12)
    return answers


def best(name, file):
    """The scan leaves out what cannot be among the first rows, by the statistics of the file or by the rows found so far."""
    file.parquet("t", mixed(), **LAYOUTS[name])
    for answer in questions():
        file.answer(*answer)


MANY = 34_000


@functools.cache
def many():
    """Enough rows for a sort that looks for a bound in a sample of them: 16 times as many as the limit, or 4 times if the scan of a file
    can use the bound too."""
    mix = [i * 7919 % MANY for i in range(MANY)]
    table = pa.table({"id": pa.array(range(MANY), pa.int64()), "mixed": pa.array([None if i % 9 == 0 else m for i, m in enumerate(mix)], pa.int64()),
                      "falling": pa.array(range(MANY, 0, -1), pa.int64()), "few": pa.array([None if i % 9 == 0 else i * 7 % 5 * 0.5 for i in range(MANY)]),
                      "word": pa.array([None if i % 7 == 0 else f"key{m:08}" for i, m in enumerate(mix)]),
                      # The reader keeps the decimals of a row group in 4 bytes if all of them are small. The lowest 4 bytes of the others would be negative.
                      "price": pa.array([Decimal(i % 900 if i // 2049 % 2 else 2**33 + 2**31 + i % 700) for i in range(MANY)], pa.decimal128(18, 0))})
    # Keys of the other types, with ties and NULLs.
    for name, kind in OTHERS.items():
        table = table.append_column(name, pa.array([None if i % 11 == 0 else coded(kind, 3 + m % 37) for i, m in enumerate(mix)], kind))
    return table


def limits(file, questions):
    """The first rows of a file, of another one that stores decimals as integers, and of a table."""
    rows = Table(many())
    for name, options in (("t", {}), ("numbers", {"store_decimal_as_integer": True})):
        file.parquet(name, many(), row_group_size=2049, data_page_size=4096, **options)
    file.statement("CREATE TABLE held AS SELECT * FROM t")
    for source, keys, limit, offset in questions:
        found = ordered(rows.columns, range(MANY), keys)[offset:offset + limit]
        file.answer(f"SELECT id FROM {source}{by(keys)} LIMIT {limit} OFFSET {offset}", *rows.pick("id", found))


OTHERS = {"i8": pa.int8(), "i16": pa.int16(), "i32": pa.int32(), "u8": pa.uint8(), "u16": pa.uint16(), "u32": pa.uint32(), "u64": pa.uint64(), "day": pa.date32(),
          "single": pa.float32(), "flag": pa.bool_(), "wide": pa.decimal128(30, 2)}
LAST, FIRST = ("ASC NULLS LAST", "DESC NULLS LAST"), ("ASC NULLS LAST", "DESC NULLS FIRST")
THEN = ("id", "DESC NULLS LAST")
# A heap holds up to 2,048 rows for one thread, and 8,192 for several.
LARGE = [(source, [(key, order)], limit, 0) for source, key, order, limit in [
    *itertools.product(("t", "held"), ("mixed", "falling", "few", "word"), FIRST, (2049,)), *itertools.product(("held",), OTHERS, LAST, (2049,)),
    *itertools.product(("t", "numbers"), ("price",), LAST, (3, 2049, 6000)), *itertools.product(("t",), ("mixed", "few", "falling", "word"), LAST[1:], (8193,)),
    ("held", "few", "ASC NULLS FIRST", 15_000)]]
TWO_KEYS = [("held", [(key, order), THEN], 2100, 0) for key in ("mixed", "falling", "few", "word", "wide", "i32") for order in ("ASC NULLS LAST", "DESC NULLS FIRST", "DESC NULLS LAST")]
SMALL = [("held", [(key, order), *then], 12, 3) for key in ("mixed", "falling", "few", "word", "price", *OTHERS) for order in ORDERS for then in ([], [THEN])]


def coded(kind, code):
    """A value for a small number. Two of them are peers if the numbers are equal, and -0.0 is a peer of 0.0."""
    if code is None:
        return None
    if pa.types.is_boolean(kind):
        return code % 2 == 0
    if pa.types.is_floating(kind):
        return [math.nan, -0.0, 0.0][code] if code < 3 else (code - 20) * 0.5
    if pa.types.is_unsigned_integer(kind):
        return code * ((1 << (kind.bit_width - 6)) + 1)
    if pa.types.is_integer(kind):
        return (code - 20) * (1 << (kind.bit_width - 7)) + code % 3
    if pa.types.is_date(kind):
        return dt.date(2000, 1, 1) + dt.timedelta(days=40 * code)
    if pa.types.is_timestamp(kind):
        return dt.datetime(2000, 1, 1) + dt.timedelta(hours=1000 * code, microseconds=code)
    if pa.types.is_decimal(kind):
        return Decimal(code - 20).scaleb(kind.precision - kind.scale - 3) + Decimal(code) / 4
    word = ["", "é", "e"][code] if code < 3 else f"k{code:03d}" * (1 + code % 4)
    return word.encode() if pa.types.is_binary(kind) else word


KINDS = [pa.int8(), pa.int16(), pa.int32(), pa.int64(), pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64(), pa.float32(), pa.float64(), pa.bool_(),
         pa.date32(), pa.timestamp("us"), pa.decimal128(9, 2), pa.decimal128(38, 4), pa.string(), pa.large_string(), pa.binary()]


def peers(file):
    """Windows whose partitions and peers are of each type. A few partitions are long, and the peers change after most rows."""
    count = 900
    parts, places = [file.random.choice([None, 3, 4, 5]) for _ in range(count)], [file.random.choice([None] * 3 + list(range(40))) for _ in range(count)]
    for number, kind in enumerate(KINDS):
        arrays = {name: pa.array([coded(kind, code) for code in codes], kind) for name, codes in (("p", parts), ("o", places))}
        table, answer = pa.table({"id": pa.array(range(count), pa.int64()), **arrays}), {}
        file.parquet(f"t{number}", table)
        columns = table.to_pydict()
        equal = lambda name, row: None if columns[name][row] is None else (rank(columns[name][row]),)  # noqa: E731
        whole = ordered(columns, range(count), [("p", "ASC NULLS FIRST"), ("o", "ASC NULLS FIRST")])
        for _, part in itertools.groupby(whole, lambda row: equal("p", row)):
            before = total = 0
            for dense, (_, group) in enumerate(itertools.groupby(part, lambda row: equal("o", row)), 1):
                group = list(group)
                total += sum(group)
                answer |= {row: (before + 1, dense, before + len(group), total) for row in group}
                before += len(group)
        file.answer("SELECT id, rank() OVER w AS r, dense_rank() OVER w AS d, count(*) OVER w AS n, sum(id) OVER w::BIGINT AS s"
                    f" FROM t{number} WINDOW w AS (PARTITION BY p ORDER BY o NULLS FIRST) ORDER BY id",
                    [(name, "int64") for name in ("id", *"rdns")], [map(str, (row, *answer[row])) for row in range(count)])


FILES = {"one_key": functools.partial(sort, 1), "several_keys": functools.partial(sort, 2), "peers": peers,
         "large_limits": functools.partial(limits, questions=LARGE), "limits": functools.partial(limits, questions=TWO_KEYS + SMALL)} | {
    f"best_of_{name}": functools.partial(best, name) for name in LAYOUTS}
