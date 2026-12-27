"""Lists that a query makes from columns of every type, from lists of another type and from texts."""
import datetime as dt
from decimal import Decimal as D
import functools

import pyarrow as pa

EPOCH = dt.datetime(2024, 1, 2, 3, 4, 5)
TYPES = {
    "int8": (pa.int8(), lambda i: i % 100 - 50), "uint16": (pa.uint16(), lambda i: 65535 - i), "int32": (pa.int32(), lambda i: i * 1000003 % 2**31), "int64": (pa.int64(), lambda i: 2**62 - i),
    "uint64": (pa.uint64(), lambda i: 2**64 - 1 - i), "float32": (pa.float32(), lambda i: i / 4), "float64": (pa.float64(), lambda i: i / 7), "bool": (pa.bool_(), lambda i: i % 3 == 0),
    "small_decimal": (pa.decimal128(9, 2), lambda i: D(i) / 4), "decimal": (pa.decimal128(38, 3), lambda i: D(10**30 + i)), "date": (pa.date32(), lambda i: dt.date(2024, 1, 1) + dt.timedelta(days=i)),
    "timestamp": (pa.timestamp("us"), lambda i: EPOCH + dt.timedelta(seconds=i)), "text": (pa.string(), lambda i: "" if i % 5 == 0 else "text " * (i % 4) + str(i)), "bytes": (pa.binary(), lambda i: bytes([i % 256, 0]))}
# The lists of a row have one element, two or none, or are NULL.
LISTS = ["[a, b]", "[a, b, NULL, a]", "[a, b, a][2:]", "CASE nr % 4 WHEN 0 THEN [a] WHEN 1 THEN [a, b] WHEN 2 THEN [] END", "CASE WHEN nr % 2 = 0 THEN [a, b] END"]
ROWS = 80  # More than one word of a bitmap.


def of_columns(name, file):
    kind, value = TYPES[name]
    for table, nulls in (("whole", False), ("t", True)):
        file.arrow(table, pa.table({"a": pa.array([None if nulls and i % 7 == 0 else value(i) for i in range(ROWS)], kind), "b": pa.array([None if nulls and i % 11 == 3 else value(i + 1) for i in range(ROWS)], kind)}))
        file.compare(table, LISTS)


def of_lists(file):
    lists = ["NULL" if i % 9 == 4 else "[" + ", ".join("NULL" if (i + k) % 5 == 0 else str((i + k) % 100) for k in range(i % 4)) + "]" for i in range(ROWS)]
    file.statement("CREATE TABLE t (nr BIGINT, l INTEGER[])")
    file.statement("INSERT INTO t VALUES " + ", ".join(f"({nr}, {one})" for nr, one in enumerate(lists)))
    file.compare("t", [cast.format(kind) for kind in ("TINYINT", "BIGINT", "DOUBLE", "DECIMAL(9,2)", "VARCHAR", "BOOLEAN") for cast in ("l::{}[]", "(l::{}[])[2:]")])
    file.compare("(SELECT * FROM t WHERE false) e", ["l::BIGINT[]", "[l]"], rows="")
    # With 64-bit offsets, which DuckDB does not have.
    file.statement("CREATE TABLE w AS SELECT nr, l::VARCHAR[]::LARGE_VARCHAR[] AS l FROM t", duckdb="CREATE TABLE w AS SELECT nr, l::VARCHAR[] AS l FROM t")
    file.compare("w", ["l::BIGINT[]", "len(l)"])


def of_texts(file):
    file.table("t", {"nr": "BIGINT", "s": "VARCHAR"}, [(i, None if i % 9 == 4 else ",".join(["", "ab", "a longer part"][(i + k) % 3] for k in range(i % 4))) for i in range(ROWS)])
    file.compare("t", ["string_split(s, ',')", "string_split(s, ',')[2:]", "[s, upper(s)]"])


FILES = {name: functools.partial(of_columns, name) for name in TYPES} | {"lists": of_lists, "texts": of_texts}
