# SPDX-License-Identifier: MIT
"""Lists that a query makes are valid Arrow lists of every type. tests/sql_templates/computed_lists.py has more of their values."""
import datetime as dt
from decimal import Decimal
import itertools

import pyarrow as pa
import quixote as qe

ROWS = 200
VALUES = {
    pa.int8(): lambda i: i % 100 - 50, pa.uint16(): lambda i: 65535 - i, pa.int64(): lambda i: 2**62 - i, pa.uint64(): lambda i: 2**64 - 1 - i, pa.float32(): lambda i: i / 4, pa.float64(): lambda i: i / 7,
    pa.bool_(): lambda i: i % 3 == 0, pa.decimal128(9, 2): lambda i: Decimal(i) / 4, pa.decimal128(38, 3): lambda i: Decimal(10**30 + i), pa.date32(): lambda i: dt.date(2024, 1, 1) + dt.timedelta(days=i),
    pa.timestamp("us"): lambda i: dt.datetime(2024, 1, 2) + dt.timedelta(seconds=i), pa.string(): lambda i: "" if i % 5 == 0 else "text " * (i % 4) + str(i), pa.large_string(): lambda i: "ä" * (i % 20),
    pa.binary(): lambda i: bytes([i % 256, 0]), pa.large_list(pa.int32()): lambda i: [i] * (i % 3)}


def test_lists_of_every_type_are_valid():
    with qe.Session() as session:
        for (kind, value), with_nulls in itertools.product(VALUES.items(), (True, False)):
            a, b = ([None if with_nulls and i % every == 0 else value(i + more) for i in range(ROWS)] for every, more in ((7, 0), (11, 1)))
            data = pa.table({"id": range(ROWS), "a": pa.array(a, kind), "b": pa.array(b, kind)})
            # Batches that do not begin at a full byte of a bitmap.
            session.register("t", pa.concat_tables([data.slice(0, 75), data.slice(75, 3), data.slice(78)]))
            for sql, of_row in {"SELECT [a, b, NULL, a] AS l FROM t": lambda i: [a[i], b[i], None, a[i]], "SELECT [a, b, a][2:] AS l FROM t": lambda i: [b[i], a[i]],
                                "SELECT CASE id % 4 WHEN 0 THEN [a] WHEN 1 THEN [a, b] WHEN 2 THEN [] END AS l FROM t": lambda i: [[a[i]], [a[i], b[i]], [], None][i % 4]}.items():
                for where, rows in ("", range(ROWS)), (" WHERE id % 3 = 1", range(1, ROWS, 3)):
                    result = pa.table(session.sql(sql + where).collect())
                    result.validate(full=True)
                    assert result["l"].to_pylist() == [of_row(i) for i in rows], (kind, sql + where)


def test_lists_of_an_arrow_table_become_lists_of_another_type():
    targets = {"TINYINT": int, "BIGINT": int, "DOUBLE": float, "DECIMAL(9,2)": lambda x: Decimal(x).quantize(Decimal("0.01")), "VARCHAR": str, "BOOLEAN": bool}
    with qe.Session() as session:
        for with_nulls in (True, False):
            lists = [None if with_nulls and i % 9 == 4 else [None if with_nulls and (i + k) % 5 == 0 else (i + k) % 100 for k in range(i % 4)] for i in range(ROWS)]
            for kind in (pa.list_(pa.int32()), pa.large_list(pa.int32())):
                # The first list begins later in the buffers.
                session.register("t", pa.table({"id": range(ROWS), "l": pa.array(lists, kind)}).slice(3))
                for target, convert in targets.items():
                    want = [None if x is None else [None if y is None else convert(y) for y in x] for x in lists]
                    for sql, expected in {f"SELECT l::{target}[] AS l FROM t": want[3:], f"SELECT l::{target}[] AS l FROM t WHERE id % 3 = 1": want[4::3], f"SELECT l::{target}[] AS l FROM t WHERE len(l) > 5": [],
                                          f"SELECT (l::{target}[])[2:] AS l FROM t": [None if x is None else x[1:] for x in want[3:]]}.items():
                        result = pa.table(session.sql(sql).collect())
                        result.validate(full=True)
                        assert result["l"].to_pylist() == expected, (kind, with_nulls, sql)
