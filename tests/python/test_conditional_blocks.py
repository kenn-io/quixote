"""CASE, COALESCE, GREATEST, LEAST and NULLIF over blocks of rows, checked against DuckDB."""
import datetime
import decimal
import math
import os

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

D = decimal.Decimal
N = 1100  # Four blocks of rows and a part of one, for decimals of many digits twice as many.
FLOATS = [0.0, -0.0, 1.5, -2.25, math.nan, math.inf, -math.inf, 3.0]
VALUES = {
    "i1": (pa.int8(), lambda k: k * 7 % 11 - 5), "i2": (pa.int16(), lambda k: k * 31 % 601 - 300),
    "i4": (pa.int32(), lambda k: [2**31 - 1, -2**31, 3][k % 3] if k % 5 == 0 else k * 13 % 21 - 10),
    "i8": (pa.int64(), lambda k: [2**63 - 1, -2**63][k % 2] if k % 9 == 0 else k * 17 % 23 - 11),
    "u4": (pa.uint32(), lambda k: 2**32 - 1 - k % 3 if k % 4 == 0 else k % 7), "u8": (pa.uint64(), lambda k: 2**64 - 1 - k % 3 if k % 4 == 0 else k % 7),
    "f4": (pa.float32(), lambda k: FLOATS[k * 5 % 8]), "f8": (pa.float64(), lambda k: FLOATS[k * 3 % 8]),
    "d2": (pa.decimal128(9, 2), lambda k: D(k * 37 % 2001 - 1000) / 100), "d4": (pa.decimal128(12, 4), lambda k: D(k * 41 % 90001 - 45000) / 10000),
    "w2": (pa.decimal128(30, 2), lambda k: D(10**26 if k % 6 == 0 else k * 37 % 2001 - 1000) / 100),
    "b": (pa.bool_(), lambda k: k * k % 5 < 2), "s": (pa.string(), lambda k: ["", "a", "ab", "b", "a text of more than twelve bytes"][k * 3 % 5]),
    "t": (pa.date32(), lambda k: datetime.date(2024, 1, 1 + k * 11 % 28)), "ts": (pa.timestamp("us"), lambda k: datetime.datetime(2024, 1, 1 + k * 5 % 28, k % 24)),
}
# Each type has a column without nulls, one with some, whose name ends with n, and another without, whose name ends
# with z. In a row they have smaller, equal and greater values, and unsigned ones on both sides of the greatest signed one.
T = pa.table({name + n: pa.array([None if n == "n" and k * 7 % 10 < 3 else value(k * 3 + 1 if n and k % 7 else k) for k in range(N)], type_)
              for name, (type_, value) in VALUES.items() for n in ("", "n", "z")} | {"k": range(N)})


def at_odd_addresses(column):
    """The same numbers one byte further in memory. A program may lay them out like that."""
    column = column.combine_chunks()
    validity, values = column.buffers()[:2]
    if len(column.buffers()) != 2 or pa.types.is_boolean(column.type):
        return column
    return pa.Array.from_buffers(column.type, len(column), [validity, pa.py_buffer(b"x" + values.to_pybytes()).slice(1)], offset=column.offset)


@pytest.fixture(scope="module", params=["table", "batches", "odd addresses"] + (["parquet"] if os.environ.get("QUIXOTE_TEST_PARQUET") else []))
def engines(request, tmp_path_factory):
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        if request.param == "parquet":
            path = tmp_path_factory.mktemp("conditional") / "t.parquet"
            pq.write_table(T, path, row_group_size=700)
            session.register("t", str(path))
        else:
            tables = {"table": lambda: T, "batches": lambda: pa.Table.from_batches(T.to_batches(max_chunksize=301)),
                      "odd addresses": lambda: pa.table({name: at_odd_addresses(T[name]) for name in T.column_names})}
            session.register("t", tables[request.param]())
        db.register("t", T)
        yield session, db


def check(engines, expressions, where=""):
    session, db = engines
    sql = "SELECT k, " + ", ".join(f"{e} AS x{i}" for i, e in enumerate(expressions)) + f" FROM t {where} ORDER BY k"
    ours, theirs = pa.table(session.sql(sql).collect()).to_pydict(), db.sql(sql).to_arrow_table().to_pydict()
    for i, e in enumerate(expressions):
        # The text of a value tells -0.0 from 0.0, and has one NaN.
        assert list(map(repr, ours[f"x{i}"])) == list(map(repr, theirs[f"x{i}"])), e
    assert ours["k"] == theirs["k"]


FILTERS = ["", "WHERE i1n > 0", "WHERE k % 97 = 5", "WHERE k > 250 AND k < 270"]


@pytest.mark.parametrize("where", FILTERS)
@pytest.mark.parametrize("name", VALUES)
def test_values_of_each_type(engines, name, where):
    a, n, z = name, name + "n", name + "z"
    # Two columns without nulls can be read where they lie, and so can a condition.
    check(engines, [f"CASE WHEN i1 > 0 THEN {a} ELSE {z} END", f"CASE WHEN i8 > i8z THEN {z} ELSE {a} END", f"CASE WHEN b THEN {a} WHEN i4 > i4z THEN {z} ELSE {a} END",
                    f"nullif({a}, {z})", f"coalesce(CASE WHEN b THEN {a} END, {z})"] + ([f"{f}({a}, {z})" for f in ("greatest", "least")] if name[0] != "f" else []), where)
    check(engines, [f"CASE WHEN i1 > 0 THEN {a} ELSE {n} END", f"CASE WHEN i1n > 0 THEN {n} ELSE {a} END", f"CASE WHEN bn THEN {a} END", f"CASE WHEN i4 > i1 OR s = 'a' THEN {n} END",
                    f"CASE WHEN i1 < -2 THEN {a} WHEN i1 < 2 THEN NULL WHEN i1n < 4 THEN {n} ELSE {a} END",
                    f"coalesce({n}, {a})", f"coalesce({n}, {n})", f"coalesce(CASE WHEN b THEN {n} END, {n}, {a})"], where)
    # DuckDB takes either zero of two that are equal, where a float has two.
    numbers = [a, n] if name[0] != "f" else [f"nullif({a}, 0)", f"nullif({n}, 0)"]
    check(engines, [f"{f}({x}, {y})" for f in ("greatest", "least") for x in numbers for y in numbers] +
          [f"nullif({a}, {n})", f"nullif({n}, {a})", f"nullif({n}, (SELECT min({a}) FROM t))"], where)


@pytest.mark.parametrize("where", FILTERS)
def test_conditions(engines, where):
    conditions = ["i4 < 3", "i4n >= 3", "3 > i4n", "i4 <> 3", "NOT i4n = 3", "i8n BETWEEN -3 AND 4", "i8 NOT BETWEEN -3 AND 4", "i1n IN (1, 2, 5)", "i1n NOT IN (1, NULL)", "i2 IS NULL", "i2n IS NOT NULL",
                  "d2 > 1.25", "d2n <= 0", "w2n > 1", "d4 = 0.5", "t > DATE '2024-01-12'", "tn < t", "i4 < i4n", "i8n <= i8", "f8 > 1", "f4n <= f4", "s = 'ab'", "sn > 'a'", "u8 > 3", "u4n = 5", "bn", "NOT b",
                  "true", "NULL", "i1 > 0 AND i4n < 5", "i1n > 0 OR d2n > 2", "NOT (i1n > 0 AND (t < tn OR sn = 'b'))", "i1 + 1 > 2", "coalesce(bn, true)",
                  " OR ".join(f"i2n = {k}" for k in range(-20, 0))]  # More parts than the engine tests at once.
    check(engines, [f"CASE WHEN {c} THEN 1 ELSE 0 END" for c in conditions] + [f"CASE WHEN {c} THEN i8n END" for c in conditions], where)


@pytest.mark.parametrize("where", FILTERS)
def test_constants_and_decimals_of_other_scales(engines, where):
    check(engines, ["CASE WHEN i1 > 0 THEN d2 ELSE 0 END", "CASE WHEN i1 > 0 THEN d2n ELSE 1.5 END", "CASE WHEN i1 > 0 THEN 7 ELSE d4 END", "CASE WHEN i1 > 0 THEN w2 ELSE 0.125 END", "CASE WHEN i1 > 0 THEN 'yes' ELSE 'no' END",
                    "CASE WHEN i1 > 0 THEN 'yes' ELSE sn END", "CASE WHEN i1 > 0 THEN u8 ELSE 0::UBIGINT END", "CASE WHEN i1 > 3 THEN 'high' WHEN i1 > 0 THEN 'some' WHEN i1 = 0 THEN '' END",
                    "greatest(i4n, 3)", "least(i4n, 3)", "greatest(d2n, 1.25)", "coalesce(d2n, 0)", "coalesce(sn, 'none')", "nullif(i4, 3)", "nullif(d2, 0)", "nullif(s, '')", "greatest(sn, s)", "least(s, sn, 'aa')"], where)
    session, _ = engines
    # DuckDB gives these a type with fewer digits.
    got = pa.table(session.sql(f"SELECT d2n, d4, CASE WHEN i1 > 0 THEN d2n ELSE d4 END AS x, CASE WHEN i1 > 0 THEN d4 ELSE w2 END AS y, i1, w2 FROM t {where} ORDER BY k").collect()).to_pylist()
    assert all(row["x"] == (row["d2n"] if row["i1"] > 0 else row["d4"]) and row["y"] == (row["d4"] if row["i1"] > 0 else row["w2"]) for row in got)


@pytest.mark.parametrize("operand,values", [("i1", "1 2 -3"), ("i1n", "1 NULL 4"), ("i8", "-3 9223372036854775807 5"), ("d2n", "0.75 -1.25 3"), ("t", "DATE'2024-01-05' DATE'2024-01-07' tn"), ("u8n", "3 5 6"),
                                            ("f8n", "1.5 0 'nan'::DOUBLE"), ("sn", "'a' '' 'b'"), ("i1 % 3", "0 1 2"), ("i4n", "i1 i1n 3")])
def test_case_with_an_operand(engines, operand, values):
    values = values.split()
    for where in FILTERS:
        check(engines, [f"CASE {operand} " + " ".join(f"WHEN {v} THEN {r}" for v, r in zip(values, results)) + f"{rest} END" for results, rest in
                        [((10, 20, 30), " ELSE 0"), ((10, 20, 30), ""), (("sn", "'x'", "s"), " ELSE 'none'"), (("d2n", "NULL", "d2"), " ELSE 0")]], where)
    many = " ".join(f"WHEN {k} THEN {k * k}" for k in range(-20, 20))
    check(engines, [f"CASE i4n {many} ELSE -1 END"])


def test_only_a_value_that_is_taken_can_fail(engines):
    session, _ = engines
    bad = "CAST(CASE WHEN k = 777 THEN 'x' ELSE '5' END AS INTEGER)"
    for e in [f"CASE WHEN k <> 777 THEN {bad} ELSE 0 END", f"CASE WHEN k = 777 THEN 0 ELSE {bad} END", f"coalesce(CASE WHEN k = 777 THEN 1 END, {bad})",
              f"CASE k WHEN 777 THEN 0 ELSE {bad} END", f"CASE WHEN k = 777 THEN 1 WHEN {bad} = 5 THEN 2 END"]:
        assert pa.table(session.sql(f"SELECT max({e}) AS m, count(*) AS c FROM t").collect()).to_pylist() == [{"m": 2 if "THEN 2" in e else 5, "c": N}], e
    for e in [f"CASE WHEN k > 5 THEN {bad} ELSE 0 END", f"CASE WHEN {bad} = 5 THEN 1 END", f"coalesce({bad}, 1)", f"coalesce(CASE WHEN k < 777 THEN 1 END, {bad})", f"greatest(1, {bad})", f"nullif({bad}, 3)", f"nullif(3, {bad})",
              f"CASE {bad} WHEN 1 THEN 1 END"]:
        with pytest.raises(ValueError, match="a string cannot be converted to int32"):
            session.sql(f"SELECT max({e}) AS m FROM t").collect()
        assert pa.table(session.sql(f"SELECT count({e}) AS c FROM t WHERE k <> 777").collect())["c"][0].as_py() >= 0
    # A null beside the failed value keeps the error out of NULLIF.
    assert pa.table(session.sql(f"SELECT count(nullif(CASE WHEN k <> 777 THEN 1 END, {bad})) AS c FROM t").collect()).to_pylist() == [{"c": N - 1}]


def test_a_decimal_too_large_for_the_result_fails_only_if_it_is_taken():
    large = D(10**37)
    table = pa.table({"k": range(400), "a": pa.array([D(k) / 10**4 for k in range(400)], pa.decimal128(38, 4)),
                      "w": pa.array([large if k == 300 else D(k) for k in range(400)], pa.decimal128(38, 0)),
                      "wn": pa.array([None if k == 300 else D(k) for k in range(400)], pa.decimal128(38, 0))})
    k, a = qe.col("k"), qe.col("a")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        query = session.sql("SELECT * FROM t")
        for other in (qe.col("w"), large):
            assert pa.table(query.select(qe.if_else(k > -1, a, other).alias("x")).collect())["x"].to_pylist() == table["a"].to_pylist()
            with pytest.raises(ValueError, match="overflow"):
                query.select(qe.if_else(k != 300, a, other).alias("x")).collect()
        got = pa.table(query.select(qe.if_else(k < 5, a, qe.col("wn")).alias("x")).collect())["x"].to_pylist()
        assert got == [D(i) / 10**4 if i < 5 else None if i == 300 else D(i) for i in range(400)]


def test_failing_rows_in_every_batch_on_many_threads():
    # Every tenth row has a divisor of zero and a text that is no number, in 120 batches for 8 threads.
    rows = 48_000
    table = pa.table({"k": range(rows), "d": [k % 10 for k in range(rows)], "s": [None if k % 7 == 3 else "none" if k % 10 == 0 else str(k % 10) for k in range(rows)]})
    good = [k for k in range(rows) if k % 10]
    divided, cast = [100 // (k % 10) for k in good], [k % 10 for k in good if k % 7 != 3]
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=400)))
        def run(sql):
            return pa.table(session.sql(sql).collect()).to_pylist()
        assert run("SELECT sum(CASE WHEN d <> 0 THEN 100 // d ELSE 0 END) AS a, sum(CASE d WHEN 0 THEN 0 ELSE 100 // d END) AS b, count(CASE WHEN d = 0 THEN NULL WHEN 100 // d > 30 THEN 1 END) AS c, "
                   "sum(CASE WHEN s <> 'none' THEN CAST(s AS INTEGER) END) AS e, sum(coalesce(CASE WHEN d = 0 THEN 0 END, 100 % d)) AS f, sum(100 // d) FILTER (WHERE d > 0) AS g FROM t") == [{
            "a": sum(divided), "b": sum(divided), "c": sum(x > 30 for x in divided), "e": sum(cast), "f": sum(100 % (k % 10) for k in good), "g": sum(divided)}]
        assert run("SELECT d, sum(CASE WHEN d <> 0 THEN 100 // d ELSE -1 END) AS a FROM t WHERE k % 3 = 0 GROUP BY d ORDER BY d") == [
            {"d": d, "a": len(range(0, rows, 30)) * (100 // d if d else -1)} for d in range(10)]
        for sql, message in [("SELECT sum(CASE WHEN d < 5 THEN 100 // d ELSE 0 END) AS a FROM t", "division"), ("SELECT sum(CASE WHEN d >= 0 THEN CAST(s AS INTEGER) END) AS a FROM t", "a string cannot be converted")]:
            with pytest.raises(ValueError, match=message):
                run(sql)


@pytest.mark.parametrize("name", VALUES)
def test_the_table_has_every_order_of_two_values(name):
    pairs = [(a, b) for a, b in zip(T[name].to_pylist(), T[name + "n"].to_pylist()) if b is not None and a == a and b == b]
    assert {(a > b) - (a < b) for a, b in pairs} == {-1, 0, 1}
    if name == "u8":
        assert {(a >= 2**63, b >= 2**63) for a, b in pairs} == {(False, False), (False, True), (True, False), (True, True)}
