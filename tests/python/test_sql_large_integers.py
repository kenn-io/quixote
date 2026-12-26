# SPDX-License-Identifier: MIT
"""Whole numbers with more than 64 bits in SQL. DuckDB is the reference."""

import os
from decimal import Decimal as D

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

TOP = 2**64 - 1
T = pa.table({
    "k": [0, 1, 2, 3],
    "u": pa.array([0, TOP, 2**63, None], pa.uint64()),
    "b": pa.array([2**63 - 1, -(2**63), 0, None], pa.int64()),
    "i": pa.array([1, -1, 0, None], pa.int32()),
    "d": pa.array([D(2**64), D(-1), D(10) ** 20, None], pa.decimal128(25, 0)),
    "p": pa.array([D("18446744073709551615.5"), D("0.5"), D(-1), None], pa.decimal128(24, 1)),
    "f": [2.0**64, -1.0, 1e30, None],
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        yield con


BIG = [str(2**63), str(TOP), str(2**64), str(-(2**63)), str(-(2**63) - 1), "99999999999999999999", "-99999999999999999999", "9" * 37]


@pytest.mark.parametrize("column", ["u", "b", "i", "d", "p", "f"])
@pytest.mark.parametrize("number", BIG)
def test_comparisons(session, duck, column, number):
    sql = f"""SELECT {column} = {number} AS eq, {column} <> {number} AS ne, {column} < {number} AS lt, {number} <= {column} AS ge, {column} IN (1, {number}) AS among,
              {column} BETWEEN 1 AND {number} AS between_, {column} IS DISTINCT FROM {number} AS different, CASE {column} WHEN {number} THEN 1 ELSE 0 END AS c FROM t ORDER BY k"""
    assert pa.table(session.sql(sql).collect()).to_pydict() == duck.sql(sql).to_arrow_table().to_pydict()


@pytest.mark.parametrize("value", [
    *BIG, f"{TOP} + 1", f"{TOP} - {TOP}", f"-({2**63})", f"{TOP} * 2", f"d - {2**64}", f"{2**64}::DOUBLE", f"{TOP}::UBIGINT", f"{TOP}::VARCHAR", f"coalesce(u, {TOP})", f"greatest(u, {2**63})",
    f"coalesce(b, {2**64})", f"{2**64} IS NULL", f"abs(-{TOP})", f"u & {TOP}::UBIGINT",
])
def test_values(session, duck, value):
    sql = f"SELECT {value} AS v FROM t ORDER BY k"
    assert pa.table(session.sql(sql).collect())["v"].to_pylist() == duck.sql(sql).to_arrow_table()["v"].to_pylist()


@pytest.mark.parametrize("divisor", ["4", "-3", "(b + 1)", f"{2**63}::UBIGINT", "i"])
def test_quotients_are_whole(session, duck, divisor):
    sql = f"SELECT u // {divisor} AS q, {divisor} // u AS other, u % {divisor} AS r FROM t WHERE u > 0 AND {divisor} <> 0 ORDER BY k"
    assert pa.table(session.sql(sql).collect()).to_pylist() == duck.sql(sql).to_arrow_table().to_pylist()


def test_a_quotient_by_zero_is_an_error(session):
    with pytest.raises(ValueError, match="invalid integer division"):
        session.sql("SELECT u // i FROM t").collect()


def test_types(session):
    row = pa.table(session.sql(f"SELECT {2**63 - 1} AS a, {2**63} AS b, -{2**63} AS c, -{2**63 + 1} AS d, 0000000000000000000000001 AS e").collect())
    assert row.schema.types == [pa.int64(), pa.decimal128(19, 0), pa.int64(), pa.decimal128(19, 0), pa.int64()]
    assert row.to_pylist() == [{"a": 2**63 - 1, "b": 2**63, "c": -(2**63), "d": -(2**63) - 1, "e": 1}]
    # DuckDB reports an overflow of a UBIGINT here.
    assert pa.table(session.sql(f"SELECT u + {TOP} AS v FROM t ORDER BY k").collect())["v"].to_pylist() == [TOP, 2 * TOP, 2**63 + TOP, None]


@pytest.mark.parametrize("large", [[TOP], [2**63, TOP], [TOP - k for k in range(12)]], ids=len)
def test_in_lists(session, duck, large):
    session.register("many", pa.table({"k": range(200), "u": pa.array([None if k % 7 == 3 else TOP - k // 2 if k % 2 else k for k in range(200)], pa.uint64())}))
    duck.register("many", session.sql("SELECT * FROM many").to_arrow())
    listed = ", ".join(map(str, [0, 4, *large]))
    for condition in (f"u IN ({listed})", f"u NOT IN ({listed})", f"u IN ({listed}, NULL)", f"u NOT IN ({listed}, NULL)", f"k > 20 AND u IN ({listed})", f"u IN ({listed}) OR k = 3", f"u IN ({TOP}, {2**64}, 4)"):
        sql = f"SELECT k FROM many WHERE {condition} ORDER BY k"
        assert pa.table(session.sql(sql).collect())["k"].to_pylist() == [row[0] for row in duck.execute(sql).fetchall()], condition


def test_in_other_statements(session):
    session.execute("CREATE TABLE ids (u UBIGINT, d DECIMAL(38, 0))")
    session.execute(f"INSERT INTO ids VALUES ({TOP}, {'9' * 38}), (1, {2**64})")
    session.execute(f"UPDATE ids SET d = 7 WHERE u = {TOP}")
    assert pa.table(session.sql(f"SELECT d FROM ids WHERE u >= {2**63} OR d = {2**64} ORDER BY d").collect())["d"].to_pylist() == [7, 2**64]
    assert pa.table(session.sql(f"SELECT t.k FROM t JOIN (VALUES ({TOP}), (0)) v(x) ON t.u = v.x ORDER BY 1").collect())["k"].to_pylist() == [0, 1]


@pytest.mark.parametrize(("sql", "message"), [
    ("SELECT " + "9" * 39, "more than 38 digits"), ("SELECT -" + "9" * 39, "more than 38 digits"), (f"SELECT k FROM t LIMIT {2**64}", "integer|LIMIT"),
    (f"SELECT k FROM t ORDER BY {2**64}", "integer"), (f"INSERT INTO small VALUES ({2**64})", "does not fit"), (f"SELECT round(1.5, {2**64})", "integer"),
])
def test_what_does_not_fit_is_an_error(session, sql, message):
    session.execute("CREATE TABLE IF NOT EXISTS small (u UBIGINT)")
    with pytest.raises((ValueError, TypeError), match=message):
        session.execute(sql) if sql.startswith("INSERT") else session.sql(sql).collect()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize(("condition", "found", "pruned"), [
    (f"u = {TOP}", [5], 2), (f"u >= {2**63}", [2, 3, 4, 5], 1), (f"u IN ({TOP}, {2**63})", [2, 5], 1), (f"u BETWEEN {2**63} AND {2**63 + 1}", [2, 3], 2), (f"{TOP} = u", [5], 2),
    (f"d < -{2**64}", [0], 2),
])
def test_statistics_skip_row_groups(session, tmp_path, condition, found, pruned):
    path = tmp_path / "ids.parquet"
    table = pa.table({"k": range(6), "u": pa.array([1, 2, 2**63, 2**63 + 1, TOP - 1, TOP], pa.uint64()), "d": pa.array([D(-(2**65)), D(0), D(1), D(2), D(3), D(4)], pa.decimal128(25, 0))})
    pq.write_table(table, path, row_group_size=2)
    result = session.sql(f"SELECT k FROM read_parquet('{path}') WHERE {condition} ORDER BY k").collect(profile=True)
    assert pa.table(result)["k"].to_pylist() == found
    scan, = (op for op in result.profile.operators if op["name"] == "ParquetScan")
    assert (scan["row_groups_total"], scan["row_groups_pruned"]) == (3, pruned)
