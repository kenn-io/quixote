"""Casts between text, numbers and Booleans, in SQL against DuckDB and through Python expressions."""
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "b": pa.array([True, False, None]),
    "i": pa.array([7, 0, -1], pa.int64()),
    "f": pa.array([1.5, 0.0, -0.1], pa.float32()),
    "g": pa.array([1e20, 0.0, None], pa.float64()),
    "m": pa.array([Decimal("1.50"), Decimal("0.00"), Decimal("-0.05")], pa.decimal128(10, 2)),
    "h": pa.array([Decimal(10**37), Decimal(0), None], pa.decimal128(38, 0)),
    "s": pa.array(["1", "0", None]),
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


def column(session, sql):
    return pa.table(session.sql(sql).collect()).column(0)


def test_sql_cast_in_a_filter_group_and_parameter(session):
    source = "(VALUES ('1.50', 'yes'), ('1.5', 'no'), ('2', 'yes')) v(s, b)"
    assert column(session, f"SELECT count(*) FROM {source} WHERE CAST(s AS DECIMAL(4,2)) = 1.5 AND b::BOOLEAN").to_pylist() == [1]
    got = pa.table(session.sql(
        f"SELECT CAST(s AS DECIMAL(4,2)) AS d, count(*) AS n FROM {source} GROUP BY 1 ORDER BY 1").collect())
    assert got.to_pydict() == {"d": [Decimal("1.50"), Decimal("2.00")], "n": [2, 1]}
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT CAST(? AS DECIMAL(5,2)), CAST(? AS BOOLEAN), CAST(? AS VARCHAR)", ("1e1", "yes", 2.5))
        assert cur.fetchall() == [(Decimal("10.00"), True, "2.5")]


def test_python_casts(session):
    query = session.sql("SELECT * FROM t")
    got = pa.table(query.select(
        qe.col("m").cast(qe.Type.utf8).alias("m"), qe.col("b").cast(qe.Type.utf8).alias("b"),
        qe.col("g").cast(qe.Type.large_utf8()).alias("g"), qe.col("m").cast(qe.Type.boolean).alias("mb"),
        qe.col("s").cast(qe.Type.boolean).alias("sb"), qe.col("b").cast(qe.Type.decimal128(3, 1)).alias("bd"),
        qe.col("s").cast(qe.Type.decimal128(5, 2)).alias("sd"),
    ).collect())
    assert got.schema.types == [pa.string(), pa.string(), pa.large_string(), pa.bool_(), pa.bool_(), pa.decimal128(3, 1),
                                pa.decimal128(5, 2)]
    assert got.to_pydict() == {
        "m": ["1.50", "0.00", "-0.05"], "b": ["true", "false", None], "g": ["1e+20", "0.0", None],
        "mb": [True, False, True], "sb": [True, False, None], "bd": [Decimal("1.0"), Decimal("0.0"), None],
        "sd": [Decimal("1.00"), Decimal("0.00"), None],
    }


def test_python_cast_of_text_to_decimal_rounds_as_in_sql(session):
    session.register("w", pa.table({"s": ["1.999", "-1.999", "oops"]}))
    query = session.sql("SELECT s FROM w")
    kind = qe.Type.decimal128(5, 2)
    got = pa.table(query.select(qe.col("s").try_cast(kind).alias("d"), qe.col("s").try_cast(kind, rounding="truncate").alias("cut")).collect())
    assert got.to_pydict() == {"d": [Decimal("2.00"), Decimal("-2.00"), None], "cut": [Decimal("1.99"), Decimal("-1.99"), None]}
    assert column(session, "SELECT TRY_CAST(s AS DECIMAL(5,2)) FROM w").to_pylist() == [Decimal("2.00"), Decimal("-2.00"), None]
    with pytest.raises(ValueError, match="decimal"):
        query.select(qe.col("s").cast(kind)).collect()


def test_python_casts_between_boolean_and_numbers(session, subtests):
    for number in [qe.Type.float64, qe.Type.decimal128(10, 2), qe.Type.float32, qe.Type.int64]:
        with subtests.test(number=str(number)):
            # A column that has no nulls gives none, unless a failed try_cast could.
            schema = pa.schema([pa.field("b", pa.bool_(), nullable=False)])
            session.register("booleans", pa.table({"b": [True, False]}, schema=schema))
            query = session.sql("SELECT b FROM booleans")
            back = query.select(qe.col("b").cast(number).alias("n")).select(
                qe.col("n").cast(qe.Type.boolean).alias("b"), qe.col("n").try_cast(qe.Type.boolean).alias("tried"))
            result = pa.table(back.collect())
            assert result.to_pydict() == {"b": [True, False], "tried": [True, False]}
            assert [field.nullable for field in result.schema] == [False, True]
            for source, target in ((qe.Type.boolean, number), (number, qe.Type.boolean)):
                for null in (qe.lit_null(source).cast(target), qe.lit_null(source).try_cast(target)):
                    nulls = pa.table(query.select(null.alias("x")).collect())["x"]
                    assert nulls.to_pylist() == [None, None]
                    assert nulls.type == pa.table(query.select(qe.lit_null(target).alias("x")).collect())["x"].type


def test_cast_binds_its_operand_once(session):
    # Twice at each level would be 2^60 times here.
    expression = qe.col("b")
    for _ in range(30):
        expression = expression.cast(qe.Type.float64).cast(qe.Type.boolean)
    session.register("nullable", pa.table({"b": [True, False, None]}))
    query = session.sql("SELECT b FROM nullable")
    assert pa.table(query.select(expression.alias("b")).collect())["b"].to_pylist() == [True, False, None]
    grouped = query.group_by("b").agg(qe.col("b").count_distinct().alias("n"), qe.col("b").count().cast(qe.Type.float64).cast(
        qe.Type.boolean).alias("any"))
    assert "[b; __reduction0, __reduction1]" in grouped.explain()
