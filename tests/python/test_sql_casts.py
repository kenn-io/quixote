"""Casts between text, numbers and Booleans, in SQL against DuckDB and through Python expressions."""
from decimal import Decimal
import datetime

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


@pytest.fixture(scope="module")
def duck():
    import duckdb

    with duckdb.connect() as con:
        con.register("t", T)
        yield con


def column(session, sql):
    return pa.table(session.sql(sql).collect()).column(0)


def text_rows(values):
    return "(VALUES " + ", ".join(f"('{v}')" for v in values) + ") v(s)"


TRUE = ["true", "TRUE", "True", "t", "T", "yes", "YES", "y", "1"]
FALSE = ["false", "False", "f", "F", "no", "N", "0"]
NOT_BOOLEAN = ["", " true", "true ", "on", "off", "2", "tru", "01", "1.0", "null", "é"]


def test_sql_string_column_to_boolean(session, duck):
    sql = f"SELECT TRY_CAST(s AS BOOLEAN) FROM {text_rows(TRUE + FALSE + NOT_BOOLEAN)}"
    want = [True] * len(TRUE) + [False] * len(FALSE) + [None] * len(NOT_BOOLEAN)
    assert [r[0] for r in duck.execute(sql).fetchall()] == want
    assert column(session, sql).to_pylist() == want
    assert column(session, f"SELECT s::BOOLEAN FROM {text_rows(TRUE)}").to_pylist() == [True] * len(TRUE)
    for text in NOT_BOOLEAN:
        with pytest.raises(ValueError, match="cannot be converted to bool"):
            session.sql(f"SELECT CAST(s AS BOOLEAN) FROM {text_rows([text])}").collect()


DECIMALS = [
    "1", "1.005", "1.015", "-1.005", "1.004999", "0.995", "-0.005", "-0.004", " 1.5 ", "\t1.5\n", "+1.5", ".5", "5.",
    "1e2", "1E+2", "1e-2", "1.5e3", "99999999.99", "99999999.994", "99999999.995", "100000000", "00012", "-0", "0e999",
    "1e40", "1e-50", "12345678901234567890123456789012345678", "123456789012345678901234567890123456789",
    "0." + "0" * 60 + "1", "", " ", ".", "-", "+", "e5", "1e", "1e+", "1,000", "1 000", "--1",
    "1.2.3", "$5", "nan", "inf", "0x10", "١",
]


@pytest.mark.parametrize("kind", ["DECIMAL(10,2)", "DECIMAL(4,1)", "DECIMAL(38,0)", "DECIMAL(18,3)"])
def test_sql_string_column_to_decimal(session, duck, kind):
    sql = f"SELECT TRY_CAST(s AS {kind}) FROM {text_rows(DECIMALS)}"
    want = [r[0] for r in duck.execute(sql).fetchall()]
    got = column(session, sql)
    precision, scale = map(int, kind[8:-1].split(","))
    assert got.type == pa.decimal128(precision, scale)
    assert got.to_pylist() == want
    good = [v for v, w in zip(DECIMALS, want, strict=True) if w is not None]
    assert column(session, f"SELECT CAST(s AS {kind}) FROM {text_rows(good)}").to_pylist() == [w for w in want if w is not None]
    # A constant takes the same path as a column.
    for text, value in zip(DECIMALS, want, strict=True):
        assert column(session, f"SELECT TRY_CAST('{text}' AS {kind})").to_pylist() == [value], text


@pytest.mark.parametrize("text, kind, want", [
    # Valid numbers that DuckDB 2.0.1 refuses.
    ("1" + "0" * 60 + "e-60", "DECIMAL(4,1)", Decimal("1.0")),
    ("1e-2", "DECIMAL(38,38)", Decimal("0.01")),
    ("1e-32768", "DECIMAL(4,1)", Decimal("0.0")),
    ("1e-32769", "DECIMAL(4,1)", None),
    ("0.99999999999999999999999999999999999999", "DECIMAL(38,38)", Decimal("0.99999999999999999999999999999999999999")),
    # Rounding up adds a digit, which no longer fits.
    ("0.999999999999999999999999999999999999995", "DECIMAL(38,38)", None),
    ("99999999999999999999999999999999999999.4", "DECIMAL(38,0)", Decimal("9" * 38)),
    ("99999999999999999999999999999999999999.5", "DECIMAL(38,0)", None),
])
def test_sql_string_to_decimal_at_the_limits(session, text, kind, want):
    assert column(session, f"SELECT TRY_CAST(s AS {kind}) FROM {text_rows([text])}").to_pylist() == [want]


def test_sql_string_to_decimal_errors(session):
    for text in ("", "1,000", "100000000", "99999999.995"):
        with pytest.raises(ValueError, match=r"converted to decimal"):
            session.sql(f"SELECT CAST(s AS DECIMAL(10,2)) FROM {text_rows([text])}").collect()
    # As for integers, digit separators belong to SQL literals and not to data.
    assert column(session, "SELECT TRY_CAST(s AS DECIMAL(10,2)) FROM (VALUES ('1_000')) v(s)").to_pylist() == [None]


@pytest.mark.parametrize("expression", [
    "CAST(m AS VARCHAR)", "CAST(h AS VARCHAR)", "CAST(b AS VARCHAR)", "CAST(g AS VARCHAR)", "CAST(f AS VARCHAR)",
    "CAST(b AS DOUBLE)", "CAST(b AS DECIMAL(3,2))", "CAST(m AS BOOLEAN)", "CAST(h AS BOOLEAN)", "CAST(g AS BOOLEAN)",
    "CAST(f AS BOOLEAN)", "TRY_CAST(b AS DECIMAL(1,1))", "m || 'x'", "b || '-' || g", "concat(b, m, g, f, i)",
    "concat_ws('/', m, b, g)", "CAST(sum(i) OVER () AS VARCHAR)", "CAST(CAST(m AS VARCHAR) AS DECIMAL(10,2))",
    "CAST(-m AS VARCHAR)", "CAST(CAST(1 AS DECIMAL(38,0)) AS VARCHAR)", "CAST(CAST(-0.5 AS DECIMAL(38,37)) AS VARCHAR)",
    "CAST(CAST('nan' AS DOUBLE) AS BOOLEAN)", "CAST(CAST('-0.0' AS DOUBLE) AS BOOLEAN)",
])
def test_sql_scalar_cast(session, duck, expression):
    sql = f"SELECT {expression} FROM t"
    assert column(session, sql).to_pylist() == [r[0] for r in duck.execute(sql).fetchall()]


@pytest.mark.parametrize("value", [
    "0", "-0.0", "1", "-1", "0.1", "100000", "123456", "1e7", "123456789012345", "1234567890123456", "12345678901234567",
    "1e15", "1e16", "9999999999999998", "1e17", "1.5e16", "0.001", "0.0001", "0.00012", "0.00001", "0.000012345", "1e-7",
    "1e21", "123456.789", "3.14159265358979", "0.30000000000000004", "1.7976931348623157e308", "5e-324",
])
def test_sql_floating_point_to_text(session, duck, value):
    small = 1e-30 < abs(float(value)) < 1e30 or float(value) == 0
    for kind in ("DOUBLE", "FLOAT") if small else ("DOUBLE",):
        sql = f"SELECT CAST(x AS VARCHAR) FROM (SELECT CAST('{value}' AS {kind}) AS x) z"
        want = duck.execute(sql).fetchall()[0][0]
        assert column(session, sql).to_pylist() == [want]
    # The shortest digits that read back as the same number, as Python prints it.
    assert column(session, f"SELECT CAST(CAST('{value}' AS DOUBLE) AS VARCHAR)").to_pylist() == [repr(float(value))]


def test_sql_not_a_number_to_text(session, duck):
    sql = "SELECT CAST(x AS VARCHAR) FROM (SELECT CAST(s AS DOUBLE) AS x FROM (VALUES ('nan'), ('inf'), ('-inf')) v(s)) z"
    assert [r[0] for r in duck.execute(sql).fetchall()] == column(session, sql).to_pylist() == ["nan", "inf", "-inf"]


def test_sql_decimal_text_has_a_leading_zero(session, duck):
    # DuckDB drops the zero only when every digit is a decimal place. PostgreSQL never does.
    sql = "SELECT CAST(CAST('0.125' AS DECIMAL(3,3)) AS VARCHAR)"
    assert duck.execute(sql).fetchall() == [(".125",)]
    assert column(session, sql).to_pylist() == ["0.125"]


def test_sql_cast_of_true_that_does_not_fit(session):
    with pytest.raises(ValueError):
        session.sql("SELECT CAST(b AS DECIMAL(1,1)) FROM t").collect()


@pytest.mark.parametrize("kind", ["DATE", "TIMESTAMP", "VARCHAR", "DECIMAL(10,2)", "BOOLEAN", "BIGINT", "TIME"])
def test_sql_null_from_a_derived_table_takes_the_type_of_a_cast(session, duck, kind):
    session.execute("CREATE OR REPLACE VIEW nulls AS SELECT 1 AS k, NULL AS n")
    duck.execute("CREATE OR REPLACE VIEW nulls AS SELECT 1 AS k, NULL AS n")
    want = column(session, f"SELECT CAST(NULL AS {kind})").type
    for source in ("(SELECT NULL AS n) z", "(SELECT NULL AS n, 1 AS k) z", "nulls z"):
        sql = f"SELECT CAST(z.n AS {kind}) FROM {source}"
        assert duck.execute(sql).fetchall() == [(None,)]
        got = column(session, sql)
        assert got.to_pylist() == [None] and got.type == want


def test_sql_insert_takes_a_null_between_stars(session):
    session.execute("CREATE TABLE dst (a BIGINT, d DATE); INSERT INTO dst SELECT * FROM (SELECT 1 AS a, NULL AS d) z")
    assert pa.table(session.sql("SELECT * FROM dst").collect()).to_pylist() == [{"a": 1, "d": None}]
    session.execute("DROP TABLE dst")


def test_sql_cast_only_fails_on_rows_that_are_read(session):
    source = "(VALUES ('1.5', 1), ('oops', 2)) v(s, k)"
    assert column(session, f"SELECT CAST(s AS DECIMAL(4,1)) FROM {source} WHERE k = 1").to_pylist() == [Decimal("1.5")]
    assert column(session, f"SELECT CASE WHEN k = 1 THEN CAST(s AS DECIMAL(4,1)) END FROM {source}").to_pylist() == [
        Decimal("1.5"), None]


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


@pytest.mark.parametrize("number", [qe.Type.float64, qe.Type.decimal128(10, 2), qe.Type.float32, qe.Type.int64], ids=str)
def test_python_casts_between_boolean_and_numbers(session, number):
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


def test_a_cast_to_date64_gives_whole_days_from_date64_too(session):
    """Arrow allows no time of day in a DATE64, but data from outside can have one."""
    day = 86_400_000
    raw = pa.table({"d": pa.array([1, day + 1, -1, 3 * day, None], pa.date64())})
    session.register("raw", raw)
    column = qe.col("d")
    rows = session.sql("FROM raw")
    for query in (session.sql("SELECT d::DATE64 AS d FROM raw"), session.sql("SELECT TRY_CAST(d AS DATE64) AS d FROM raw"),
                  rows.select(column.cast(qe.Type.date64()).alias("d")), rows.select(column.try_cast(qe.Type.date64()).alias("d"))):
        got = pa.table(query.collect())
        got.validate(full=True)
        assert got["d"].cast(pa.int64()).to_pylist() == [0, day, -day, 3 * day, None]
    assert pa.table(session.sql("SELECT count(*) AS n FROM raw WHERE d::DATE64 = DATE '1970-01-02'").collect())["n"].to_pylist() == [1]
    assert pa.table(rows.collect()).equals(raw)  # Without a cast they stay as they are.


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
    assert "[k0; a1, a2]" in grouped.explain()


def test_casts_keep_large_values_and_dates_as_they_were(session):
    for big in (9007199254740991.0, 0.1 + 0.2, 1.7976931348623157e308):
        assert column(session, f"SELECT CAST(CAST('{big!r}' AS DOUBLE) AS VARCHAR)").to_pylist() == [repr(big)]
    assert column(session, "SELECT CAST(DATE '2024-01-02' AS VARCHAR)").to_pylist() == ["2024-01-02"]
    assert column(session, "SELECT CAST('2024-01-02' AS DATE)").to_pylist() == [datetime.date(2024, 1, 2)]
