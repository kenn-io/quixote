from datetime import date

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def test_date32_calendar_across_two_gregorian_cycles():
    duckdb = pytest.importorskip("duckdb")
    epoch = date(1970, 1, 1)
    first = (date(1600, 1, 1) - epoch).days
    end = (date(2401, 1, 1) - epoch).days
    days = pa.array(range(first - 1, end), pa.int32()).view(pa.date32()).slice(1)
    dates = pa.table({"d": days})
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("dates", dates)
        expected = db.sql("""
            select year(d)::bigint, month(d)::integer, day(d)::integer,
                   date_trunc('year', d)::date, date_trunc('month', d)::date,
                   date_trunc('day', d)::date from dates
        """).to_arrow_table()
    d = qe.col("d")
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        parts = session.from_arrow(dates).select(
            d.year(), d.month(), d.day(), *(d.date_trunc(unit) for unit in ("year", "month", "day")))
        actual = pa.table(parts.collect())
    assert actual.rename_columns(expected.column_names).equals(expected)


def test_decimal_compared_with_literals_of_other_scales(subtests):
    for column_type in [pa.decimal128(15, 2), pa.decimal128(38, 10), pa.decimal128(9, 0)]:
        with subtests.test(column_type=str(column_type)):
            # A literal of a smaller scale is rescaled once to the column's scale.
            # Comparisons must give the same rows as exact decimal arithmetic for
            # literals that are rescaled, literals too long to rescale, and literals
            # of a larger scale than the column, on either side of each operator.
            import operator
            import random
            from decimal import Decimal, localcontext

            rng = random.Random(3)
            scale = column_type.scale
            with localcontext() as exact:
                exact.prec = 60
                values = [None if rng.random() < 0.1 else Decimal(rng.randrange(-3000, 3000)) / (100 if scale else 1)
                          for _ in range(5000)]
                values[:4] = [Decimal(0), Decimal(1), Decimal(-1), Decimal(10)]
                literals = [Decimal("1"), Decimal("0"), Decimal("-1"), Decimal("10"), Decimal("1.5"), Decimal("1.005"),
                            Decimal("0.0000000001"), Decimal("12345678901234567890123456789")]
            table = pa.table({"k": pa.array(range(len(values)), pa.int64()), "d": pa.array(values, column_type)})
            operators = [operator.lt, operator.le, operator.eq, operator.ne, operator.gt, operator.ge]
            d = qe.col("d")
            with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
                for literal in literals:
                    for compare in operators:
                        for expression, truth in ((compare(d, literal), lambda v: compare(v, literal)),
                                                  (compare(qe.lit(literal), d), lambda v: compare(literal, v))):
                            kept = [k for k, v in enumerate(values) if v is not None and truth(v)]
                            dense = session.from_arrow(table).filter(expression).select("k").collect()
                            assert pa.table(dense)["k"].to_pylist() == kept, (literal, compare.__name__)
                            later = session.from_arrow(table).filter(qe.col("k") >= 100).filter(expression).select("k")
                            assert pa.table(later.collect())["k"].to_pylist() == [k for k in kept if k >= 100]
