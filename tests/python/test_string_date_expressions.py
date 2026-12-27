"""String and Date32 expressions through the public query API."""
from datetime import date

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def test_string_transforms_against_duckdb():
    batch = pa.record_batch({
        "s": ["skip", None, "", " Éa雪\0😀 ", "e\u0301", "\tA\n", "\u3000B\xa0", "       "],
        "t": ["skip", "x", None, "Ab", "", "\r", "é", "x"],
    }).slice(1)
    s, t = qe.col("s"), qe.col("t")
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("strings", batch)
        expected = db.sql("""
            select length(s), octet_length(encode(s)), trim(s), ltrim(s), rtrim(s),
                   s || t, 'x' || t from strings
        """).fetchall()
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(batch)
        out = pa.table(q.select(s.length(), s.byte_length(), s.trim(), s.ltrim(),
                                s.rtrim(), s.concat(t), qe.lit("x").concat(t)).collect())
        assert list(zip(*(col.to_pylist() for col in out.columns))) == expected
        assert out.schema.types[:2] == [pa.int64(), pa.int64()]
        # Accented letters keep their original UTF-8 bytes in both directions.
        cases = pa.table(q.select(s.lower(), s.upper()).collect())
        assert cases[0].to_pylist()[2] == " Éa雪\0😀 "
        assert cases[1].to_pylist()[2] == " ÉA雪\0😀 "
        # Both views must survive evaluating the sibling expression.
        label = s.lower().trim().concat(t.upper().substr(1, 2))
        assert pa.table(q.select(label).collect())[0].to_pylist() == [
            None, None, "Éa雪\0😀AB", "e\u0301", "\ta\n\r", "bé", "X"]
        # The filtered row numbers are sparse, including a row with a null suffix.
        picked = q.filter(s.byte_length() < 5).select(label)
        assert pa.table(picked.collect())[0].to_pylist() == [None, "e\u0301", "\ta\n\r"]


@pytest.mark.parametrize("days_type", [pa.int32(), pa.int64()])
def test_date_expressions_against_duckdb(days_type):
    batch = pa.record_batch({
        "d": [None, date(1969, 12, 31), date(1970, 1, 1), date(2000, 2, 29),
              date(1900, 3, 1), date(2000, 1, 1)],
        "n": pa.array([2, 1, -1, 366, -1, None], days_type),
    })
    d = qe.col("d")
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("dates", batch)
        expected = db.sql("""select month(d), day(d), d + cast(n as integer),
                             datediff('day', date '1970-01-01', d) from dates""").fetchall()
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(batch)
        out = pa.table(q.select(d.month(), d.day(), d.date_add_days(qe.col("n")),
                                d.date_diff_days(date(1970, 1, 1))).collect())
        assert out.schema.types == [pa.int64(), pa.int64(), pa.date32(), pa.int64()]
        assert list(zip(*(col.to_pylist() for col in out.columns))) == expected


def test_full_range_date_arithmetic():
    lo, hi = -(2**31), 2**31 - 1
    batch = pa.record_batch({"d": pa.array([lo, hi, None], pa.date32()),
                             "e": pa.array([hi, lo, hi], pa.date32()),
                             "n": [hi - lo, lo - hi, 2**63 - 1]})
    d, e = qe.col("d"), qe.col("e")
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(batch)
        out = pa.table(q.select(d.date_add_days(qe.col("n")), d.date_diff_days(e)).collect())
        assert out[0].cast(pa.int32()).to_pylist() == [hi, lo, None]
        assert out[1].to_pylist() == [lo - hi, hi - lo, None]
        for delta in (-1, 1, -(2**63), 2**63 - 1):
            with pytest.raises(ValueError, match="overflow"):
                q.select(d.date_add_days(delta)).collect()
        ok = qe.if_else(d < e, d.date_add_days(1), d)
        assert pa.table(q.select(ok).collect())[0].cast(pa.int32()).to_pylist() == [lo + 1, hi, None]
        # A null operand suppresses an overflow in the other operand, on either side.
        single = session.from_arrow(pa.record_batch({
            "d": pa.array([hi], pa.date32()), "missing": pa.array([None], pa.date32())}))
        overflow = d.date_add_days(1)
        missing = qe.col("missing")
        suppressed = single.select(overflow.date_diff_days(missing), missing.date_diff_days(overflow))
        assert [col.to_pylist() for col in pa.table(suppressed.collect()).columns] == [[None], [None]]

        for expr in (d.lower(), d.date_add_days(e), d.date_diff_days(1), qe.lit("s").month(),
                     qe.lit("s").concat(d)):
            with pytest.raises(TypeError):
                q.select(expr)


def test_transformed_string_scratch_obeys_query_budget():
    batch = pa.record_batch({"s": ["x" * (256 * 1024)]})
    s = qe.col("s")
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        # Only an integer reaches the output. The concatenated bytes are scratch.
        q = session.from_arrow(batch).select(s.concat(s).byte_length())
        with pytest.raises(qe.ResourceLimitError):
            q.collect(memory_limit="384 KiB")
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0
        assert pa.table(q.collect())[0].to_pylist() == [512 * 1024]
