"""Selected and sliced inputs for literal search, membership and conditionals."""
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        yield session


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
def test_literal_positions_and_wildcards(session, dtype):
    # A false candidate precedes the real match, which straddles a block.
    prefix = "雪" + "a" * 123
    values = ["", None, "A%", "a_b", "éa\0b", prefix + "abcabc", "😀abc", "axc" * 48]
    s = qe.col("s")
    table = pa.table({
        "s": pa.array([None, "skip", "", *values], dtype).slice(3),
        "i": range(len(values)),
    })
    q = session.from_arrow(table)
    out = pa.table(q.select(
        s.like("%abc%").alias("contains"),
        s.like("a%").alias("prefix"),
        s.like("%abc").alias("suffix"),
        s.like("%abc%%abc%").alias("twice"),
        s.like("_abc").alias("one"),
        s.like("a!_b", escape="!").alias("escaped"),
        s.ilike("a!%", escape="!").alias("fold"),
        s.strpos("abc").alias("pos"),
        s.strpos("").alias("empty"),
    ).collect())
    assert out.to_pydict() == {
        "contains": [False, None, False, False, False, True, True, False],
        "prefix": [False, None, False, True, False, False, False, True],
        "suffix": [False, None, False, False, False, True, True, False],
        "twice": [False, None, False, False, False, True, False, False],
        "one": [False, None, False, False, False, False, True, False],
        "escaped": [False, None, False, True, False, False, False, False],
        "fold": [False, None, True, False, False, False, False, False],
        "pos": [0, None, 0, 0, 0, 125, 2, 0],
        "empty": [1, None, 1, 1, 1, 1, 1, 1],
    }
    selected = session.from_arrow(table).filter((qe.col("i") > 0) & (qe.col("i") < 6))
    assert pa.table(selected.select(s.strpos("a\0b")).collect())[0].to_pylist() == [None, 0, 0, 2, 0]
    assert session.from_arrow(table).filter(qe.col("i") < 0).select(s.strpos("a")).collect().num_rows == 0


def test_substring_boundaries_and_ascii_case(session):
    values = ["", None, "abcdefg雪hiJklmnoP", "é" * 9 + "tail", "ABCDEFGH😀i", "a\0BcΔ"]
    s = qe.col("s")
    q = session.from_arrow(pa.table({"s": ["skip", *values]}).slice(1))
    out = pa.table(q.select(s.substr(9, 8), s.substr(0, 9), s.lower(), s.upper()).collect())
    assert out[0].to_pylist() == ["", None, "hiJklmno", "étail", "😀i", ""]
    assert out[1].to_pylist() == ["", None, "abcdefg雪", "é" * 8, "ABCDEFGH", "a\0BcΔ"]
    assert out[2].to_pylist() == ["", None, "abcdefg雪hijklmnop", "é" * 9 + "tail", "abcdefgh😀i", "a\0bcΔ"]
    assert out[3].to_pylist() == ["", None, "ABCDEFG雪HIJKLMNOP", "é" * 9 + "TAIL", "ABCDEFGH😀I", "A\0BCΔ"]


def test_ascii_case_across_blocks(session):
    text = "@AZ[az`{ÿ😀" * 3 + "aZ"
    s = qe.col("s")
    q = session.from_arrow(pa.table({"s": [None, text, text[1:]]}).slice(1))
    out = pa.table(q.select(s.lower(), s.upper()).collect())
    lower = "@az[az`{ÿ😀" * 3 + "az"
    upper = "@AZ[AZ`{ÿ😀" * 3 + "AZ"
    assert out[0].to_pylist() == [lower, lower[1:]]
    assert out[1].to_pylist() == [upper, upper[1:]]


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string(), pa.binary()])
def test_short_membership_in_selected_rows(session, dtype):
    values = ["", "a", "a\0", None, "ab", "é", "abc", "ac", "xy", "a\0b"]
    keys = ["ab", "a\0", "zz", "é", "cd", "ef", "ab", "xy"]
    if dtype == pa.binary():
        values = [v.encode() if v is not None else None for v in values]
        keys = [v.encode() for v in keys]
    s = qe.col("s")
    table = pa.table({
        "s": pa.array([None, *values], dtype).slice(1),
        "i": range(len(values)),
    })
    q = session.from_arrow(table)
    out = pa.table(q.select(s.is_in(keys).alias("hit"), s.is_in([*keys, None]).alias("tri")).collect())
    assert out[0].to_pylist() == [False, False, True, None, True, True, False, False, True, False]
    assert out[1].to_pylist() == [None, None, True, None, True, True, None, None, True, None]
    selected = session.from_arrow(table).filter(qe.col("i") > 2).select(s.is_in(keys[:4]))
    assert pa.table(selected.collect())[0].to_pylist() == [None, True, True, False, False, False, False]


@pytest.mark.parametrize("dtype,base", [(pa.int64(), -(2**63)), (pa.uint64(), 2**64 - 64)])
def test_membership_range_boundaries(session, dtype, base):
    far = 2**63 - 1 if base < 0 else 0
    x = qe.col("x")
    values = [base, far, base + 1, None, base + 62, base + 63]
    q = session.from_arrow(pa.table({"x": pa.array([0, 0, 0, *values], dtype).slice(3)}))
    out = pa.table(q.select(x.is_in([base, base + 1, base + 63, None]).alias("tight"),
                            x.is_in([base, far]).alias("wide")).collect())
    assert out[0].to_pylist() == [True, None, True, None, None, True]
    assert out[1].to_pylist() == [True, True, False, None, False, False]


def test_membership_distinguishes_zero_prefixes(session):
    values = [b"", b"\0", b"b", b"\0b", b"\0\0b", b"ab", b"abc", b"abcd", None]
    q = session.from_arrow(pa.table({"b": values}))
    out = pa.table(q.select(qe.col("b").is_in([b"", b"\0b", b"abc"])).collect())
    assert out[0].to_pylist() == [True, False, False, True, False, False, True, False, None]


def test_case_membership_and_suppressed_errors(session):
    session.register("t", pa.table({
        "i": [0, 1, 2, 3, 4, 5], "s": ["", "ab", "cd", None, "x", "ab"],
        "n": [0, 2, 2**40, 2**40, 2**40, -8],
    }).slice(1))
    sql = """SELECT CASE WHEN s IN ('ab', 'ef', NULL) THEN CAST(n AS INTEGER) ELSE i END,
                    CASE WHEN i < 3 THEN n ELSE i END,
                    CASE WHEN i IN (1, 4) THEN 2 ELSE 3 END
             FROM t"""
    out = pa.table(session.sql(sql).collect())
    assert out[0].to_pylist() == [2, 2, 3, 4, -8]
    assert out[1].to_pylist() == [2, 2**40, 3, 4, 5]
    assert out[2].to_pylist() == [2, 3, 3, 2, 3]
    with pytest.raises(ValueError, match="overflow"):
        session.sql("SELECT CASE WHEN i = 2 THEN CAST(n AS INTEGER) ELSE 0 END FROM t").collect()


def test_coalesce_borrowed_columns_and_fallback_errors(session):
    session.register("t", pa.table({
        "id": [0, 1, 2, 3, 4], "s": ["", "a", "é", "xyz", "雪"],
        "flag": [False, True, False, True, True],
        "n": pa.array([0, 1, -3, 4, 2], pa.int32()),
        "d": pa.array([0, 1, 2, 3, 4], pa.decimal128(8, 2)),
        "bad": [0, 0, 2**40, 0, 2**40],
    }).slice(1))
    out = pa.table(session.sql("""
        SELECT coalesce(n, CAST(bad AS INTEGER)) + 1,
               upper(coalesce(s, 'unknown')), NOT coalesce(flag, true),
               coalesce(d, d) + d
        FROM t WHERE id IN (2, 4)
    """).collect())
    assert out[0].to_pylist() == [-2, 3]
    assert out[1].to_pylist() == ["é", "雪"]
    assert out[2].to_pylist() == [True, False]
    assert out[3].to_pylist() == [Decimal(4), Decimal(8)]
    with pytest.raises(ValueError, match="overflow"):
        session.sql("SELECT coalesce(nullif(n, -3), CAST(bad AS INTEGER)) FROM t").collect()


@pytest.mark.parametrize("matches", [[3, 17, 63, 64, 68], [*range(16), 35, 47, 65, 67, 68]])
def test_masked_sum_projection_across_words(session, matches):
    # Whole empty nibbles between hits, a partial last word and a sliced input.
    # The sum of row 20 does not fit, which counts only if the filter keeps the row.
    values = [2**63 - 1 if i == 20 else i for i in range(69)]
    schema = pa.schema([pa.field(k, pa.int64(), nullable=False) for k in ("p", "a", "b")])
    table = pa.table([[0, *(int(i in matches) for i in range(69))],
                      [0, *values], [0, *([1] * 69)]], schema=schema).slice(1)
    q = session.from_arrow(table).filter(qe.col("p") == 1)
    out = pa.table(q.select(qe.col("a") + qe.col("b")).collect())
    assert out[0].to_pylist() == [i + 1 for i in matches]
    with pytest.raises(ValueError, match=r"integer overflow: a result of \+ does not fit into int64"):
        session.from_arrow(table).filter(qe.col("p") < 1).select(qe.col("a") + qe.col("b")).collect()


def test_decimal_literal_alignment(session):
    values = pa.array([0, Decimal("-1.23"), None, Decimal("999.99")], pa.decimal128(5, 2)).slice(1)
    x = qe.col("x")
    q = session.from_arrow(pa.table({"x": values}))
    out = pa.table(q.select(x + Decimal("0.1"), qe.lit(Decimal("3")) - x, x - Decimal("0.1")).collect())
    assert out.schema.types == [pa.decimal128(6, 2)] * 3
    assert out[0].to_pylist() == [Decimal("-1.13"), None, Decimal("1000.09")]
    assert out[1].to_pylist() == [Decimal("4.23"), None, Decimal("-996.99")]
    assert out[2].to_pylist() == [Decimal("-1.33"), None, Decimal("999.89")]

    # Rescaling the literal alone needs 39 digits. The difference fits.
    q = session.from_arrow(pa.table({"x": pa.array([Decimal("9e36")], pa.decimal128(38, 1))}))
    assert pa.table(q.select(qe.lit(Decimal("1.8e37")) - x).collect())[0].to_pylist() == [Decimal("9e36")]


def test_decimal_group_product_overflow_and_cancellation(session):
    limit = Decimal("9" * 38)
    amounts = pa.array([0, 2, -1, 3, 0, limit, limit.copy_negate(), 4, 2, 1], pa.decimal128(38, 0)).slice(1)
    session.register("t", pa.table({"a": amounts, "k": [0] * len(amounts)}))
    out = pa.table(session.sql("SELECT sum(a * 1) FROM t GROUP BY k").collect())
    assert out[0].to_pylist() == [Decimal(11)]
    with pytest.raises(ValueError, match="overflow"):
        session.sql("SELECT sum(a * 2) FROM t GROUP BY k").collect()
