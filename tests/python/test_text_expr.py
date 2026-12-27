"""Expr.trim with characters, slice, substr positions, hex and md5."""
import hashlib

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

S = ["hello", "xxhixx", "日本語日", "éaé", "", None]
s, c, i, n = (qe.col(name) for name in "scin")


@pytest.fixture
def session():
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as opened:
        yield opened


def table(text=pa.string()):
    return pa.table({
        "s": pa.array(S, text),
        "c": pa.array(["ho", "x", "日", "é", "a", "x"], text),
        "i": pa.array([2, -2, 0, 1, 5, 3], pa.int32()),
        "n": pa.array([3, 1, 2, None, 0, 2], pa.uint8()),
    })


def test_views_of_the_input(session, subtests):
    for text in [pa.string(), pa.large_string()]:
        with subtests.test(text=str(text)):
            out = pa.table(session.from_arrow(table(text)).select(
                s.trim("x").alias("both"), s.ltrim(c).alias("left"), s.rtrim(qe.lit("x")).alias("right"),
                s.slice(2, -2).alias("inner"), s.slice(-2).alias("tail"), s.slice(i, i).alias("one"),
                s.substr(-2, 1).alias("near_end"), s.substr(i, 2).alias("from_i"), s.substr(2).alias("rest"),
            ).collect())
            assert set(out.schema.types) == {text}
            assert out.to_pydict() == {
                "both": ["hello", "hi", "日本語日", "éaé", "", None],
                "left": ["ello", "hixx", "本語日", "aé", "", None],
                "right": ["hello", "xxhi", "日本語日", "éaé", "", None],
                "inner": ["ell", "xhix", "本語", "a", "", None],
                "tail": ["lo", "xx", "語日", "aé", "", None],
                "one": ["e", "x", "", "é", "", None],
                "near_end": ["l", "x", "語", "a", "", None],
                "from_i": ["el", "xx", "日", "éa", "", None],
                "rest": ["ello", "xhixx", "本語日", "aé", "", None],
            }


def test_null_and_unsigned_bounds(session):
    out = pa.table(session.from_arrow(table()).select(s.slice(1, n).alias("x"), s.substr(1, n).alias("y")).collect())
    assert out["x"].to_pylist() == out["y"].to_pylist() == ["hel", "x", "日本", None, "", None]


def test_extreme_positions(session):
    low, high = -(2**63), 2**63 - 1
    out = pa.table(session.from_arrow(pa.table({"s": ["héllo"], "low": [low], "high": [high]})).select(
        s.slice(low, high).alias("all"), s.slice(high, high).alias("none"), s.slice(qe.col("low"), 2).alias("two"),
        s.substr(low).alias("whole"), s.substr(qe.col("low")).alias("from_low"), s.substr(low, high).alias("before"), s.substr(2, high).alias("rest"),
        s.substr(qe.col("high"), qe.col("low")).alias("back"), s.substr(qe.lit(2), qe.col("low")).alias("first"),
    ).collect()).to_pylist()
    assert out == [{"all": "héllo", "none": "", "two": "hé", "whole": "héllo", "from_low": "héllo", "before": "héll", "rest": "éllo", "back": "héllo", "first": "h"}]


def test_hex_and_md5(session):
    data = [b"", b"\x00\xff", None, "é".encode()]
    batch = pa.table({
        "b": pa.array(data, pa.binary()), "l": pa.array(data, pa.large_binary()),
        "i": pa.array([0, -1, None, 255], pa.int32()), "u": pa.array([2**64 - 1, 1, None, 16], pa.uint64()),
    })
    out = pa.table(session.from_arrow(batch).select(
        qe.col("b").hex().alias("b"), qe.col("l").hex().alias("l"), qe.col("i").hex().alias("i"),
        qe.col("u").hex().alias("u"), qe.col("b").md5().alias("bm"), qe.col("l").md5().alias("lm"),
    ).collect())
    digests = [None if x is None else hashlib.md5(x).hexdigest() for x in data]
    assert out.to_pydict() == {
        "b": ["", "00FF", None, "C3A9"], "l": ["", "00FF", None, "C3A9"],
        "i": ["0", "F" * 16, None, "FF"], "u": ["F" * 16, "1", None, "10"], "bm": digests, "lm": digests,
    }
    assert out.schema.field("l").type == pa.large_string()


def test_built_text_is_copied_out_of_reused_buffers(session):
    rows = 20_000
    batch = pa.table({"s": [f"xx{k}é{k % 7}xx" for k in range(rows)]})
    out = pa.table(session.from_arrow(batch).select(
        s.concat("x").trim("x").slice(-3).upper().alias("a"), s.trim("x").md5().hex().slice(1, 4).alias("b"),
        # A view of built text stays readable while a sibling builds its own.
        s.concat("x").trim("x").concat(s.upper()).alias("c"), s.md5().slice(1, 8).concat(s.trim("x").hex()).alias("d"),
        s.concat("!").slice(3, 5).concat(s.concat("?").substr(-2)).alias("e"),
    ).collect())
    whole = batch["s"].to_pylist()
    assert out["c"].to_pylist() == [v.strip("x") + v.replace("x", "X") for v in whole]
    assert out["d"].to_pylist() == [hashlib.md5(v.encode()).hexdigest()[:8] + v.strip("x").encode().hex().upper() for v in whole]
    assert out["e"].to_pylist() == [(v + "!")[2:5] + (v + "?")[-2:] for v in whole]
    assert out["a"].to_pylist() == [f"xx{k}é{k % 7}"[-3:] for k in range(rows)]
    assert out["b"].to_pylist() == [
        hashlib.md5(f"{k}é{k % 7}".encode()).hexdigest().encode().hex().upper()[:4] for k in range(rows)]


def test_text_expression_errors(session, subtests):
    for build, error in [
        (lambda: qe.col("i").trim("x"), TypeError),
        (lambda: s.trim(qe.col("i")), TypeError),
        (lambda: s.slice(s, 2), TypeError),
        (lambda: s.substr(1.5), TypeError),
        (lambda: qe.col("d").hex(), TypeError),
        (lambda: qe.col("i").md5(), TypeError),
        (lambda: s.substr(1, -1), ValueError),
    ]:
        with subtests.test(build=str(build), error=str(error)):
            batch = table().append_column("d", pa.array([1.5] * len(S)))
            with pytest.raises(error):
                session.from_arrow(batch).select(build().alias("x")).collect()
