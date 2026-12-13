"""Literal replacements and delimited fields on sliced Arrow strings."""

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
def test_replace_selected_strings(dtype):
    prefix = "雪" + "x" * 60
    values = [None, "", "😀", "abababa", prefix + "abac", prefix + "abaaba", "a\0b"]
    batch = pa.record_batch({
        "s": pa.array([None, "skip", *values, "skip"], dtype).slice(2),
        "i": range(len(values) + 1),
    })
    s = qe.col("s")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch).filter(qe.col("i") < len(values))
        out = pa.table(query.select(
            s.replace("aba", "😀"), s.replace("aba", ""), s.replace("", "!"), s.replace("\0", "é"),
        ).collect())
        assert out.schema.types == [dtype] * 4
        assert out[0].to_pylist() == [None, "", "😀", "😀b😀", prefix + "😀c", prefix + "😀😀", "a\0b"]
        assert out[1].to_pylist() == [None, "", "😀", "b", prefix + "c", prefix, "a\0b"]
        assert out[2].to_pylist() == values
        assert out[3].to_pylist() == [*values[:-1], "aéb"]
        assert query.filter(qe.col("i") < 0).select(s.replace("x", "y")).collect().num_rows == 0
        assert runtime.stats()["working_live_bytes"] == 0


def test_unchanged_replacement_survives_sibling_scratch_reuse():
    # The second upper() can reuse the first upper()'s storage.
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"a": ["abc", "é/", "", None], "b": ["xyz", "xx", "hi", "q"]}))
        result = session.sql("""
            SELECT replace(upper(a), '/', '…') || upper(b),
                   replace(upper(a), '', '-') || upper(b)
            FROM t
        """).collect()
        out = pa.table(result)
        assert out[0].to_pylist() == ["ABCXYZ", "é…XX", "HI", None]
        assert out[1].to_pylist() == ["ABCXYZ", "é/XX", "HI", None]
        assert runtime.stats()["working_live_bytes"] == 0


def test_replace_single_match_and_literal_input():
    s = qe.col("s")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"s": ["😀", "hi😀", "😀hi", "x😀y", "abc"]}))
        out = pa.table(query.select(
            s.replace("😀", ""), s.replace("😀", "é"), qe.lit("abc").replace("missing", "x").concat(s),
        ).collect())
        assert out[0].to_pylist() == ["", "hi", "hi", "xy", "abc"]
        assert out[1].to_pylist() == ["é", "hié", "éhi", "xéy", "abc"]
        assert out[2].to_pylist() == ["abc😀", "abchi😀", "abc😀hi", "abcx😀y", "abcabc"]
        assert runtime.stats()["working_live_bytes"] == 0


def test_replace_preserves_checked_child_errors():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"n": [7, None, 2**40]}))
        expr = "replace(cast(cast(n as integer) as varchar), '9', 'x')"
        out = pa.table(session.sql(f"SELECT CASE WHEN n > 9 THEN 'big' ELSE {expr} END FROM t").collect())
        assert out[0].to_pylist() == ["7", None, "big"]
        with pytest.raises(ValueError, match="overflow"):
            session.sql(f"SELECT {expr} FROM t").collect()
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
def test_split_part_counts_from_end(dtype):
    values = ["", "/", "/é//雪/", "abc", "a/b/c", None, "ababa", "foo\0bar"]
    s = qe.col("s")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"s": pa.array(["skip", *values], dtype).slice(1)}))
        out = pa.table(query.select(
            s.split_part("/", -1), s.split_part("/", -2), s.split_part("/", -4),
            s.split_part("/", -(2**63)), s.split_part("aba", -1), s.split_part("\0", -1),
            s.split_part("/", 2),
        ).collect())
        assert out[0].to_pylist() == ["", "", "", "abc", "c", None, "ababa", "foo\0bar"]
        assert out[1].to_pylist() == ["", "", "雪", "", "b", None, "", ""]
        assert out[2].to_pylist() == ["", "", "é", "", "", None, "", ""]
        assert out[3].to_pylist() == ["", "", "", "", "", None, "", ""]
        assert out[4].to_pylist() == [*values[:6], "ba", "foo\0bar"]
        assert out[5].to_pylist() == [*values[:-1], "bar"]
        assert out[6].to_pylist() == ["", "", "é", "", "b", None, "", ""]
        assert runtime.stats()["working_live_bytes"] == 0
