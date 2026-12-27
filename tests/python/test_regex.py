"""What the methods for regular expressions refuse. Their answers are in tests/sql_templates/regexes.py and tests/native/regexes_test.cc."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def test_bind_before_execution():
    s = qe.col("s")
    with make_runtime() as rt, qe.Session(rt) as session:
        q = session.from_arrow(pa.record_batch({"s": pa.array([], pa.string()), "n": pa.array([], pa.int64())}))
        for pattern in ("(", "[", "a{9,1}", r"(a)\1", "(?=a)", "(?<=a)", "x{1000000}",
                        "(" * 1000 + "x" + ")" * 1000, "(?:a{1000}){1000}", r"\p{L}"):
            with pytest.raises(ValueError):
                q.select(s.regexp_like(pattern))
        for index in [-1, 10]:
            with pytest.raises(ValueError):
                q.select(s.regexp_extract("(a)", index))
        for rewrite in [r"\2", r"\x", "\\"]:
            with pytest.raises(ValueError):
                q.select(s.regexp_replace("(a)", rewrite))
        with pytest.raises(TypeError):
            q.filter(qe.col("n").regexp_like(""))
        with pytest.raises(TypeError):
            s.regexp_extract("", True)
        with pytest.raises(TypeError):
            s.regexp_replace("", "", replace_all=1)
        assert pa.table(q.select(s.regexp_extract("x")).collect()).num_rows == 0
