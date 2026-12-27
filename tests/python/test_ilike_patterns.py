# SPDX-License-Identifier: MIT
"""The names of pattern expressions. What they match is in tests/native/text_blocks_test.cc."""
import pyarrow as pa
import quixote as qe
from runtime_factory import make_runtime


def test_ilike_expression_keeps_the_written_pattern():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(pa.table({"s": ["Task", "TA\u017fK", "tack", None]}))
        result = pa.table(source.select(qe.col("s").ilike("TASK%"), qe.col("s").ilike("%Sk").alias("b"),
                                        qe.col("s").ilike("ta!_%", "!").alias("c")).collect())
        assert result.to_pydict() == {"ilike(s, 'TASK%')": [True, True, False, None],
                                      "b": [True, True, False, None], "c": [False, False, False, None]}


def test_a_zero_byte_in_a_pattern_matches_and_can_be_exported():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for name in ("like", "ilike", "starts_with", "ends_with", "contains"):
            source = session.from_arrow(pa.table({"s": ["a\0b", "A\0B", "ab", "a"]}))
            result = pa.table(source.select(getattr(qe.col("s"), name)("a\0b")).collect())
            assert result.to_pydict() == {f"{name}(s, 'a\\0b')": [True, name == "ilike", False, False]}
