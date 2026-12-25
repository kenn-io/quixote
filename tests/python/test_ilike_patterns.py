# SPDX-License-Identifier: MIT
import os
import random
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

# U+017F matches s, and U+212A matches k. No other character outside ASCII matches an ASCII letter.
LETTERS = ["s", "S", "k", "K", "\u017f", "\u212a", "a", "A", "@", "`", "[", "{", " ", "é", "É", "я", "😀", "\n"]
PATTERNS = ["%S%", "%k%", "%a%", "%sK%", "%AsK%", "%@%", "%[%", "%s%K%", "%a%%a%s%", "sk%", "%KS", "ask", "%s_%", "_k%",
            "%a%k", "s%a", "%_K_%", "a_%s%", "%", "", "_", "%%"]


def expected(values, pattern):
    regex = re.compile("".join({"%": ".*", "_": "."}.get(c, re.escape(c)) for c in pattern), re.IGNORECASE | re.DOTALL)
    return [None if v is None else regex.fullmatch(v) is not None for v in values]


@pytest.fixture(scope="module")
def values():
    rng = random.Random(7)
    alphabets = [LETTERS, [c for c in LETTERS if c.isascii()], ["s", "k", "\u017f", "\u212a"]]
    # Neighbours of one kind, so that some blocks of values are ASCII and others are not.
    result = ["".join(rng.choices(alphabets[i // 150 % 3], k=rng.choice([0, 1, 2, 3, 5, 15, 16, 17, 31, 33, 64, 90])))
              for i in range(900)]
    result[300:600:7] = [None] * len(result[300:600:7])
    return result


def check(session, table, values):
    for pattern in PATTERNS:
        answers = expected(values, pattern)
        got = pa.table(session.sql(f"SELECT s ILIKE '{pattern}' AS a, s NOT ILIKE '{pattern}' AS b FROM {table} ORDER BY id").collect())
        assert got["a"].to_pylist() == answers, pattern
        assert got["b"].to_pylist() == [None if a is None else not a for a in answers], pattern
        for negate, wanted in (("", True), ("NOT ", False)):
            got = pa.table(session.sql(f"SELECT id, s FROM {table} WHERE s {negate}ILIKE '{pattern}' ORDER BY id").collect())
            rows = [i for i, a in enumerate(answers) if a is wanted]
            assert got["id"].to_pylist() == rows, (negate, pattern)
            assert got["s"].to_pylist() == [values[i] for i in rows], (negate, pattern)
            count = f"SELECT count(*) AS n FROM {table} WHERE s {negate}ILIKE '{pattern}'"
            assert pa.table(session.sql(count).collect())["n"].to_pylist() == [len(rows)], (negate, pattern)


@pytest.mark.parametrize("kind", [pa.string(), pa.large_string(), pa.dictionary(pa.int32(), pa.string())], ids=str)
def test_ilike_in_memory(values, kind):
    table = pa.table({"id": range(len(values)), "s": pa.array(values, pa.string()).cast(kind)})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        check(session, "t", values)


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("nullable", [True, False])
@pytest.mark.parametrize("encoding", ["dictionary", "PLAIN", "DELTA_BYTE_ARRAY", "DELTA_LENGTH_BYTE_ARRAY"])
def test_ilike_in_parquet(tmp_path, values, encoding, nullable):
    if not nullable:
        values = [v or "" for v in values]
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("s", pa.string(), nullable=nullable)])
    options = ({"use_dictionary": ["s"]} if encoding == "dictionary"
               else {"use_dictionary": False, "column_encoding": {"s": encoding}})
    path = tmp_path / "values.parquet"
    pq.write_table(pa.table({"id": range(len(values)), "s": values}, schema), path, row_group_size=400,
                   data_page_size=1500, write_batch_size=25, **options)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        check(session, "t", values)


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
