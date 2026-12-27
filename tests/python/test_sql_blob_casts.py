"""Casts between text and bytes: SQL writes a BLOB as DuckDB does, Python expressions take the bytes as they are."""
import random

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

BYTES = [b"abc", b"", None, b"\x00\xff\n", b"a\\'\"~ \x7f", "ä".encode()]
WORDS = ["abc", "", None, r"\xAA", r"a\x41\x5cb", "a b'\"~", "ä€", r"\x4", r"\q", r"\X41", "a\\", r"\xG0"]
B = pa.table({"i": range(len(BYTES)), "b": pa.array(BYTES, pa.binary()), "large": pa.array(BYTES, pa.large_binary())})
T = pa.table({"i": range(len(WORDS)), "s": pa.array(WORDS), "large": pa.array(WORDS, pa.large_string())})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("b", B)
        opened.register("t", T)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("b", B)
        con.register("t", T)
        yield con


def rows(result):
    return [tuple(row.values()) for row in pa.table(result).to_pylist()]


def expect_duckdb(session, duck, sql):
    ours = rows(session.sql(sql).collect())
    assert ours == rows(duck.sql(sql).to_arrow_table())
    return ours


def test_sql_encode_and_decode_keep_the_offset_width(session):
    got = pa.table(session.sql("SELECT encode(s) AS a, encode(large) AS b, decode(encode(s)) AS c, decode(encode(large)) AS d FROM t").collect())
    assert got.schema.types == [pa.binary(), pa.large_binary(), pa.string(), pa.large_string()]


def test_sql_random_bytes_survive_text(session, duck):
    source = random.Random(20261223)
    values = [None if source.random() < 0.1 else source.randbytes(source.choice([0, 1, 7, 12, 13, 40])) for _ in range(5000)]
    table = pa.table({"i": range(len(values)), "x": pa.array(values, pa.binary())})
    session.register("bytes", table)
    duck.register("bytes", table)
    sql = "SELECT CAST(x AS VARCHAR), CAST(CAST(x AS VARCHAR) AS BLOB) FROM bytes WHERE i % 3 <> 1 ORDER BY i"
    assert [row[1] for row in expect_duckdb(session, duck, sql)] == [x for i, x in enumerate(values) if i % 3 != 1]


def test_python_casts_take_the_bytes_as_they_are(session, subtests):
    for binary in [qe.Type.binary(), qe.Type.large_binary()]:
        for text in [qe.Type.utf8, qe.Type.large_utf8()]:
            with subtests.test(binary=str(binary), text=str(text)):
                for name in ("s", "large"):
                    got = pa.table(session.sql("SELECT * FROM t").select(
                        qe.col(name).cast(binary).alias("b"), qe.col(name).cast(binary).cast(text).alias("s"),
                        qe.col(name).try_cast(binary).alias("tried")).collect())
                    want = [None if word is None else word.encode() for word in WORDS]
                    assert got.to_pydict() == {"b": want, "s": WORDS, "tried": want}
                for name in ("b", "large"):
                    query = session.sql("SELECT * FROM b")
                    got = pa.table(query.select(qe.col(name).try_cast(text).alias("s")).collect())["s"]
                    assert got.to_pylist() == ["abc", "", None, None, "a\\'\"~ \x7f", "ä"]
                    with pytest.raises(ValueError, match="not valid UTF-8"):
                        query.select(qe.col(name).cast(text)).collect()
                    assert len(pa.table(query.filter(qe.col("i") != 3).select(qe.col(name).cast(text)).collect())) == 5


def test_python_cast_of_a_number_to_bytes_is_an_error(session):
    with pytest.raises(TypeError, match="cannot cast int64 to binary"):
        session.sql("SELECT * FROM b").select(qe.col("i").cast(qe.Type.binary()))


def test_sql_long_text_that_is_no_blob_needs_no_memory_for_one():
    # The last character makes each text invalid. Its size alone would not fit the limit many times.
    words = pa.array([r"\x41" * 50_000 + "ä"] * 60 + [r"\x41" * 50_000] * 60)
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime, query_memory_limit=12 << 20) as small:
        small.register("w", pa.table({"s": words}))
        assert rows(small.sql("SELECT count(*), count(TRY_CAST(s AS BLOB)), min(octet_length(TRY_CAST(s AS BLOB))) FROM w").collect()) == [(120, 60, 50_000)]
