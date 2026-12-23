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


@pytest.mark.parametrize("sql", [
    r"SELECT CAST('abc' AS BLOB), 'abc'::BYTEA, '\xAA\x5c\x00'::VARBINARY, 'a\x41b'::BINARY, ''::BLOB, NULL::BLOB",
    r"SELECT '\xAA\x41b'::BLOB::VARCHAR, X'27220a7E7f'::VARCHAR, X''::VARCHAR",
    r"SELECT TRY_CAST('ä' AS BLOB), TRY_CAST('\xZZ' AS BLOB), TRY_CAST('a\' AS BLOB), TRY_CAST('\x4' AS BLOB)",
    "SELECT i, TRY_CAST(s AS BLOB), TRY_CAST(large AS BLOB) FROM t ORDER BY i",
    "SELECT i, CAST(b AS VARCHAR), CAST(large AS VARCHAR), b::BLOB FROM b ORDER BY i",
    "SELECT i, CAST(CAST(b AS VARCHAR) AS BLOB) = b, length(b::VARCHAR) FROM b ORDER BY i",
    "SELECT CASE WHEN i < 6 THEN CAST(s AS BLOB) END FROM t ORDER BY i",
    "SELECT s::BLOB AS k, count(*) FROM t WHERE i < 6 GROUP BY k ORDER BY k",
    "SELECT t.i, b.i AS j FROM t JOIN b ON TRY_CAST(t.s AS BLOB) = b.b ORDER BY 1, 2",
    "SELECT min(s::BLOB), max(s::BLOB) FROM t WHERE i < 6",
    "SELECT encode(s), decode(encode(s)), encode(large), octet_length(encode(s)) FROM t ORDER BY i",
    "SELECT decode(b), decode(large) FROM b WHERE i <> 3 ORDER BY i",
    "SELECT encode('ä'), decode('ab'::BLOB), encode(NULL), decode(NULL)",
])
def test_sql_casts_between_text_and_blob(session, duck, sql):
    expect_duckdb(session, duck, sql)


@pytest.mark.parametrize(("condition", "count"), [
    ("b = 'abc'", 1), (r"b = '\x00\xFF\x0A'", 1), ("b IN ('abc', '')", 2), ("b > 'abb'", 2), ("b <> 'abc'::BLOB", 4),
    ("'abc' = b", 1), ("b BETWEEN 'a' AND 'abd'", 2),
])
def test_sql_quoted_literal_beside_a_blob_is_a_blob(session, duck, condition, count):
    assert expect_duckdb(session, duck, f"SELECT count(*) FROM b WHERE {condition}") == [(count,)]


@pytest.mark.parametrize(("sql", "message"), [
    (r"SELECT '\xZZ'::BLOB", r"\\xAA"), ("SELECT 'ä'::BLOB", r"\\xAA"), ("SELECT b FROM b WHERE b = 'ä'", r"\\xAA"),
    ("SELECT CAST(s AS BLOB) FROM t", r"\\xAA"), ("SELECT decode(b) FROM b", "not valid UTF-8"),
    ("SELECT decode(X'ff')", "not valid UTF-8"),
])
def test_sql_text_that_is_no_blob_and_bytes_that_are_no_text(session, duck, sql, message):
    with pytest.raises(ValueError, match=message):
        session.sql(sql).collect()
    with pytest.raises(Exception, match="(?i)invalid|conversion|utf"):
        duck.sql(sql).fetchall()


@pytest.mark.parametrize(("sql", "message"), [
    ("SELECT CAST(i AS BLOB) FROM b", "cannot cast int64 to binary"),
    ("SELECT CAST(b AS BIGINT) FROM b", "cannot cast binary to int64"),
    ("SELECT CAST(TRUE AS BLOB)", "cannot cast bool"),
    ("SELECT CAST(b AS DATE) FROM b", "cannot cast binary to date32"),
    ("SELECT encode(b) FROM b", "encode"), ("SELECT decode(s) FROM t", "decode requires a BLOB"),
    # These would otherwise work on the text \x00\xFF\x0A.
    ("SELECT upper(b) FROM b", "incompatible SQL types"), ("SELECT b LIKE 'a%' FROM b", "incompatible SQL types"),
    ("SELECT count(*) FROM b JOIN t ON b = s", "incompatible SQL types"),
    ("SELECT coalesce(b, s) FROM b JOIN t USING (i)", "incompatible SQL types"),
])
def test_sql_casts_that_need_other_types(session, sql, message):
    with pytest.raises(TypeError, match=message):
        session.sql(sql).collect()


def test_sql_text_goes_into_a_blob_column(session):
    session.execute("CREATE TABLE dst (i BIGINT, x BLOB)")
    session.execute(r"INSERT INTO dst VALUES (0, 'a\x41'), (1, NULL), (2, lower('B'))")
    session.execute("INSERT INTO dst SELECT i + 3, s FROM t WHERE i = 3")
    assert rows(session.sql("SELECT x FROM dst ORDER BY i").collect()) == [(b"aA",), (None,), (b"b",), (b"\xaa",)]
    session.execute("UPDATE dst SET x = 'new' WHERE i = 1")
    assert rows(session.sql("SELECT x FROM dst WHERE i = 1").collect()) == [(b"new",)]
    session.execute("DROP TABLE dst")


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


@pytest.mark.parametrize("text", [qe.Type.utf8, qe.Type.large_utf8()], ids=str)
@pytest.mark.parametrize("binary", [qe.Type.binary(), qe.Type.large_binary()], ids=str)
def test_python_casts_take_the_bytes_as_they_are(session, text, binary):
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
