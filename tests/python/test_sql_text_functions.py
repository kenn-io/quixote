"""SQL trim characters, string slices, substring positions, hex, md5 and bit_length, checked against DuckDB."""
import hashlib

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "s": pa.array(["hello", "xxhixx", "日本語日", "éaé", "", None, "a,b", " pad ", "x" * 40], pa.string()),
    "c": pa.array(["ho", "x", "日", "é", "a", "x", None, " ", "yx"], pa.string()),
    "i": pa.array([2, -2, 0, 1, 5, 3, 2, None, -40], pa.int64()),
    "n": pa.array([3, 1, -1, 9223372036854775807, 0, 2, 1, 2, -9223372036854775808], pa.int64()),
    "j": pa.array([-1, 0, 1, 127, -128, None, 15, 16, 17], pa.int8()),
    "u": pa.array([0, 1, 18446744073709551615, 255, None, 4096, 7, 8, 9], pa.uint64()),
    "b": pa.array([b"", b"\x00\xff", None, b"abc", b"\xc3", b"a", b"b", b"c", b"d" * 100], pa.binary()),
})


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        session.register("t", T)
        db.register("t", T)
        yield session, db


def answer(engines, sql):
    session, db = engines
    got, want = pa.table(session.sql(sql).collect()), db.sql(sql).to_arrow_table()
    assert got.schema.types == want.schema.types, sql
    assert [list(r.values()) for r in got.to_pylist()] == [list(r.values()) for r in want.to_pylist()], sql
    return [tuple(r.values()) for r in got.to_pylist()]


@pytest.mark.parametrize("expr, first", [
    ("trim(BOTH 'x' FROM s)", "hello"),
    ("trim('x' FROM s)", "hello"),
    ("trim(LEADING 'hx' FROM s)", "ello"),
    ("trim(TRAILING 'lo' FROM s)", "he"),
    ("trim(BOTH FROM s)", "hello"),
    ("trim(LEADING FROM s)", "hello"),
    ("trim(s, 'x')", "hello"),
    ("ltrim(s, 'éx日h')", "ello"),
    ("rtrim(s, 'éx日o')", "hell"),
    ("trim(s, c)", "ell"),
    ("trim(BOTH c FROM s)", "ell"),
    ("ltrim(s, c) || '|' || rtrim(s, c)", "ello|hell"),
    ("trim(s, '')", "hello"),
    ("trim(s, NULL)", None),
    ("trim(upper(s), upper(c))", "ELL"),
    ("ltrim(s, 'b' || c)", "ello"),
])
def test_trim_removes_the_given_characters(engines, expr, first):
    assert answer(engines, f"SELECT {expr} FROM t")[0] == (first,)


def test_btrim_is_trim(engines):
    # DuckDB has no btrim; PostgreSQL does.
    session, _ = engines
    got = pa.table(session.sql("SELECT btrim(s, c), trim(s, c) FROM t").collect())
    assert got[0].to_pylist() == got[1].to_pylist()


@pytest.mark.parametrize("expr, first", [
    ("s[1:2]", "he"), ("s[:2]", "he"), ("s[2:]", "ello"), ("s[:]", "hello"), ("s[-2:]", "lo"), ("s[:-2]", "hell"),
    ("s[-3:-2]", "ll"), ("s[3:2]", ""), ("s[0:2]", "he"), ("s[-100:2]", "he"), ("s[2:100]", "ello"),
    ("s[1]", "h"), ("s[0]", ""), ("s[-1]", "o"), ("s[6]", ""), ("s[-6]", ""), ("s[NULL]", None),
    ("s[NULL:2]", None), ("s[2:NULL]", None),
    ("s[i:n]", "el"), ("s[i]", "e"), ("s[i:]", "ello"), ("s[:n]", "hel"), ("s[i + 1:length(s) - 1]", "ll"),
    ("s[1:3][2]", "e"), ("reverse(s)[1:2]", "ol"), ("(s || c)[-3:]", "oho"), ("s[2::INT:3]", "el"),
    ("s[1:2] || s[-1]", "heo"), ("array_extract(s, 2)", "e"), ("array_slice(s, 2, 3)", "el"),
])
def test_string_subscript_and_slice(engines, expr, first):
    assert answer(engines, f"SELECT {expr} FROM t")[0] == (first,)


def test_every_slice_and_substring_position(engines):
    cells = "s[a:b], s[a], s[a:], s[:b], substring(s, a, b), substring(s, a)"
    sql = (f"SELECT {cells} FROM (VALUES (''), ('a'), ('héllo'), ('日本語xyz')) v(s), "
           "(SELECT CAST(i AS BIGINT) AS a FROM p) x, (SELECT CAST(i AS BIGINT) AS b FROM p) y ORDER BY s, a, b")
    session, db = engines
    positions = pa.table({"i": pa.array(range(-8, 9), pa.int32())})
    session.register("p", positions)
    db.register("p", positions)
    assert len(answer(engines, sql)) == 4 * 17 * 17
    # Constants take another path than columns.
    for a in range(-6, 7):
        for b in (-6, -2, -1, 0, 1, 3, 6):
            answer(engines, f"SELECT substring('héllo', {a}, {b}), substring('héllo', {a}), 'héllo'[{a}:{b}]")


@pytest.mark.parametrize("expr, first", [
    ("substr(s, -2)", "lo"),
    ("substr(s, -2, 1)", "l"),
    ("substr(s, 0, 2)", "h"),
    ("substr(s, i)", "ello"),
    ("substr(s, i, length(c))", "el"),
    ("substr(s, 2, i)", "el"),
    ("substr(s, strpos(s, ',') + 1)", "hello"),
    ("substr(s, 1, strpos(s, ',') - 1)", ""),
    ("substring(s FROM i FOR 2)", "el"),
    ("substr(s, NULL)", None),
    ("substr(s, 1, NULL)", None),
    ("substr(s, 1 + 1, 2 * 1)", "el"),
    ("substr(s, 3, -1)", "e"),
])
def test_substring_positions(engines, expr, first):
    assert answer(engines, f"SELECT {expr} FROM t")[0] == (first,)


@pytest.mark.parametrize("expr", [
    "bit_length(s)", "strlen(s)", "hex(s)", "to_hex(s)", "hex(b)", "hex(i)", "hex(n)", "hex(j)", "to_hex(j)", "hex(u)",
    "md5(s)", "md5(b)", "hex(NULL)", "md5(NULL)", "bit_length(NULL)", "lower(hex(lower(s)))", "md5(s || c)",
    "hex(255)", "to_hex(-1)", "md5('')", "hex('')", "hex(0)", "bit_length('é')",
])
def test_bytes_of_a_string(engines, expr):
    answer(engines, f"SELECT {expr} FROM t")


@pytest.mark.parametrize("function", ["hex", "to_hex", "md5", "bit_length"])
def test_a_null_without_a_type_keeps_its_condition(engines, function):
    session, _ = engines
    for null in ("CASE WHEN i > 1 THEN NULL END", "CASE i WHEN 2 THEN NULL ELSE NULL END", "coalesce(NULL, NULL)",
                 "nullif(NULL, NULL)", "CASE WHEN 10 / i > 2 THEN NULL END"):
        assert set(answer(engines, f"SELECT {function}({null}) FROM t WHERE i <> 0")) == {(None,)}, null
    # DuckDB gives NULL for a division by zero. Quixote raises an error, in the condition too.
    for null in ("CASE WHEN 1 % 0 = 1 THEN NULL END", "CASE WHEN 10 % i = 1 THEN NULL END",
                 "CASE 10 % i WHEN 1 THEN NULL ELSE NULL END"):
        for outer in (function, "upper"):  # as in any other function
            with pytest.raises(ValueError, match="division by zero"):
                session.sql(f"SELECT {outer}({null}) FROM t").collect()


def test_md5_of_every_block_length(engines):
    # Padding changes at 55, 56 and 64 bytes.
    texts = ["é" * (n // 2) + "z" * (n % 2) for n in range(200)] + ["q" * 100_000]
    session, _ = engines
    session.register("m", pa.table({"s": texts}))
    got = pa.table(session.sql("SELECT md5(s) FROM m").collect())[0].to_pylist()
    assert got == [hashlib.md5(text.encode()).hexdigest() for text in texts]


def test_large_strings_stay_large(engines):
    session, _ = engines
    session.register("large", pa.table({"s": pa.array(["xhellox", None], pa.large_string())}))
    got = pa.table(session.sql("SELECT trim(s, 'x') a, substr(s, 2, 3) b, substr(s, -2) c, s[2:3] d, s[1] e, hex(s) f FROM large").collect())
    assert set(got.schema.types) == {pa.large_string()}
    assert got.to_pylist()[0] == {"a": "hello", "b": "hel", "c": "ox", "d": "he", "e": "x", "f": "7868656C6C6F78"}


def test_subscript_of_null(engines):
    answer(engines, "SELECT NULL[1], array_extract(NULL, 1)")
    assert pa.table(engines[0].sql("SELECT NULL[1:2] AS x").collect()).to_pylist() == [{"x": None}]


def test_functions_filter_and_group(engines):
    answer(engines, "SELECT s[1] AS first, count(*) FROM t WHERE trim(s, 'x') <> '' GROUP BY s[1] ORDER BY 1")
    answer(engines, "SELECT s FROM t WHERE substr(s, i) LIKE '%l%' ORDER BY hex(s)")


def test_parameters_in_text_functions():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T.select(["s"]), mode="create")
        for sql, params, want in [
            ("SELECT trim(s, ?) FROM t LIMIT 1", ("ho",), "ell"),
            ("SELECT trim(BOTH ? FROM s) FROM t LIMIT 1", ("ho",), "ell"),
            ("SELECT substr(s, ?, ?) FROM t LIMIT 1", (-4, 2), "el"),
            ("SELECT s[?:?] FROM t LIMIT 1", (2, -2), "ell"),
            ("SELECT s[?] FROM t LIMIT 1", (-1,), "o"),
            ("SELECT md5(?)", ("abc",), "900150983cd24fb0d6963f7d28e17f72"),
            ("SELECT md5(CASE WHEN TRUE THEN ? END)", ("abc",), "900150983cd24fb0d6963f7d28e17f72"),
            ("SELECT hex(coalesce(?, NULL))", ("abc",), "616263"),
        ]:
            cur.execute(sql, params)
            assert cur.fetchone() == (want,), sql
        # A NULL without a type, also inside of an expression that has no type of its own.
        for function in ("hex", "to_hex", "md5", "bit_length"):
            for null in ("?", "CASE WHEN TRUE THEN ? END", "CASE 1 WHEN 1 THEN ? ELSE NULL END", "coalesce(?, NULL)",
                         "greatest(?, NULL)", "nullif(?, NULL)", "if(TRUE, ?, NULL)"):
                assert cur.adbc_prepare(f"SELECT {function}({null})").types == [pa.string()], (function, null)
                cur.execute(f"SELECT {function}({null})", (None,))
                assert cur.fetchone() == (None,), (function, null)
        for sql in ("SELECT coalesce($1, NULL), md5($1)", "SELECT md5($1), coalesce($1, NULL)"):
            assert cur.adbc_prepare(sql).types == [pa.string()], sql
        # hex takes several types, so the other use of the parameter decides.
        for sql, kind in (("SELECT hex($1), $1 + 1", pa.int64()), ("SELECT md5($1), $1 = X'00'", pa.binary()),
                          ("SELECT hex($1)", pa.string()), ("SELECT $1[1]", pa.string()),
                          ("SELECT hex(CASE WHEN TRUE THEN $1 END), $1 + 1", pa.int64())):
            assert cur.adbc_prepare(sql).types == [kind], sql


@pytest.mark.parametrize("sql, error", [
    ("SELECT hex(1.5)", TypeError),
    ("SELECT hex(true)", TypeError),
    ("SELECT hex(DATE '2024-01-01')", TypeError),
    ("SELECT md5(5)", TypeError),
    ("SELECT b[1:2] FROM t", TypeError),
    ("SELECT trim(b, 'a') FROM t", TypeError),
    ("SELECT substr(b, 1) FROM t", TypeError),
    ("SELECT bit_length(5)", TypeError),
    ("SELECT s['a':'b'] FROM t", TypeError),
    ("SELECT substr(s, 1.5) FROM t", TypeError),
    ("SELECT i[1:2] FROM t", TypeError),
    ("SELECT i[1] FROM t", TypeError),
    ("SELECT s[1:2:1] FROM t", ValueError),
    ("SELECT s[] FROM t", ValueError),
    ("SELECT trim(s, 'a', 'b') FROM t", ValueError),
    ("SELECT trim('a' FROM s, 'b') FROM t", ValueError),
    ("SELECT trim(BOTH) FROM t", ValueError),
    ("SELECT md5(s, s) FROM t", ValueError),
])
def test_text_function_errors(engines, sql, error):
    with pytest.raises(error):
        engines[0].sql(sql).collect()
