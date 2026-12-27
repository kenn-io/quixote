"""SQL trim characters, string slices, substring positions, hex, md5 and bit_length, checked against DuckDB."""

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


def test_large_strings_stay_large(engines):
    session, _ = engines
    session.register("large", pa.table({"s": pa.array(["xhellox", None], pa.large_string())}))
    got = pa.table(session.sql("SELECT trim(s, 'x') a, substr(s, 2, 3) b, substr(s, -2) c, s[2:3] d, s[1] e, hex(s) f FROM large").collect())
    assert set(got.schema.types) == {pa.large_string()}
    assert got.to_pylist()[0] == {"a": "hello", "b": "hel", "c": "ox", "d": "he", "e": "x", "f": "7868656C6C6F78"}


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
