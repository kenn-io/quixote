"""SQL string function and pattern-matching tests."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def rows(session, sql):
    return pa.table(session.sql(sql).collect()).to_pylist()


def test_string_slice_pad_repeat_reverse_matches_duckdb():
    import duckdb
    table = pa.table({
        "s": pa.array(["hello", "café🎉", "日本語", "", None, "a", "é"], pa.string()),
        "n": pa.array([2, 4, -1, 5, 3, 0, -5], pa.int32()),
        "big": pa.array([0, -2, 10, -100, None, 3, -9223372036854775808], pa.int64()),
        "p": pa.array(["xy", "🎉a", "0", "pq", "z", None, "ab"], pa.string()),
    })
    queries = [
        "SELECT left(s, 0) AS a, left(s, 2) AS b, left(s, 10) AS c, left(s, -1) AS d, left(s, -5) AS e FROM t",
        "SELECT right(s, 0) AS a, right(s, 2) AS b, right(s, 10) AS c, right(s, -1) AS d, right(s, -5) AS e FROM t",
        "SELECT left(s, n) AS l, right(s, n) AS r FROM t",
        "SELECT left(s, big) AS l, right(s, big) AS r FROM t",
        "SELECT lpad(s, 5, 'xy') AS a, lpad(s, 3, 'x') AS b, lpad(s, 0, 'x') AS c, lpad(s, -2, 'x') AS d FROM t",
        "SELECT rpad(s, 5, 'xy') AS a, rpad(s, 3, 'x') AS b, rpad(s, 0, 'x') AS c, rpad(s, -2, 'x') AS d FROM t",
        "SELECT lpad(s, 5, '🎉a') AS a, rpad(s, 5, '🎉a') AS b FROM t",
        "SELECT lpad(s, n, p) AS a, rpad(s, n, p) AS b FROM t",
        "SELECT lpad('hello', 3, '') AS a, lpad('hello', 0, '') AS b, lpad('hello', -1, '') AS c, lpad('', 0, '') AS d",
        "SELECT rpad('hello', 3, '') AS a, rpad('hello', 0, '') AS b, rpad('hello', -1, '') AS c, rpad('', 0, '') AS d",
        "SELECT repeat(s, 0) AS a, repeat(s, 3) AS b, repeat(s, -1) AS c, repeat(s, n) AS d FROM t",
        "SELECT repeat(s, big) AS a FROM t WHERE big <= 3 OR big IS NULL",
        "SELECT reverse(s) AS a FROM t",
        "SELECT left(NULL, 2) AS a, left('abc', NULL) AS b, right(NULL, 2) AS c, right('abc', NULL) AS d",
        "SELECT lpad(NULL, 5, 'x') AS a, lpad('a', NULL, 'x') AS b, lpad('a', 5, NULL) AS c",
        "SELECT rpad(NULL, 5, 'x') AS a, rpad('a', NULL, 'x') AS b, rpad('a', 5, NULL) AS c",
        "SELECT repeat(NULL::VARCHAR, 2) AS a, repeat('a', NULL) AS b, reverse(NULL) AS c",
        "SELECT left(s, 3) AS l, right(s, 2) AS r, reverse(s) AS rev FROM t WHERE s IS NOT NULL ORDER BY rev",
    ]
    empty = pa.table({"s": pa.array([], pa.string()), "n": pa.array([], pa.int32()), "p": pa.array([], pa.string())})
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.register("t", table)
        session.register("t", table)
        db.register("e", empty)
        session.register("e", empty)
        for sql in queries:
            got, want = pa.table(session.sql(sql).collect()), db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql
        for sql in [
            "SELECT left(s, n) AS l, right(s, n) AS r, lpad(s, n, p) AS lp, rpad(s, n, p) AS rp, repeat(s, n) AS rep, reverse(s) AS rev FROM e",
        ]:
            got, want = pa.table(session.sql(sql).collect()), db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql
        # Untyped NULL in repeat(NULL, 2) stays VARCHAR in Quixote (DuckDB resolves it to BLOB).
        assert rows(session, "SELECT repeat(NULL, 2) AS a") == [{"a": None}]
        # Two-argument lpad/rpad default padding to a single space (PostgreSQL convention).
        assert rows(session, "SELECT lpad('hi', 4) AS a, rpad('hi', 4) AS b, lpad('hello', 3) AS c") == [
            {"a": "  hi", "b": "hi  ", "c": "hel"}]
        # Large positive counts clamp to the string length without a 32-bit cap.
        assert rows(session, "SELECT left('café🎉', 9223372036854775807) AS a, right('café🎉', 9223372036854775807) AS b, repeat('', 9223372036854775807) AS c") == [
            {"a": "café🎉", "b": "café🎉", "c": ""}]
        # Empty pad when padding is needed fails, unless masked by CASE.
        assert rows(session, "SELECT CASE WHEN FALSE THEN lpad('hi', 5, '') ELSE 'ok' END AS a, "
                             "CASE WHEN FALSE THEN repeat('a', 9223372036854775807) ELSE 'ok' END AS b") == [
            {"a": "ok", "b": "ok"}]
        # Error propagation and NULL masking on the 3rd (pad) operand.
        assert rows(session, "SELECT lpad(NULL::VARCHAR, 5, repeat('ab', 9223372036854775807)) AS a, "
                             "lpad('a', NULL::BIGINT, repeat('ab', 9223372036854775807)) AS b") == [
            {"a": None, "b": None}]
        with pytest.raises(ValueError):
            session.sql("SELECT lpad('a', 1, repeat('ab', 9223372036854775807))").collect()
        # Sibling expression reuses upper(s)'s scratch slot after lpad truncates.
        assert rows(session, "SELECT lpad(upper(s), 3, 'x') || upper(p) AS r FROM t WHERE s = 'hello'") == [
            {"r": "HELXY"}]
        # LargeUtf8 widening through pad alone in SQL.
        session.register("lp_wide", pa.table({
            "s": pa.array(["hi", None], pa.string()),
            "bp": pa.array(["0", "x"], pa.large_string()),
        }))
        wide_out = pa.table(session.sql("SELECT lpad(s, 4, bp) AS lp, rpad(s, 4, bp) AS rp FROM lp_wide").collect())
        assert wide_out.schema.types == [pa.large_string(), pa.large_string()]
        assert wide_out.to_pydict() == {"lp": ["00hi", None], "rp": ["hi00", None]}
        # reverse() reverses Unicode code points (PostgreSQL convention, not grapheme clusters).
        assert rows(session, "SELECT reverse('e\u0301x') AS r") == [{"r": "x\u0301e"}]
        for bad, pat in [
            ("SELECT lpad('hi', 5, '')", "padding"),
            ("SELECT rpad('hi', 5, '')", "padding"),
            ("SELECT repeat('ab', 9223372036854775807)", "overflow"),
            ("SELECT lpad('a', 9223372036854775807, 'x')", "overflow"),
            ("SELECT rpad('a', 9223372036854775807, 'x')", "overflow"),
        ]:
            with pytest.raises(ValueError, match=pat):
                session.sql(bad).collect()
        for type_err in [
            "SELECT left(123, 2)",
            "SELECT left('abc', 2.5)",
            "SELECT repeat('a', 1.5)",
            "SELECT lpad('a', 3.5, 'x')",
            "SELECT lpad('a', 3, 1)",
            "SELECT reverse(123)",
        ]:
            with pytest.raises((TypeError, ValueError)):
                session.sql(type_err).collect()


def test_strpos_instr_position_matches_duckdb():
    import duckdb
    table = pa.table({
        "s": pa.array(["hello", "café🎉x", "日本語", "", None, "aaa", "ab"], pa.string()),
        "needle": pa.array(["l", "🎉", "語", "", "a", "aa", None], pa.string()),
    })
    empty = pa.table({"s": pa.array([], pa.string()), "needle": pa.array([], pa.string())})
    queries = [
        "SELECT strpos(s, 'l') AS a, instr(s, 'l') AS b, position('l' IN s) AS c FROM t",
        "SELECT strpos(s, needle) AS a, instr(s, needle) AS b, position(needle IN s) AS c FROM t",
        "SELECT strpos(s, '') AS a, position('' IN s) AS b, strpos('', s) AS c, position(s IN '') AS d FROM t",
        "SELECT strpos('café🎉x', 'é') AS a, strpos('café🎉x', '🎉') AS b, strpos('café🎉x', 'x') AS c",
        "SELECT position('a' || 'b' IN 'xxaby') AS a, position('b' IN 'a' || 'b') AS b",
        "SELECT strpos(NULL, 'a') AS a, strpos('a', NULL) AS b, instr(NULL, NULL) AS c, position(NULL IN 'a') AS d, position('a' IN NULL) AS e",
        "SELECT s FROM t WHERE position('é' IN s) > 0",
        "SELECT position FROM (VALUES (1::BIGINT), (2::BIGINT)) v(position) ORDER BY position",
    ]
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.register("t", table)
        session.register("t", table)
        db.register("e", empty)
        session.register("e", empty)
        for sql in queries:
            got, want = pa.table(session.sql(sql).collect()), db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql
        got_e = pa.table(session.sql("SELECT strpos(s, needle) AS a, position(needle IN s) AS b FROM e").collect())
        want_e = db.sql("SELECT strpos(s, needle) AS a, position(needle IN s) AS b FROM e").to_arrow_table()
        assert got_e.schema.types == want_e.schema.types
        assert got_e.to_pylist() == want_e.to_pylist()
        for bad in [
            "SELECT position('a', 'ab')",
            "SELECT position()",
            "SELECT strpos('a')",
            "SELECT strpos('a', 'b', 'c')",
            "SELECT strpos(123, '1')",
            "SELECT strpos('123', 1)",
            "SELECT position(1 IN '123')",
        ]:
            with pytest.raises((ValueError, TypeError)):
                session.sql(bad).collect()
