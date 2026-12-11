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
        "SELECT position((CASE WHEN TRUE THEN 'é' ELSE 'x' END) IN s) AS a, "
        "position(('l') IN s) AS b, position(CAST(1 AS VARCHAR) IN 'x1y') AS c FROM t",
        "SELECT s, position('l' IN s) + 10 AS p FROM t WHERE s IS NOT NULL ORDER BY position('l' IN s), s",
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
        # Mixed Utf8 and LargeUtf8 widths in SQL.
        session.register("mw", pa.table({
            "ls": pa.array(["café🎉x", None], pa.large_string()),
            "ns": pa.array(["café🎉x", "abc"], pa.string()),
            "ln": pa.array(["🎉", "b"], pa.large_string()),
            "nn": pa.array(["🎉", "a"], pa.string()),
        }))
        assert rows(session, "SELECT strpos(ls, nn) AS a, position(ln IN ns) AS b FROM mw") == [
            {"a": 5, "b": 5}, {"a": None, "b": 2}]
        # Error propagation from the needle operand and NULL masking from haystack.
        session.register("bad_n", pa.table({"x": ["not_an_int"]}))
        assert rows(session, "SELECT strpos(NULL, CAST(CAST(x AS INT) AS VARCHAR)) AS a FROM bad_n") == [{"a": None}]
        with pytest.raises(ValueError):
            session.sql("SELECT strpos('abc', CAST(CAST(x AS INT) AS VARCHAR)) FROM bad_n").collect()
        for syntax_err, pat in [
            ("SELECT position('a', 'ab')", "expected"),
            ("SELECT position()", "unexpected"),
            ("SELECT strpos('a')", "requires 2"),
            ("SELECT strpos('a', 'b', 'c')", "requires 2"),
        ]:
            with pytest.raises(ValueError, match=pat):
                session.sql(syntax_err).collect()
        for type_err in [
            "SELECT strpos(123, '1')",
            "SELECT strpos('123', 1)",
            "SELECT position(1 IN '123')",
        ]:
            with pytest.raises(TypeError):
                session.sql(type_err).collect()


def test_strpos_and_position_bound_parameters():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn:
        with conn.cursor() as cur:
            schema = cur.adbc_prepare("SELECT strpos('café🎉x', ?) AS a, position(? IN 'café🎉x') AS b")
            assert [f.type for f in schema] == [pa.string(), pa.string()]
            cur.execute("SELECT strpos('café🎉x', ?) AS a, position(? IN 'café🎉x') AS b, instr(?, ?) AS c",
                        parameters=("🎉", "é", "日本語", "語"))
            assert cur.fetchall() == [(5, 4, 3)]
            with pytest.raises(Exception):
                cur.execute("SELECT strpos('abc', ?)", parameters=(123,))


def test_dynamic_like_ilike_matches_duckdb():
    import duckdb
    table = pa.table({
        "note": pa.array(["north-order", "south_100%", "café🎉!", "ÄK", "a\nb", "", None, "abc"], pa.string()),
        "region": pa.array(["north", "SOUTH", "caf", "ä", "a", "", "x", None], pa.string()),
        "pat": pa.array(["north%", "south!_100!%", "caf_🎉!!", "äk", "a_b", "%", "x%", None], pa.string()),
    })
    empty = pa.table({"note": pa.array([], pa.string()), "pat": pa.array([], pa.string())})
    queries = [
        "SELECT note LIKE region || '%' AS a, note NOT LIKE region || '%' AS b FROM t",
        "SELECT note ILIKE region || '%' AS a, note NOT ILIKE region || '%' AS b FROM t",
        "SELECT note LIKE pat AS a, note ILIKE pat AS b FROM t",
        "SELECT note LIKE pat ESCAPE '!' AS a, note NOT LIKE pat ESCAPE '!' AS b FROM t",
        "SELECT note ILIKE pat ESCAPE '!' AS a, note NOT ILIKE pat ESCAPE '!' AS b FROM t",
        "SELECT note LIKE note AS a, note LIKE pat ESCAPE '' AS b FROM t",
        "SELECT note LIKE NULL AS a, NULL LIKE pat AS b, note ILIKE NULL AS c, note NOT LIKE NULL AS d FROM t",
        "SELECT esc_pct LIKE '%%' ESCAPE '%' AS a, esc_pct LIKE esc_pct ESCAPE '%' AS b FROM (VALUES ('%%'), ('a')) v(esc_pct)",
        "SELECT s LIKE p ESCAPE '_' AS a FROM (VALUES ('_', '__'), ('a', '__'), ('a', 'a')) v(s, p)",
        "SELECT s LIKE p ESCAPE '%' AS a FROM (VALUES ('a', '%a'), ('ba', '%a'), ('a', 'a%%'), ('%', '%%')) v(s, p)",
        # Escaped tokens after % backtracking, multi-byte escaped chars, and unequal byte-width ILIKE (K vs k).
        "SELECT s LIKE p ESCAPE '!' AS a FROM (VALUES ('xa%', '%a!%'), ('aXb_c', '%b!_c'), ('café🎉', 'caf!é!🎉')) v(s, p)",
        "SELECT s ILIKE p AS a FROM (VALUES ('K', 'k'), ('k', 'K'), ('Kx', 'k_')) v(s, p)",
        "SELECT note FROM t WHERE note LIKE region || '%' ORDER BY note",
        "SELECT note LIKE pat AS a, note ILIKE pat AS b FROM e",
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
        # LargeUtf8 columns in SQL with both literal and dynamic LIKE/ILIKE.
        session.register("lt", pa.table({
            "s": pa.array(["café🎉", "ÄK", None], pa.large_string()),
            "p": pa.array(["caf_🎉", "äk", "x%"], pa.large_string()),
        }))
        assert rows(session, "SELECT s LIKE 'caf%' AS a, s ILIKE 'ä%' AS b, s LIKE p AS c, s ILIKE p AS d FROM lt") == [
            {"a": True, "b": False, "c": True, "d": True},
            {"a": False, "b": True, "c": False, "d": True},
            {"a": None, "b": None, "c": None, "d": None},
        ]
        # Incomplete trailing ESCAPE in a dynamic pattern fails (including under NOT) unless masked by NULL or CASE.
        session.register("bad_pat", pa.table({"s": ["abc", None], "p": ["a!", "a!"]}))
        assert rows(session, "SELECT s LIKE p ESCAPE '!' AS r FROM bad_pat WHERE s IS NULL") == [{"r": None}]
        assert rows(session, "SELECT CASE WHEN FALSE THEN s LIKE p ESCAPE '!' ELSE TRUE END AS r FROM bad_pat") == [
            {"r": True}, {"r": True}]
        with pytest.raises(ValueError, match="ESCAPE"):
            session.sql("SELECT s LIKE p ESCAPE '!' FROM bad_pat").collect()
        with pytest.raises(ValueError, match="ESCAPE"):
            session.sql("SELECT s NOT LIKE p ESCAPE '!' FROM bad_pat").collect()
        with pytest.raises(ValueError, match="ESCAPE"):
            session.sql("SELECT s NOT ILIKE p ESCAPE '!' FROM bad_pat").collect()
        with pytest.raises(ValueError, match="ESCAPE"):
            session.sql("SELECT note LIKE pat ESCAPE '!!' FROM t").collect()
        with pytest.raises(ValueError, match="ESCAPE"):
            session.sql("SELECT note LIKE pat ESCAPE 'é' FROM t").collect()


def test_dynamic_like_bound_parameters():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn:
        with conn.cursor() as cur:
            schema = cur.adbc_prepare("SELECT 'café🎉' LIKE ? AS a, 'ÄK' ILIKE ? AS b")
            assert [f.type for f in schema] == [pa.string(), pa.string()]
            cur.execute("SELECT 'café🎉' LIKE ? AS a, 'ÄK' ILIKE ? AS b, 'a%b' LIKE ? ESCAPE '!' AS c",
                        parameters=("caf_🎉", "äk", "a!%b"))
            assert cur.fetchall() == [(True, True, True)]
            cur.execute("SELECT 'abc' LIKE ? AS a", parameters=(None,))
            assert cur.fetchall() == [(None,)]


def test_similar_to_and_regex_operators_match_duckdb():
    import duckdb
    table = pa.table({
        "s": pa.array(["abc", "ABC", "a\nb", "abc\n", "café🎉", "ÄK", "", None, "a", "b"], pa.string()),
    })
    empty = pa.table({"s": pa.array([], pa.string())})
    queries = [
        "SELECT s ~ 'b' AS a, s !~ 'b' AS b, s ~* 'b' AS c, s !~* 'b' AS d FROM t",
        "SELECT s ~ '^a.*c$' AS a, s ~* 'ä' AS b, s ~ 'caf.🎉' AS c, s ~ '' AS d FROM t",
        "SELECT s ~ 'a|b' AS a, s ~* 'a|c' AS b FROM t",
        "SELECT s SIMILAR TO 'a.*c' AS a, s NOT SIMILAR TO 'a.*c' AS b, NOT s SIMILAR TO 'a.*c' AS c FROM t",
        "SELECT s SIMILAR TO 'abc' AS trail_nl, s SIMILAR TO 'a|b' AS a, s SIMILAR TO '' AS b, "
        "s SIMILAR TO 'a%c' AS c, s SIMILAR TO 'a_c' AS d FROM t",
        "SELECT s SIMILAR TO '(?i)abc' AS a, s SIMILAR TO '(?s)a.*b' AS b, s SIMILAR TO 'a.*b' AS c FROM t",
        "SELECT s SIMILAR TO '(?m)a' AS a, s SIMILAR TO 'caf.🎉' AS b FROM t",
        "SELECT s ~ 'a' || 'b' AS a, s SIMILAR TO 'a' || '.*' AS b, (s ~ 'a' || 'b' = FALSE) AS c FROM t",
        # Precedence: ~ and SIMILAR TO bind tighter than = on either side, and work without spaces.
        "SELECT TRUE = 'abc' ~ 'b' AS a, 'abc' ~ 'b' = 'abd' ~ 'd' AS b, "
        "TRUE = 'abc' SIMILAR TO 'a.*c' AS c, 'a'!~*'A' AS d, 'abc'~'b' AS e, 'abc'!~'z' AS f, 'abc'~*'B' AS g",
        "SELECT s ~ 'b' AS matched, count(*) AS n FROM t GROUP BY s ~ 'b' ORDER BY s ~ 'b' NULLS LAST",
        "SELECT s SIMILAR TO 'a.*c' AS matched, count(*) AS n FROM t "
        "GROUP BY s SIMILAR TO 'a.*c' ORDER BY s SIMILAR TO 'a.*c' NULLS LAST",
        "SELECT s ~ NULL AS a, s !~ NULL AS b, s ~* NULL AS c, s !~* NULL AS d, "
        "s SIMILAR TO NULL AS e, s NOT SIMILAR TO NULL AS f FROM t",
        "SELECT NULL ~ 'a' AS a, NULL !~ 'a' AS b, NULL ~* 'a' AS c, NULL SIMILAR TO 'a' AS d",
        "SELECT s FROM t WHERE s ~ '^[a-z]+$' ORDER BY s",
        "SELECT s ~ 'a' AS a, s SIMILAR TO 'a.*' AS b FROM e",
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
        # `similar` stays unreserved as an identifier in Quixote (DuckDB reserves it).
        assert rows(session, "SELECT similar FROM (VALUES (1::BIGINT), (2::BIGINT)) v(similar) ORDER BY similar") == [
            {"similar": 1}, {"similar": 2}]
        # LargeUtf8 columns work directly with regex match operators and SIMILAR TO.
        session.register("lt", pa.table({"s": pa.array(["café🎉", "ABC", None], pa.large_string())}))
        assert rows(session, "SELECT s ~ 'é.' AS a, s ~* 'abc' AS b, s SIMILAR TO 'caf.🎉' AS c FROM lt") == [
            {"a": True, "b": False, "c": True},
            {"a": False, "b": True, "c": False},
            {"a": None, "b": None, "c": None},
        ]
        # Unbalanced ')' must not escape the wrapper group in SIMILAR TO or ~*.
        for bad_regex in [
            "SELECT 'ab' SIMILAR TO 'a)(b'",
            "SELECT 'ab' ~* 'a)(b'",
            "SELECT 'ab' ~ '[unclosed'",
            "SELECT NULL::VARCHAR ~ '[unclosed'",
            "SELECT 'ab' ~ '(?=a)'",
            "SELECT 'ab' ~ '(a)\\1'",
            "SELECT 'ab' ~ 'a{1001}'",
        ]:
            with pytest.raises(ValueError, match="regular expression"):
                session.sql(bad_regex).collect()
        for bad_escape in [
            "SELECT 'a%b' SIMILAR TO 'a!%b' ESCAPE '!'",
            "SELECT 'a%b' NOT SIMILAR TO 'a!%b' ESCAPE '!'",
        ]:
            with pytest.raises(NotImplementedError, match="ESCAPE"):
                session.sql(bad_escape).collect()
        for non_const, pat in [
            ("SELECT s ~ s FROM t", "constant"),
            ("SELECT s ~* s FROM t", "constant"),
            ("SELECT s SIMILAR TO s FROM t", "SIMILAR TO pattern"),
            ("SELECT s NOT SIMILAR TO s FROM t", "NOT SIMILAR TO pattern"),
        ]:
            with pytest.raises(NotImplementedError, match=pat):
                session.sql(non_const).collect()
        for type_err in [
            "SELECT 123 ~ '1'",
            "SELECT '123' ~ 1",
            "SELECT 123 SIMILAR TO '1'",
            "SELECT '123' SIMILAR TO 1",
        ]:
            with pytest.raises(TypeError):
                session.sql(type_err).collect()


def test_similar_to_and_regex_op_bound_parameters():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn:
        with conn.cursor() as cur:
            schema = cur.adbc_prepare(
                "SELECT 'café🎉' ~ ? AS a, 'ABC' ~* ? AS b, 'abc' SIMILAR TO ? AS c, "
                "'abc' !~ ? AS d, 'ABC' !~* ? AS e, 'abc' NOT SIMILAR TO ? AS f")
            assert [f.type for f in schema] == [pa.string()] * 6
            cur.execute(
                "SELECT 'café🎉' ~ ? AS a, 'ABC' ~* ? AS b, 'abc' SIMILAR TO ? AS c, "
                "'abc' !~ ? AS d, 'ABC' !~* ? AS e, 'abc' NOT SIMILAR TO ? AS f",
                parameters=("é.", "abc", "a.*c", "z", "abc", "a.*c"))
            assert cur.fetchall() == [(True, True, True, True, False, False)]
            cur.execute("SELECT 'abc' ~ ? AS a, 'abc' SIMILAR TO ? AS b", parameters=(None, None))
            assert cur.fetchall() == [(None, None)]
            # Null-typed LHS with a LargeUtf8 bound pattern resolves cleanly during inference.
            batch = pa.RecordBatch.from_arrays(
                [pa.nulls(1), pa.array(["a"], pa.large_string())], names=["lhs", "pat"])
            for sql in ("SELECT ? ~ ?", "SELECT ? ~* ?", "SELECT ? SIMILAR TO ?", "SELECT ? NOT SIMILAR TO ?"):
                cur.execute(sql, parameters=batch)
                assert cur.fetchall() == [(None,)], sql


def test_initcap_ascii_chr_translate_matches_duckdb():
    import duckdb
    table = pa.table({
        "s": pa.array(["hello", "café🎉", "日本語", "", None, "aaa", "🎉"], pa.string()),
        "cp": pa.array([65, 97, 233, 127881, None, 0, 1114111], pa.int32()),
        "f": pa.array(["el", "é🎉", "本", "a", "x", "a", None], pa.string()),
        "t": pa.array(["ip", "e!", "", "b", "y", "🎉", "z"], pa.string()),
    })
    empty = pa.table({"s": pa.array([], pa.string()), "cp": pa.array([], pa.int32())})
    queries = [
        "SELECT ascii(s) AS a FROM t",
        "SELECT ascii('A') AS a, ascii('abc') AS b, ascii('') AS c, ascii('é') AS d, ascii('🎉') AS e, ascii(NULL) AS f",
        "SELECT chr(cp) AS a FROM t",
        "SELECT chr(65) AS a, chr(233) AS b, chr(127881) AS c, chr(0) AS d, chr(1114111) AS e, chr(NULL) AS f",
        "SELECT chr(0) = '' AS eq, length(chr(0)) AS l",
        "SELECT translate(s, 'el', 'ip') AS a, translate(s, 'el', 'i') AS b, translate(s, 'ell', '123') AS c FROM t",
        "SELECT translate(s, '', 'abc') AS a, translate(s, 'el', '') AS b FROM t",
        "SELECT translate(s, f, t) AS a FROM t",
        "SELECT translate('café🎉', 'é🎉', 'e!') AS a, translate('café🎉', 'é🎉', 'e') AS b, "
        "translate('a', 'a', '🎉') AS c, translate('é', 'éé', 'xy') AS d",
        "SELECT translate(NULL, 'a', 'b') AS a, translate('a', NULL, 'b') AS b, translate('a', 'b', NULL) AS c",
        "SELECT ascii(s) AS a, chr(cp) AS c, translate(s, 'a', 'b') AS tr FROM e",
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
        # chr() accepts any integer width in Quixote (DuckDB restricts to INT32).
        assert rows(session, "SELECT chr(65::BIGINT) AS a, chr(97::TINYINT) AS b, chr(66::UINT64) AS c") == [
            {"a": "A", "b": "a", "c": "B"}]
        # initcap() follows PostgreSQL word boundaries with Quixote's ASCII case rule (absent in DuckDB 2.0.1).
        assert rows(session,
                    "SELECT initcap('hello world') AS a, initcap('hELLO wORLD') AS b, "
                    "initcap('foo-bar_baz 123abc') AS c, initcap('café naïve') AS d, "
                    "initcap('hello''s world') AS e, initcap('') AS f, initcap(NULL) AS g, "
                    "initcap('café\u00a0world') AS h") == [{
            "a": "Hello World", "b": "Hello World", "c": "Foo-Bar_Baz 123abc", "d": "Café Naïve",
            "e": "Hello'S World", "f": "", "g": None, "h": "Café\u00a0World"}]
        # Deferred error masking in CASE and NULL masking on 3rd operand of translate.
        assert rows(session, "SELECT CASE WHEN FALSE THEN chr(-1) ELSE 'ok' END AS a, "
                             "translate(NULL, 'a', chr(-1)) AS b, translate('a', NULL, chr(-1)) AS c") == [
            {"a": "ok", "b": None, "c": None}]
        with pytest.raises(ValueError, match="code point"):
            session.sql("SELECT translate('a', 'a', chr(-1))").collect()
        for bad_cp in [-1, 55296, 57343, 1114112, 9223372036854775807]:
            with pytest.raises(ValueError, match="code point"):
                session.sql(f"SELECT chr({bad_cp}::BIGINT)").collect()
        session.register("min_i64", pa.table({"x": pa.array([-9223372036854775808], pa.int64()),
                                              "u": pa.array([(1 << 64) - 1], pa.uint64())}))
        with pytest.raises(ValueError, match="code point"):
            session.sql("SELECT chr(x) FROM min_i64").collect()
        with pytest.raises(ValueError, match="code point"):
            session.sql("SELECT chr(u) FROM min_i64").collect()
        for type_err in [
            "SELECT initcap(123)",
            "SELECT ascii(123)",
            "SELECT chr(65.5)",
            "SELECT chr('65')",
            "SELECT translate(123, '1', '2')",
            "SELECT translate('abc', 1, '2')",
            "SELECT translate('abc', 'a', 2)",
        ]:
            with pytest.raises(TypeError):
                session.sql(type_err).collect()


def test_initcap_ascii_chr_translate_bound_parameters():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn:
        with conn.cursor() as cur:
            schema = cur.adbc_prepare("SELECT initcap(?) AS a, ascii(?) AS b, chr(?) AS c, translate(?, ?, ?) AS d")
            assert [f.type for f in schema] == [pa.string(), pa.string(), pa.int32(), pa.string(), pa.string(), pa.string()]
            cur.execute("SELECT initcap(?) AS a, ascii(?) AS b, chr(?) AS c, translate(?, ?, ?) AS d",
                        parameters=("hi there", "é", 127881, "café", "é", "e"))
            assert cur.fetchall() == [("Hi There", 233, "🎉", "cafe")]
