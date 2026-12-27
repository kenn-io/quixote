"""Parameters of functions and operators of texts. tests/sql_templates/texts.py has their answers."""
import pyarrow as pa
import pytest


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
