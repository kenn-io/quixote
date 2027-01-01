"""Functions and operators of texts, against DuckDB: parts of a text, padding, fields, places, patterns, and letters by their numbers. Texts have characters of one
to four bytes. tests/python/test_sql_strings.py has parameters."""
import pyarrow as pa

ONE = "CREATE TABLE one AS SELECT 1::BIGINT AS nr"  # For constants, which take another way than columns.
EMPTY = "(SELECT * FROM t WHERE false) e"
MOST = 9223372036854775807


def table(**columns):
    return pa.table({name: pa.array(values, kind) for name, (kind, values) in columns.items()})


def wide(file, *columns):
    """`w` has the same rows, with 64-bit offsets in these columns. DuckDB has no such type."""
    file.statement(f"CREATE TABLE w AS SELECT * REPLACE ({', '.join(f'CAST({name} AS LARGE_VARCHAR) AS {name}' for name in columns)}) FROM t", duckdb="CREATE TABLE w AS SELECT * FROM t")


def refuse(file, errors):
    for (kind, message), statements in errors.items():
        file.refused(kind, message, *statements, form="SELECT {}")


def parts(file):
    """left, right, lpad, rpad, repeat and reverse."""
    file.statement(ONE)
    file.arrow("t", table(s=(pa.string(), ["hello", "café🎉", "日本語", "", None, "a", "é"]), n=(pa.int32(), [2, 4, -1, 5, 3, 0, -5]), big=(pa.int64(), [0, -2, 10, -100, None, 3, -MOST - 1]),
                          p=(pa.string(), ["xy", "🎉a", "0", "pq", "z", None, "ab"])))
    of_columns = [*(f"{function}(s, {count})" for function in ("left", "right") for count in (0, 2, 10, -1, -5, "n", "big")),
                  *(f"{function}(s, {rest})" for function in ("lpad", "rpad") for rest in ("5, 'xy'", "3, 'x'", "0, 'x'", "-2, 'x'", "5, '🎉a'", "8, 'a🎉é'", "9, 'a🎉é'", "n, p")),
                  *(f"repeat(s, {count})" for count in (0, 3, -1, "n", "least(big, 3)")), "reverse(s)"]
    # In the last one, upper() works on a text that the padding has cut before.
    file.compare("t", [*of_columns, "lpad(upper('ab' || nr || 'cd'), 3, 'x') || upper('xy' || nr)"])
    file.compare(EMPTY, of_columns, rows="")
    wide(file, "s", "p")
    # The padding alone can make the result wide.
    file.compare("w", [(one, "large_utf8") for one in of_columns] + [("lpad(left('ab', nr::INTEGER), 4, p)", "large_utf8"), ("rpad('hi', 4, p)", "large_utf8")])
    file.compare("one", [*(f"{function}('hello', {count}, '')" for function in ("lpad", "rpad") for count in (3, 0, -1)), "lpad('', 0, '')", "rpad('', 0, '')",
                         *(call for function in ("left", "right") for call in (f"{function}(NULL, 2)", f"{function}('abc', NULL)")),
                         *(call for function in ("lpad", "rpad") for call in (f"{function}(NULL, 5, 'x')", f"{function}('a', NULL, 'x')", f"{function}('a', 5, NULL)")),
                         "repeat(NULL::VARCHAR, 2)", "repeat('a', NULL)", "reverse(NULL)"], rows="")
    # A NULL without a type is a text here and a BLOB in DuckDB, and two arguments pad with a space, as in PostgreSQL. reverse() turns the code points around.
    file.query("SELECT repeat(NULL, 2) AS a, lpad('hi', 4) AS b, rpad('hi', 4) AS c, lpad('hello', 3) AS d, reverse('e\u0301x') AS e", [f"{name} utf8" for name in "abcde"], [(None, "  hi", "hi  ", "hel", "x\u0301e")])
    # DuckDB has a limit for the number of characters.
    file.query(f"SELECT left('café🎉', {MOST}) AS a, right('café🎉', {MOST}) AS b, repeat('', {MOST}) AS c", ["a utf8", "b utf8", "c utf8"], [("café🎉", "café🎉", "")])
    # What nobody reads does not fail.
    file.query(f"SELECT CASE WHEN FALSE THEN lpad('hi', 5, '') ELSE 'ok' END AS a, CASE WHEN FALSE THEN repeat('a', {MOST}) ELSE 'ok' END AS b, lpad(NULL::VARCHAR, 5, repeat('ab', {MOST})) AS c, "
               f"lpad('a', NULL::BIGINT, repeat('ab', {MOST})) AS d", [f"{name} utf8" for name in "abcd"], [("ok", "ok", None, None)])
    refuse(file, {
        ("Invalid", "insufficient padding or string expression overflow"): ["lpad('hi', 5, '')", "rpad('hi', 5, '')", f"lpad('a', {MOST}, 'x')", f"rpad('a', {MOST}, 'x')", "lpad(s, 9, '') FROM t"],
        ("Invalid", "string expression overflow"): [f"repeat('ab', {MOST})", f"lpad('a', 1, repeat('ab', {MOST}))", f"repeat(s, {MOST}) FROM t"],
        ("Type", "left requires a string argument"): ["left(123, 2)"], ("Type", "left requires an integer count"): ["left('abc', 2.5)"], ("Type", "repeat requires an integer count"): ["repeat('a', 1.5)"],
        ("Type", "lpad requires an integer length"): ["lpad('a', 3.5, 'x')"], ("Type", "lpad requires a string pad"): ["lpad('a', 3, 1)"], ("Type", "REVERSE requires a string argument"): ["reverse(123)"]})


def fields(file):
    """replace, and split_part, whose other arguments are constants."""
    file.arrow("t", table(s=(pa.string(), ["hello", "aaaaa", "étéé", "😀😀b😀", "", None, "a\0b", "a,b,,c", "x" * 40, "ab" * 9])))
    of_columns = [*(f"replace(s, {old}, {new})" for old in ("'a'", "'aa'", "'é'", "'😀'", "'ab'", "'\0'", "''") for new in ("'x'", "''", "'😀🌍'")),
                  *(f"split_part(s, {separator}, {part})" for separator in ("'a'", "'aa'", "'é'", "'😀'", "'ab'", "'\0'", "','", "''") for part in (-MOST - 1, -5, -2, -1, 0, 1, 2, 5, MOST))]
    file.compare("t", of_columns)
    file.compare(EMPTY, of_columns, rows="")
    refuse(file, {("Invalid", "requires a constant"): ["split_part(s, s, 1) FROM t", "split_part(s, ',', length(s)) FROM t"]})


def after_longer_ones(file):
    """A text that the engine makes for a row takes the place of the one in the block before. So long texts come first, then short ones, then longer ones again."""
    file.arrow("t", table(s=(pa.string(), ["hello", "aaaaa", "étéé", "😀😀b😀", "", None, "a,b,,c"]), f=(pa.string(), ["lo", "a", "é", "x", "a", "b", None]), t=(pa.string(), ["01", "", "e", "yz", "q", None, "z"])))
    file.statement("CREATE TABLE many AS SELECT nr + 7 * i AS nr, i, repeat(s, CASE WHEN i < 100 THEN 50 WHEN i < 250 THEN 1 ELSE 8 END) AS s, f, t FROM t, range(300) AS r(i)")
    for one in ("translate(s, 'aé', 'b')", "translate(s, f, t)", "replace(s, 'b', 'xyz')", "replace(s, f, t)", "lpad(s, 30, f || '-')", "rpad(reverse(s), 30, '日')", "repeat(left(s, 3), 2)", "reverse(s)", "s || t", "concat_ws('-', s, t)", "regexp_replace(s, 'a+', '', 'g')",
                "split_part(s, 'b', 2)", "upper(translate(s, 'é', 'e')) || lower(f)", "chr((65 + nr % 60)::INTEGER)", "(nr * 7919 - 50000)::VARCHAR", "substr(s, 3, 20)", "hex(s)", "md5(s)"):
        for rows in ("", " WHERE nr % 3 <> 1"):
            file.query(f"SELECT i // 25 AS part, count(x) AS n, sum(length(x))::BIGINT AS size, md5(string_agg(x, ',' ORDER BY nr)) AS all_of_them FROM (SELECT nr, i, {one} AS x FROM many{rows}) AS q GROUP BY part ORDER BY part")


def places(file):
    """strpos, instr and position, and the functions that tell whether a text is there."""
    file.statement(ONE)
    file.arrow("t", table(s=(pa.string(), ["hello", "café🎉x", "日本語", "", None, "aaa", "ab"]), needle=(pa.string(), ["l", "🎉", "語", "", "a", "aa", None])))
    of_columns = ["strpos(s, 'l')", "instr(s, 'l')", "position('l' IN s)", "strpos(s, needle)", "instr(s, needle)", "position(needle IN s)", "strpos(s, '')", "position('' IN s)", "strpos('', s)",
                  "position(s IN '')", "position((CASE WHEN TRUE THEN 'é' ELSE 'x' END) IN s)", "position(('l') IN s)", ("position('l' IN s) + 10", "int64"),
                  *(f"{function}({texts})" for function in ("contains", "starts_with", "ends_with", "prefix", "suffix") for texts in ("s, needle", "'aaa', needle", "s, 'l'", "s, substr(s, 2)", "s, NULL::VARCHAR")),
                  "replace(s, needle, '-')", "replace(s, needle, s)", "replace(s, 'a', needle)", "replace(s, needle, NULL)"]
    file.compare("t", of_columns)
    file.compare(EMPTY, of_columns, rows="")
    for columns in (["s"], ["needle"], ["s", "needle"]):
        wide(file, *columns)
        file.compare("w", of_columns)
        file.statement("DROP TABLE w")
    file.compare("one", ["strpos('café🎉x', 'é')", "strpos('café🎉x', '🎉')", "strpos('café🎉x', 'x')", "position('a' || 'b' IN 'xxaby')", "position('b' IN 'a' || 'b')", "position(CAST(1 AS VARCHAR) IN 'x1y')",
                         "strpos(NULL, 'a')", "strpos('a', NULL)", "instr(NULL, NULL)", "position(NULL IN 'a')", "position('a' IN NULL)"], rows="")
    file.query("SELECT s, position('l' IN s) AS p FROM t WHERE s IS NOT NULL ORDER BY position('l' IN s), s")
    file.query("SELECT s FROM t WHERE position('é' IN s) > 0")
    file.query("SELECT position FROM (VALUES (1::BIGINT), (2::BIGINT)) v(position) ORDER BY position")
    # Nothing is computed for a place in a NULL.
    file.query("SELECT strpos(NULL, CAST(CAST(s AS INT) AS VARCHAR)) AS a FROM t WHERE nr = 0", ["a int64"], [(None,)])
    refuse(file, {
        ("Invalid", "a string cannot be converted to int32"): ["strpos('abc', CAST(CAST(s AS INT) AS VARCHAR)) FROM t"],
        ("Invalid", "expected keyword in, got ','"): ["position('a', 'ab')"], ("Invalid", "unexpected token in expression: ')'"): ["position()"],
        ("Invalid", "strpos requires 2 arguments"): ["strpos('a')", "strpos('a', 'b', 'c')"], ("Type", "strpos requires string arguments"): ["strpos(123, '1')", "strpos('123', 1)", "position(1 IN '123')"]})


def patterns(file):
    """LIKE and ILIKE with a pattern from a column."""
    file.arrow("t", table(note=(pa.string(), ["north-order", "south_100%", "café🎉!", "ÄK", "a\nb", "", None, "abc"]), region=(pa.string(), ["north", "SOUTH", "caf", "ä", "a", "", "x", None]),
                          pat=(pa.string(), ["north%", "south!_100!%", "caf_🎉!!", "äk", "a_b", "%", "x%", None])))
    of_columns = [f"note {no}{like} {pattern}" for like in ("LIKE", "ILIKE") for no in ("", "NOT ") for pattern in ("region || '%'", "pat", "pat ESCAPE '!'", "note", "NULL", "'caf%'", "'ä%'", "'%o%r%'")]
    of_columns += ["note LIKE pat ESCAPE ''", "NULL LIKE pat"]
    file.compare("t", of_columns)
    file.compare(EMPTY, of_columns, rows="")
    wide(file, "note", "pat")
    file.compare("w", of_columns)
    file.query("SELECT note FROM t WHERE note LIKE region || '%' ORDER BY note")
    # The character after ESCAPE can be one of the two wildcards, stand after a %, or before a character of several bytes. The sign for Kelvin is a k.
    for escape, pairs in {"%": [("%%", "%%"), ("a", "%%"), ("a", "%a"), ("ba", "%a"), ("a", "a%%"), ("%", "%%")], "_": [("_", "__"), ("a", "__"), ("a", "a")],
                          "!": [("xa%", "%a!%"), ("aXb_c", "%b!_c"), ("café🎉", "caf!é!🎉")]}.items():
        for text, pattern in pairs:
            file.query(f"SELECT s LIKE p ESCAPE '{escape}' AS a, s LIKE '{pattern}' ESCAPE '{escape}' AS b FROM (VALUES ('{text}', '{pattern}')) v(s, p)")
    file.query("SELECT s ILIKE p AS a FROM (VALUES ('\u212a', 'k'), ('k', '\u212a'), ('\u212ax', 'k_')) v(s, p)", nosort=True)
    file.statement("CREATE TABLE bad AS SELECT * FROM (VALUES ('abc', 'a!'), (NULL, 'a!')) v(s, p)")
    file.query("SELECT s LIKE p ESCAPE '!' AS r FROM bad WHERE s IS NULL", ["r boolean"], [(None,)])
    file.query("SELECT CASE WHEN FALSE THEN s LIKE p ESCAPE '!' ELSE TRUE END AS r FROM bad", ["r boolean"], [(True,), (True,)])
    refuse(file, {("Invalid", "LIKE pattern ends with incomplete ESCAPE sequence"): [f"s {like} p ESCAPE '!' FROM bad" for like in ("LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE")],
                  ("Invalid", "ESCAPE must be a single non-NUL ASCII character"): ["note LIKE pat ESCAPE '!!' FROM t", "note LIKE pat ESCAPE 'é' FROM t"]})


def regular_expressions(file):
    """~ and its relatives, and SIMILAR TO."""
    file.arrow("t", table(s=(pa.string(), ["abc", "ABC", "a\nb", "abc\n", "café🎉", "ÄK", "", None, "a", "b"])))
    of_columns = [f"s {operator} {pattern}" for operator in ("~", "!~", "~*", "!~*") for pattern in ("'b'", "'^a.*c$'", "'b+c'", "'é.'", "'a.c'", "'ä'", "'caf.🎉'", "''", "'a|b'", "'a|c'", "NULL")]
    of_columns += [f"s {no}SIMILAR TO {pattern}" for no in ("", "NOT ") for pattern in (
        "'a.*c'", "'abc'", "'a|b'", "''", "'a%c'", "'a_c'", "'(?i)abc'", "'(?s)a.*b'", "'a.*b'", "'(?m)a'", "'caf.🎉'", "NULL")]
    of_columns += ["NOT s SIMILAR TO 'a.*c'", "s ~ 'a' || 'b'", "s SIMILAR TO 'a' || '.*'", "(s ~ 'a' || 'b' = FALSE)", "NULL ~ 'a'", "NULL !~ 'a'", "NULL ~* 'a'", "NULL SIMILAR TO 'a'"]
    # They bind tighter than = on either side, and need no spaces.
    of_columns += ["TRUE = 'abc' ~ 'b'", "'abc' ~ 'b' = 'abd' ~ 'd'", "TRUE = 'abc' SIMILAR TO 'a.*c'", "'a'!~*'A'", "'abc'~'b'", "'abc'!~'z'", "'abc'~*'B'"]
    file.compare("t", of_columns)
    file.compare(EMPTY, of_columns, rows="")
    wide(file, "s")
    file.compare("w", of_columns)
    for condition in ("s ~ 'b'", "s SIMILAR TO 'a.*c'"):
        file.query(f"SELECT {condition} AS matched, count(*) AS n FROM t GROUP BY {condition} ORDER BY {condition} NULLS LAST")
    file.query("SELECT s FROM t WHERE s ~ '^[a-z]+$' ORDER BY s")
    # The word is a name here in other places. DuckDB reserves it.
    file.query("SELECT similar FROM (VALUES (1::BIGINT), (2::BIGINT)) v(similar) ORDER BY similar", ["similar int64"], [(1,), (2,)])
    regular = "invalid regular expression: "
    refuse(file, {
        ("Invalid", regular + "unexpected closing parenthesis"): ["'ab' SIMILAR TO 'a)(b'", "'ab' ~* 'a)(b'"], ("Invalid", regular + "unexpected end of pattern"): ["'ab' ~ '[unclosed'", "NULL::VARCHAR ~ '[unclosed'"],
        ("Invalid", regular + "unsupported group, flag or lookaround"): ["'ab' ~ '(?=a)'"], ("Invalid", regular + "pattern backreferences are unsupported"): ["'ab' ~ '(a)\\1'"],
        ("Invalid", regular + "repeat count exceeds 1000"): ["'ab' ~ 'a{1001}'"],
        ("NotImplemented", "ESCAPE is not supported with SIMILAR TO"): ["'a%b' SIMILAR TO 'a!%b' ESCAPE '!'", "'a%b' NOT SIMILAR TO 'a!%b' ESCAPE '!'"],
        ("NotImplemented", "~ pattern requires a constant string"): ["s ~ s FROM t"], ("NotImplemented", "~* pattern requires a constant string"): ["s ~* s FROM t"],
        ("NotImplemented", "SIMILAR TO pattern requires a constant string"): ["s SIMILAR TO s FROM t"], ("NotImplemented", "NOT SIMILAR TO pattern requires a constant string"): ["s NOT SIMILAR TO s FROM t"],
        ("Type", "~ requires a string operand"): ["123 ~ '1'"], ("Type", "~ requires a string pattern"): ["'123' ~ 1"], ("Type", "SIMILAR TO requires a string operand"): ["123 SIMILAR TO '1'"],
        ("Type", "SIMILAR TO requires a string pattern"): ["'123' SIMILAR TO 1"]})


def letters(file):
    """ascii, chr, translate and initcap."""
    file.statement(ONE)
    file.arrow("t", table(s=(pa.string(), ["hello", "café🎉", "日本語", "", None, "aaa", "🎉"]), cp=(pa.int32(), [65, 97, 233, 127881, None, 0, 1114111]),
                          f=(pa.string(), ["el", "é🎉", "本", "a", "x", "a", None]), t=(pa.string(), ["ip", "e!", "", "b", "y", "🎉", "z"])))
    of_columns = ["ascii(s)", "chr(cp)", "translate(s, 'el', 'ip')", "translate(s, 'el', 'i')", "translate(s, 'ell', '123')", "translate(s, '', 'abc')", "translate(s, 'el', '')", "translate(s, f, t)"]
    file.compare("t", of_columns)
    file.compare(EMPTY, of_columns, rows="")
    file.compare("one", ["ascii('A')", "ascii('abc')", "ascii('')", "ascii('é')", "ascii('🎉')", "ascii(NULL)", "chr(65)", "chr(233)", "chr(127881)", "chr(0)", "chr(1114111)", "chr(NULL)", "chr(0) = ''", "length(chr(0))",
                         "translate('café🎉', 'é🎉', 'e!')", "translate('café🎉', 'é🎉', 'e')", "translate('a', 'a', '🎉')", "translate('é', 'éé', 'xy')", "translate(NULL, 'a', 'b')",
                         "translate('a', NULL, 'b')", "translate('a', 'b', NULL)"], rows="")
    # DuckDB takes an INTEGER only, and has no initcap(), which finds words as PostgreSQL does.
    file.query("SELECT chr(65::BIGINT) AS a, chr(97::TINYINT) AS b, chr(66::UBIGINT) AS c", ["a utf8", "b utf8", "c utf8"], [("A", "a", "B")])
    words = {"hello world": "Hello World", "hELLO wORLD": "Hello World", "foo-bar_baz 123abc": "Foo-Bar_Baz 123abc", "café naïve": "Café Naïve", "hello's world": "Hello'S World", "": "", "élan VITAL ÉCOLE": "Élan Vital École", "жизнь И мир": "Жизнь И Мир", "café\u00a0world": "Café\u00a0World"}
    file.table("words", {"s": "VARCHAR"}, [(word,) for word in [*words, None]])
    file.query("SELECT initcap(s) AS a FROM words", ["a utf8"], [(word,) for word in [*words.values(), None]], nosort=True)
    for word, result in words.items():
        file.query(f"SELECT initcap('{word.replace(chr(39), chr(39) * 2)}') AS a", ["a utf8"], [(result,)])
    file.query("SELECT initcap(NULL) AS a, CASE WHEN FALSE THEN chr(-1) ELSE 'ok' END AS b, translate(NULL, 'a', chr(-1)) AS c, translate('a', NULL, chr(-1)) AS d", [f"{name} utf8" for name in "abcd"], [(None, "ok", None, None)])
    file.statement(f"CREATE TABLE far AS SELECT {-MOST} - 1 AS x, 18446744073709551615::UBIGINT AS u")
    refuse(file, {
        ("Invalid", "invalid Unicode code point in chr"): ["translate('a', 'a', chr(-1))", *(f"chr({number}::BIGINT)" for number in (-1, 55296, 57343, 1114112, MOST)), "chr(x) FROM far", "chr(u) FROM far"],
        ("Type", "INITCAP requires a string argument"): ["initcap(123)"], ("Type", "ASCII requires a string argument"): ["ascii(123)"], ("Type", "CHR requires an integer argument"): ["chr(65.5)", "chr('65')"],
        ("Type", "TRANSLATE requires string arguments"): ["translate(123, '1', '2')", "translate('abc', 1, '2')", "translate('abc', 'a', 2)"]})


FILES = {function.__name__: function for function in (parts, fields, after_longer_ones, places, patterns, regular_expressions, letters)}
