# SPDX-License-Identifier: MIT
"""Behavioral tests for regex anchored, ASCII self-loop, and zero-copy replace paths."""

import random

import duckdb
import pyarrow as pa
import pytest
import quixote as qe


def _check_against_duckdb(values, pattern, rewrite, *, group=1):
    tbl = pa.table({"s": pa.array(values, pa.string())})
    with duckdb.connect() as db:
        db.register("src", tbl)
        expected = db.sql(
            "SELECT regexp_matches(s, $1), regexp_extract(s, $2, $3), "
            "regexp_replace(s, $4, $5), regexp_replace(s, $6, $7, 'g') FROM src",
            params=[pattern, pattern, group, pattern, rewrite, pattern, rewrite],
        ).to_arrow_table()
    with qe.Runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        col = qe.col("s")
        q = s.from_arrow(tbl).select(
            col.regexp_like(pattern).alias("m"),
            col.regexp_extract(pattern, group).alias("e"),
            col.regexp_replace(pattern, rewrite).alias("r"),
            col.regexp_replace(pattern, rewrite, replace_all=True).alias("g"),
        )
        actual = pa.table(q.collect())
        for i in range(4):
            assert actual.column(i).to_pylist() == expected.column(i).to_pylist(), (pattern, rewrite, i)
        del actual
        stats = rt.stats()
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0


def test_url_host_extraction_matches_duckdb_including_utf8_and_newlines():
    pattern = r"^https?://(?:www\.)?([^/]+)/.*$"
    values = [
        None,
        "",
        "http://example.com/",
        "https://www.example.com/a/b/c?x=1&y=2",
        "http://sub.domain.org/path/with/" + ("segment/" * 20),
        "https://www.bücher.de/über/pfad?q=ü",
        "http://example.com/line1\nline2",
        "ftp://example.com/path",
        "no-scheme.example.com/path",
        "prefix http://example.com/path",
        "http:///empty-host",
        "https://www./path",
        "https://example.com",
    ]
    _check_against_duckdb(values, pattern, r"\1")
    _check_against_duckdb(values, pattern, r"[\1]")


# Each pattern can only begin with some characters, or, last in the list, with any or none.
@pytest.mark.parametrize("pattern", [
    "([aeiou]+)", r"(\s+)", r"([a-c]|\d)x?", "(é|[xy])+", "([^a-z]+)", "([😀-😂]|b)a*", "(?i)([k-m])", "(?m)^([ab])", "(?m)([ab])$",
    # The Kelvin sign and the long s fold to ASCII letters.
    "(?i)([ks])", "(?i)(s|zz)", "(ab|[cd]e)+", r"(\w)(\w)", "(a+?)b", "([^é]b)", "(x*)", "(b|)", r"(?s)(.)\n", "($)", "(?m)(^)",
])
@pytest.mark.parametrize("rewrite", ["-", "", r"<\1\1>"])
def test_skipping_to_the_first_character(pattern, rewrite):
    alphabet = ["a", "b", "c", "e", "x", "k", "K", " ", "7", "\n", "é", "и", "😀", "z", "s", "\u212a", "\u017f"]
    state = random.Random(7)
    # Lengths rise and fall, so results do and do not fit the storage of earlier ones.
    values = ["".join(state.choices(alphabet, k=n)) for n in [0, 1, 2, 3, 5, 9, 40, 4, 200, 0, 17, 300, 6] * 12]
    _check_against_duckdb([None, *values, "zzzz", "\n\n", "éa", "aé", "z\u212a", "z\u017f"], pattern, rewrite)


@pytest.mark.parametrize("pattern,group", [
    ("(a)|(b)", 2), ("(a)?(b)(c)", 3), ("((a)|b)+(c)?", 2), ("(a)(b)?(c)?(d)?(e)?(f)?(g)?(h)?(i)?", 9),
    # The search for z runs far past each match, so the matcher indexes the text.
    ("(a.*z)|(a)", 2), ("([ab].*z)|([ab])", 2),
])
def test_captures_that_take_no_part(pattern, group):
    values = ["a", "b", "ab", "bc", "abc", "abcdefghi", "abcd", "xbxaxc", "", "a" * 200, "a" * 300, "a" * 10,
              "b" * 150 + "a" * 150, "a" * 200 + "z" + "a" * 200] * 2
    rewrite = "<" + ":".join(rf"\{i}" for i in range(1, group + 1)) + ">"
    _check_against_duckdb(values, pattern, rewrite, group=group)


def test_a_row_that_overflows_between_others():
    # The row in the middle would be 2 GiB, and a condition discards it. It must
    # not disturb the storage that the rows after it reuse.
    values = ["a" * 10, "a" * 65536, "a" * 2, "aba", "a" * 65536, "", "a" * 11]
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        source = session.from_arrow(pa.record_batch({"s": values}))
        s = qe.col("s")
        replaced = s.regexp_replace("a", "b" * 32768, replace_all=True)
        result = source.select(qe.if_else(s.byte_length() < 100, replaced, qe.lit("long")).alias("r")).collect(memory_limit="16 MiB")
        assert pa.table(result)["r"].to_pylist() == [v.replace("a", "b" * 32768) if len(v) < 100 else "long" for v in values]


@pytest.mark.parametrize("flags", ["", "(?s)", "(?i)", "(?m)"])
def test_delimited_capture_boundaries(flags):
    values = [None, "", "id:;", "ID:WORD;", "id:ab\ncd;tail", "id:a;end\nnext"]
    for n in (7, 8, 15, 16, 31, 32, 63, 64):
        field = "a" * n
        values.extend(["id:" + field, f"id:{field};{field}\n", f"id:{field}雪;{field}😀",
                       f"id:{field}\0;{field}", f"id:pre-{field};{field}"])
    _check_against_duckdb(values, flags + r"^id:(?:pre-)?([^;]+);.*$", r"\1")
    _check_against_duckdb([v and v.replace(";", "|") for v in values],
                          flags + r"^id:([^|]+)\|.*$", r"\1")


@pytest.mark.parametrize("anchor", ["^", ""])
def test_utf8_across_run_boundaries(anchor):
    values = [None, "", "id:π;\0", "id:α;β\nγ"]
    for n in (15, 16, 17, 31, 32, 33, 61, 62, 63, 64, 65, 127, 128, 129):
        prefix = "x" * n
        values.extend([f"id:{prefix}é;{prefix}é", f"prefix id:{prefix}雪;{prefix}😀",
                       f"id:{prefix}π;{prefix}\n", f"id:{prefix};{prefix}π\n",
                       f"id:{prefix}π;{prefix}é\0", f"id:{prefix}é;{prefix}é\n"])
    _check_against_duckdb(values, anchor + r"id:([^;]+);.*$", r"\1")


@pytest.mark.parametrize("rest", [r".*$", r"[^;]*$"])
def test_rest_with_several_characters_that_are_not_ascii(rest):
    # The first few are decoded one by one, and whole blocks are checked after them.
    ends = ("", "z", "\n", ";", ";" + "z" * 200, "z" * 200 + ";", "z" * 200 + "\n", "z" * 70 + ";" + "é" * 70)
    values = [f"id:a;{('é' + 'y' * gap) * n}{end}" for n in range(8) for gap in (0, 1, 20) for end in ends]
    _check_against_duckdb(values, f"^id:([^;]+);{rest}", r"\1")


def test_malformed_utf8_stops_greedy_runs():
    field = b"a" * 33
    invalid = (b"\x80", b"\xc0\x80", b"\xed\xa0\x80", b"\xc2a", b"\xf4\x90\x80\x80",
               b"\xc1\xbf", b"\xdf\x7f", b"\xc2\xc0")
    raw = [b"id:" + field + bad + b";end" for bad in invalid]
    raw.append(b"id:ok;" + b"\xd0\xb0" * 8 + b"\xd0!" + field)
    raw.extend(b"id:ok;" + field + bad for bad in (b"\xc2", b"\xdf", b"\xc2\xff"))
    raw.extend(b"id:ok;" + "é".encode() * n + bad + field for n in (3, 4, 5) for bad in (b"\x80", b"\xc2"))
    raw.extend([b"id:ok;" + field + b"\xf0\x9f", b"id:ok;" + field])
    values = pa.array(raw, pa.binary()).view(pa.string())
    pattern = r"^id:([^;]+);.*$"
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(pa.table({"s": values}))
        s = qe.col("s")
        result = pa.table(q.select(s.regexp_extract(pattern, 1), s.regexp_replace(pattern, r"\1")).collect())
        assert result[0].to_pylist() == [""] * (len(raw) - 1) + ["ok"]
        assert result[1].cast(pa.binary()).to_pylist() == [*raw[:-1], b"ok"]


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
def test_sliced_capture_rewrite_keeps_original_and_captured_bytes(dtype):
    pattern = r"^k(?:ey)?:(?:pre-)?([^;]+);.*$"
    rows = ["discard", "k:pre-雪;x", "", "key:pre-;y", "key:pr;z", "k:no delimiter", "key:ok;\n"]
    batch = pa.record_batch({"s": pa.array(rows, dtype)}).slice(1)
    s = qe.col("s")
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(batch).filter(s != "")
        result = pa.table(q.select(s.regexp_replace(pattern, r"\1", replace_all=True)).collect())
    del batch, q
    assert result[0].type == dtype
    assert result[0].to_pylist() == ["雪", "pre-", "pr", "k:no delimiter", "key:ok;\n"]


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
def test_delimited_replacement_on_selected_sliced_strings(dtype):
    pattern = r"^key(?:ed)?:(?:pre-)?([^;]+);.*$"
    values = [None, "", "keyed:pre-雪😀;尾", "key:pre-;tail", "key:pr;tail",
              "keyed:pre-;bad\nline", "key:;tail", "key:pre-é", "key:a\nb;"]
    batch = pa.record_batch({
        "s": pa.array(["skip", *values[:3], "discard", *values[3:]], dtype),
    }).slice(1)
    s = qe.col("s")
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(batch).filter(s.is_null() | (s != "discard"))
        result = pa.table(q.select(
            s.regexp_replace(pattern, r"\1").alias("field"),
            s.regexp_replace(pattern, r"\0", replace_all=True).alias("whole"),
            s.regexp_replace(pattern, "literal").alias("label"),
            s.regexp_extract(pattern, 2).alias("missing"),
        ).collect())
    assert result["field"].to_pylist() == [
        None, "", "雪😀", "pre-", "pr", "keyed:pre-;bad\nline", "key:;tail", "key:pre-é", "a\nb"
    ]
    assert result["whole"].to_pylist() == values
    assert result["label"].to_pylist() == [
        None, "", "literal", "literal", "literal", "keyed:pre-;bad\nline", "key:;tail", "key:pre-é", "literal"
    ]
    assert result["missing"].to_pylist() == [None] + [""] * (len(values) - 1)


@pytest.mark.parametrize("pattern", [
    r"^k(?:ey)?:(?:pre-)?([^;]+);.*$",
    r"^k(?:ey)?:(?:v1)?=(?:pre-)?([^;]+);.*$",
    r"^k(?:ey)?ey:(?:pre-)?([^;]+);.*$",
    r"^key:(?:pre-;)?([^;]+);.*$",
    r"^key:(?:pre-)??([^;]+);.*$",
    r"^key:(?:pre-)?([^;雪]+);.*$",
    r"^key:(?:pre-)?([^;]+);[^!]*$",
    r"^key:(?:pre-)?([^;]+);(?m:.*$)",
    r"(?i)^key:(?:pre-)?([^;]+);.*$",
])
def test_delimited_capture_prefix_and_suffix_priority(pattern):
    values = [None, "", "k:x;", "key:x;", "keyey:xx;z", "KEY:PRE-A;!", "key:pre-雪;a",
              "key:v1=pre-a;é", "k:=x;π", "key:é雪" + "a" * 17 + ";",
              "key:pre-;x;y", "key:pre-;!", "key:pre-;x\nz", "key:x;雪\nz", "key:pre-abc;!"]
    _check_against_duckdb(values, pattern, r"\1")


@pytest.mark.parametrize(
    "pattern, values",
    [
        (r"^x(a?)(ab)$", ["xab", "xaab", "xaa", "xb"]),
        (r"^x([^,]*)(雪.*)$", ["x雪", "xé雪a", "x,雪", "x雪雪"]),
        (r"^x([éa]*)([é;])$", ["xé", "xaé", "xé;", "xab"]),
        (r"^x(?sm:(.*)($))\nz", ["xabc\nz", "xabc\nz\nz", "xabc"]),
        # A preferred optional prefix may match only partly, or consume the
        # entire field and leave no character for the required capture.
        (
            r"^id:(?:pre-)?([^;]+);(.*)$",
            ["id:pre-abc;x", "id:pre-;y", "id:pr;z", "id:é🙂;α", "id:ñ;x\ny"],
        ),
        # Greedy repetitions sometimes have to give back a whole code point.
        (r"^x(.*)é(.*)$", ["xé", "xéé", "x中é😀", "xéa\n", "xno delimiter"]),
        # The first alternative wins on success, even for a partial match.
        (r"^x(a|ab)([^;]*)", ["xab;", "xaa", "xa💚;\n", "xa", "x"]),
        # The preferred branch can skip a capture after a row that set it.
        (r"^x(?:a(b))?([^,]*),", ["xab,", "xb,", "x,", "xé,\x00", "xa"]),
        # A lazy repeat of an empty match must terminate even if 'b' fails.
        (r"^x(?:a?)*?b(.)(.*)$", ["x", "xa", "xabca", "xb🙂", "xaabx"]),
    ],
)
def test_anchored_capture_priority_and_fallback(pattern, values):
    _check_against_duckdb([None, "", *values], pattern, r"<\1>[\2]")


def test_anchored_vs_multiline_and_self_loop_boundaries_match_duckdb():
    values = [
        None,
        "",
        "abc",
        "foo\nbar",
        "bar\nfoo",
        "aaabbb",
        "aaa/bbb/ccc",
        "aaa/é/ccc",
        "aaaa",
        "xyz",
    ]
    cases = [
        (r"^foo", "X", 0),
        (r"(?m)^foo", "X", 0),
        (r"^([^/]+)/.*$", r"\1", 1),
        (r"^([^/]+)a.*$", r"\1", 1),
        (r"^(a)+$", r"\1", 1),
        (r"^a*$", "Z", 0),
        (r"(?s)^[^/]+/.*$", "S", 0),
    ]
    for pattern, rewrite, group in cases:
        _check_against_duckdb(values, pattern, rewrite, group=group)


def test_regexp_replace_over_computed_strings_with_sibling_concat():
    # Exercises nonmatches and whole-string capture replacements over computed
    # child scratch strings spanning multiple BuiltText blocks (> 1 MiB) before
    # a sibling expression recycles the child scratch slot.
    pad = "x" * 256
    rows = [
        f"HTTP://WWW.HOST-{i:04d}.EXAMPLE/{pad}" if i % 2 == 0 else f"NO-MATCH-{i:04d}-{pad}"
        for i in range(6000)
    ]
    tbl = pa.table({"s": pa.array(rows, pa.string())})
    pattern = r"^https?://(?:www\.)?([^/]+)/.*$"
    expected = [
        (f"host-{i:04d}.example" if i % 2 == 0 else f"no-match-{i:04d}-{pad}")
        + "|"
        + row.upper()
        for i, row in enumerate(rows)
    ]
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        s.register("t", tbl)
        res = pa.table(
            s.sql(
                f"SELECT REGEXP_REPLACE(LOWER(s), '{pattern}', '\\1') || ('|' || UPPER(s)) AS out FROM t"
            ).collect()
        )
        assert res["out"].to_pylist() == expected
        del res
        stats = rt.stats()
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
