# SPDX-License-Identifier: MIT
"""Behavioral tests for regex anchored, ASCII self-loop, and zero-copy replace paths."""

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


@pytest.mark.parametrize(
    "pattern, values",
    [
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
