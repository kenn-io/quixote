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
