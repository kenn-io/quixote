# SPDX-License-Identifier: MIT
"""Random regular expressions and replacements, compared with DuckDB."""
import random
import re

import duckdb
import pyarrow as pa
import pytest

import quixote as qe

LETTERS = ["a", "b", "c", "x", "A", "K", "k", "\u212a", "s", "\u017f", "0", "7", " ", "\n", "_", "-", ".", "é", "É", "и", "ß", "😀", "\t"]


def _pattern(state, depth=2):
    def literal():
        letter = state.choice(LETTERS)
        return "\\" + letter if letter in ".-" else letter

    def symbol():
        if state.random() < 0.4:
            return state.choice([".", r"\d", r"\w", r"\s", r"\D", r"\W", r"\S"])
        items = state.choices(["a-c", "x", "0-9", "é", "и-я", "A-Z", r"\d", r"\s", "k", "_", r"\-", "😀-😂"], k=state.randint(1, 3))
        return "[" + "^" * (state.random() < 0.3) + "".join(items) + "]"

    def atom():
        kind = state.random()
        if kind < 0.6 or not depth:
            return literal() if state.random() < 0.55 else symbol()
        if kind < 0.9:
            # A group without text comes from the capturing form only. DuckDB
            # finds no match for some patterns with (?:), such as x(?:) in "x".
            inner = _pattern(state, depth - 1)
            return state.choice(["(", "(?:", "(?i:"] if inner else ["("]) + inner + ")"
        return state.choice("^$")

    def repeated():
        suffix = state.choice(["*", "+", "?", "{2}", "{1,3}", "{0,2}", "{2,}"]) if state.random() < 0.4 else ""
        return atom() + suffix + ("?" if suffix and state.random() < 0.3 else "")

    branches = state.choice([1, 1, 1, 2, 3])
    return "|".join("".join(repeated() for _ in range(state.randint(0, 4))) for _ in range(branches))


@pytest.mark.parametrize("seed", range(4))
def test_many_texts_match_duckdb(seed):
    # After some text the matcher goes on with a table of states.
    state = random.Random(100 + seed)
    fixed = ["", "abc", "^abc", "x$", "^$", "é", "a\nb", "ab|cx", "[a-c]+x", ".*a.*b", "(?s).*a.*b$", "(?i)sk", "(?i)s+k", "(?m)^a", "(?m)b$",
             "(?m)^$", "(?m)$\n^a", "(?m)$^", "(?m)b\n$^", "a$|^b", "[ab]*a[ab]{12}", r"\d+ ", "и+[^a]", "(?i)^k|s$"]
    values = [None if state.random() < 0.02 else "".join(state.choices(LETTERS if i % 3 else ["a", "b", "\n"], k=state.choice([0, 1, 2, 3, 5, 8, 20, 60])))
              for i in range(1500)]
    source = pa.record_batch({"s": pa.array(values, pa.string())})
    found = 0
    with duckdb.connect() as db, qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        db.register("src", source)
        for case in range(110):
            pattern = fixed[case] if case < len(fixed) else state.choice(["", "", "(?i)", "(?m)", "(?s)"]) + _pattern(state)
            s = qe.col("s")
            for sql, expression in (("regexp_matches(s, $1)", lambda: s.regexp_like(pattern)), ("regexp_extract(s, $1)", lambda: s.regexp_extract(pattern, 0)),
                                    ("regexp_replace(s, $1, '-')", lambda: s.regexp_replace(pattern, "-"))):
                expected = [row[0] for row in db.execute(f"SELECT {sql} FROM src", [pattern]).fetchall()]
                actual = pa.table(session.from_arrow(source).select(expression().alias("r")).collect())["r"].to_pylist()
                assert actual == expected, (sql, pattern)
            found += 0 < sum(map(bool, pa.table(session.from_arrow(source).select(s.regexp_like(pattern).alias("r")).collect())["r"].to_pylist())) < 1400
    assert found > 40


@pytest.mark.parametrize("seed", range(3))
def test_word_boundaries_match_duckdb(seed):
    r"""A \b lies between one of A-Z, a-z, 0-9 and _, and anything else. Other letters, such as é, are not part of a word."""
    state = random.Random(200 + seed)
    fixed = [r"\b", r"\ba", r"a\b", r"\bab\b", r"\b\w+\b", r"\bé", r"é\b", r"a\bé", r"\b7\b", r"_\b", r"(?i)\bAB\b", r"\b\b", r"(\b)a", r"(?m)^\b", r"\b$",
             r"^\ba", r"\b^a", r"\bab|\b7", r".*\ba\b.*", r"\W\b\w", r"(\ba| )+\b", r"[a-c]*\b[a-c]", r"(?m)\n\b", r"\b(\w+)\b.*\b\w+$", r"\bcx",
             r"\b*a", r"(\b){2}a", r"a\b?"]
    values = [None if state.random() < 0.02 else "".join(state.choices(LETTERS if i % 3 else ["a", "b", " ", "é", "7"], k=state.choice([0, 1, 2, 3, 5, 8, 20, 60])))
              for i in range(1200)]
    source = pa.table({"s": pa.array(values, pa.string())})
    with duckdb.connect() as db, qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        db.register("src", source)
        session.register("src", source)
        for case in range(70):
            if case < len(fixed):
                pattern = fixed[case]
            else:
                parts = [_pattern(state, 1) for _ in range(state.randint(1, 3))]
                parts = [f"({part})" if "|" in part else part for part in parts]
                pattern = state.choice(["", "(?i)", "(?m)", "(?s)"]) + r"\b".join([*parts, ""] if state.random() < 0.5 else ["", *parts])
            for call in ("regexp_matches(s, {})", "regexp_extract(s, {})", "regexp_replace(s, {}, '-')", r"regexp_replace(s, {}, '<\0>', 'g')"):
                query = f"SELECT {call.format(chr(39) + pattern + chr(39))} AS r FROM src"
                expected = [row[0] for row in db.execute(query).fetchall()]
                assert pa.table(session.sql(query).collect())["r"].to_pylist() == expected, query


@pytest.mark.parametrize("pattern", [r"\B", r"a\Bb", r"[\b]"])
def test_what_is_no_word_boundary(pattern):
    with qe.Session() as session, pytest.raises(ValueError, match="unsupported escape"):
        session.sql(f"SELECT regexp_matches('ab', '{pattern}')").collect()


def test_a_pattern_with_too_many_states():
    # Which of the last 15 letters were an a makes a state each. The table is full at some point, or, with the
    # small limit, there is no memory for more of it. The answers come without it then.
    state = random.Random(5)
    values = ["".join(state.choices("ab", k=60)) + state.choice(["c", ""]) for _ in range(3000)]
    pattern = "[ab]*a[ab]{14}c"
    expected = [re.search(pattern, value) is not None for value in values]
    assert 500 < sum(expected) < 1000
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        for limit in ("64 MiB", "64 KiB"):
            source = session.from_arrow(pa.record_batch({"s": values}))
            result = source.select(qe.col("s").regexp_like(pattern).alias("r")).collect(memory_limit=limit)
            assert pa.table(result)["r"].to_pylist() == expected, limit
        assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("pattern", ["[a-c]+x|K$", "(?i)(sk|ab|[xé]7)+", "(?m)^a.*b$", "[ab]*a[ab]{9}", "[a-cx]+ [07]", "и|😀.*a"])
def test_threads_share_a_table(pattern):
    state = random.Random(17)
    values = ["".join(state.choices(LETTERS if i % 2 else ["a", "b"], k=state.randint(0, 40))) for i in range(500)]
    matches = [re.search(pattern, value) is not None for value in values]
    # A thread for each 32,768 rows.
    chunks = 8 * 32768 // len(values) + 1
    table = pa.table({"id": range(len(values) * chunks), "s": pa.chunked_array([pa.array(values, pa.string())] * chunks)})
    expected = table.filter(pa.chunked_array([pa.array(matches)] * chunks))["id"].combine_chunks()
    with qe.Runtime(cpu_threads=8) as rt, qe.Session(rt) as session:
        session.register("t", table)
        for _ in range(3):  # Each execution fills a table of its own.
            where = f"regexp_matches(s, '{pattern}')"
            counted = pa.table(session.sql(f"SELECT count(*) AS n FROM t WHERE {where}").collect(max_contexts=8))
            assert counted["n"].to_pylist() == [len(expected)]
            found = pa.table(session.sql(f"SELECT id FROM t WHERE {where} ORDER BY id").collect(max_contexts=8))
            assert found["id"].combine_chunks().equals(expected)
        assert rt.stats()["working_live_bytes"] == 0


def test_a_table_leaves_the_memory_to_the_query():
    # The first text is long enough for the table to pay. The columns after the pattern need most of the memory.
    state = random.Random(5)
    values = ["".join(state.choices("ab", k=9000))] + ["".join(state.choices("ab", k=60)) for _ in range(3000)]
    s = qe.col("s")
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        def answer(pattern, limit):
            source = session.from_arrow(pa.record_batch({"s": values}))
            columns = [s.regexp_like(pattern).alias("r")] + [s.upper().alias(f"c{i}") for i in range(8)]
            return pa.table(source.select(*columns).collect(memory_limit=limit))["r"].to_pylist()

        too_little, enough = 2**16, 2**26
        while enough - too_little > 2**12:
            limit = (too_little + enough) // 2
            try:
                answer("no pattern", limit)
                enough = limit
            except MemoryError:
                too_little = limit
        # A thirty-second for the table, and a little for the threads of the matcher.
        expected = [re.search("[ab]*a[ab]{14}b", value) is not None for value in values]
        assert answer("[ab]*a[ab]{14}b", enough + enough // 32 + 2**15) == expected


@pytest.mark.parametrize("seed", range(4))
def test_random_patterns_match_duckdb(seed):
    state = random.Random(seed)
    counts = {"same": 0, "changed": 0, "rejected": 0}
    with duckdb.connect() as db, qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        for case in range(120):
            if case % 20 == 0:
                values = ["", "a", "\n", None] + ["".join(state.choices(LETTERS, k=state.choice([1, 2, 3, 5, 8, 20, 60]))) for _ in range(20)]
                source = pa.record_batch({"s": pa.array(values, pa.string())})
                db.execute("CREATE OR REPLACE TABLE src (s VARCHAR)")
                db.executemany("INSERT INTO src VALUES (?)", [[v] for v in values])
            pattern = state.choice(["", "", "", "(?i)", "(?m)", "(?s)"]) + _pattern(state)
            if case % 10 == 9:
                at = state.randint(0, len(pattern))
                pattern = pattern[:at] + state.choice(["(", ")", "[", "*", "+", "{1001}", "(?=a)", "(?<!a)"]) + pattern[at:]
            rewrite = "".join(state.choices(["-", "", r"\1", r"\2", r"\0", "<", "é", r"\\"], k=state.randint(0, 3)))
            group = state.choice([0, 1, 2])
            s = qe.col("s")
            for sql, parameters, expression in (
                    ("regexp_matches(s, $1)", [pattern], lambda: s.regexp_like(pattern)),
                    ("regexp_extract(s, $1, $2)", [pattern, group], lambda: s.regexp_extract(pattern, group)),
                    ("regexp_replace(s, $1, $2)", [pattern, rewrite], lambda: s.regexp_replace(pattern, rewrite)),
                    ("regexp_replace(s, $1, $2, 'g')", [pattern, rewrite], lambda: s.regexp_replace(pattern, rewrite, replace_all=True))):
                try:
                    expected = [row[0] for row in db.execute(f"SELECT {sql} FROM src", parameters).fetchall()]
                except duckdb.Error:
                    with pytest.raises(ValueError):
                        session.from_arrow(source).select(expression().alias("r")).collect()
                    counts["rejected"] += 1
                    continue
                try:
                    actual = pa.table(session.from_arrow(source).select(expression().alias("r")).collect())["r"].to_pylist()
                except ValueError as error:
                    # The binder is stricter about braces that are no repeat count.
                    assert "repeat" in str(error), (pattern, str(error))
                    counts["rejected"] += 1
                    continue
                assert actual == expected, (sql, pattern, rewrite, group)
                counts["same"] += 1
                counts["changed"] += "replace" in sql and actual != values
    # The patterns must reach the matcher and find something.
    assert counts["same"] > 300 and counts["changed"] > 80 and counts["rejected"] > 10, counts
