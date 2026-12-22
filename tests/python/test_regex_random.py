# SPDX-License-Identifier: MIT
"""Random regular expressions and replacements, compared with DuckDB."""
import random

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
