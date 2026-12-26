"""Texts compared with constants in filters and in the conditions of CASE and FILTER, checked against Python."""
import decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TEXT = "abcdefghijklmnopqrstuvwxyz"


def near(length):
    """The text of this length, and all that differ from it in one byte or by one byte at an end."""
    text = TEXT[:length]
    return [text, text + "x", text[:-1], "x" + text, None] + [text[:i] + "X" + text[i + 1:] for i in range(length)]


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session


def column(texts, type_):
    # Offsets and nulls that do not start at a multiple of 8.
    binary = type_ in (pa.binary(), pa.large_binary())
    return pa.array(["skipped"] * 5 + [t.encode() if binary and t is not None else t for t in texts], type_).slice(5)


def run(session, sql, table):
    return pa.table(session.sql(sql, tables={"t": table}).collect()).to_pydict()


@pytest.mark.parametrize("type_", [pa.string(), pa.large_string(), pa.binary(), pa.large_binary()], ids=str)
@pytest.mark.parametrize("length", [0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 20, 26])
def test_texts_that_differ_in_one_byte(session, type_, length):
    texts = near(length) * (1 + 150 // len(near(length)))
    table = pa.table({"s": column(texts, type_), "k": range(len(texts))})
    c = f"'{TEXT[:length]}'" + ("::BLOB" if "binary" in str(type_) else "")
    same = [t == TEXT[:length] for t in texts]
    other = [t is not None and t != TEXT[:length] for t in texts]
    got = run(session, f"SELECT CASE WHEN s = {c} THEN true ELSE false END AS a, CASE WHEN {c} <> s THEN true ELSE false END AS b, "
                       f"CASE WHEN NOT s = {c} THEN true ELSE false END AS c FROM t", table)
    assert got == {"a": same, "b": other, "c": other}
    for where, rows in ((f"s = {c}", [k for k, s in enumerate(same) if s]), (f"{c} <> s", [k for k, o in enumerate(other) if o]),
                        (f"k % 3 = 1 AND s = {c}", [k for k, s in enumerate(same) if s and k % 3 == 1]),
                        (f"k % 40 = 1 AND s <> {c}", [k for k, o in enumerate(other) if o and k % 40 == 1]),
                        (f"s = {c} OR k = 1", [k for k, s in enumerate(same) if s or k == 1]),
                        (f"NOT (s = {c} OR k < 9)", [k for k, o in enumerate(other) if o and k >= 9])):
        assert run(session, f"SELECT k FROM t WHERE {where} ORDER BY k", table)["k"] == rows
    assert run(session, f"SELECT count(*) FILTER (WHERE s = {c}) AS n, sum(k) FILTER (WHERE s <> {c}) AS m FROM t", table) == {
        "n": [sum(same)], "m": [sum(k for k, o in enumerate(other) if o)]}


@pytest.mark.parametrize("chosen", [["a"], ["a", "bc"], ["", "abcd", "abcdefgh", "abcdefghijklmnopq"], [TEXT[i:i + 2] for i in range(8)], [TEXT[i:i + 2] for i in range(9)]])
def test_lists_of_texts(session, chosen):
    pool = [None, "", "a", "b", "bc", "bd", "abcd", "abce", "abcdefgh", "abcdefgi", "abcdefghijklmnopq", "abcdefghijklmnopr", *(TEXT[i:i + 2] for i in range(10))]
    texts = [pool[k * 7 % len(pool)] for k in range(300)]
    table = pa.table({"s": column(texts, pa.string()), "k": range(300)})
    listed = ", ".join(f"'{c}'" for c in chosen)
    inside, outside = [t in chosen for t in texts], [t is not None and t not in chosen for t in texts]
    got = run(session, f"SELECT CASE WHEN s IN ({listed}) THEN true ELSE false END AS a, CASE WHEN s NOT IN ({listed}) THEN true ELSE false END AS b, CASE WHEN s IN ({listed}, NULL) THEN true ELSE false END AS c, "
                       f"CASE WHEN s NOT IN ({listed}, NULL) THEN true ELSE false END AS d, CASE WHEN s IN ({listed}) AND k > 40 THEN true ELSE false END AS e FROM t", table)
    assert got == {"a": inside, "b": outside, "c": inside, "d": [False] * 300, "e": [i and k > 40 for k, i in enumerate(inside)]}
    assert run(session, f"SELECT k FROM t WHERE s IN ({listed}) OR k = 1 ORDER BY k", table)["k"] == [k for k, i in enumerate(inside) if i or k == 1]


def test_case_with_a_text_operand(session):
    texts = [None if k % 7 == 0 else ["AIR", "RAIL", "SHIP", "TRUCK", ""][k % 5] for k in range(500)]
    table = pa.table({"s": column(texts, pa.string()), "o": column([t and t[:3] for t in texts], pa.string()), "n": range(500)})
    got = run(session, "SELECT CASE s WHEN 'AIR' THEN 1 WHEN 'SHIP' THEN n WHEN 'AIR' THEN 3 WHEN '' THEN NULL ELSE -1 END AS a, CASE s WHEN 'RAIL' THEN 'by ' || s WHEN NULL THEN 'never' END AS b, "
                       "CASE s WHEN o THEN 'same' WHEN 'SHIP' THEN s ELSE o END AS c FROM t", table)
    assert got == {"a": [{"AIR": 1, "SHIP": k, "": None}.get(t, -1) for k, t in enumerate(texts)], "b": ["by RAIL" if t == "RAIL" else None for t in texts],
                   "c": [None if t is None else "same" if t == t[:3] else t if t == "SHIP" else t[:3] for t in texts]}


WORDS = ["", "a", "ab", "abc", "abd", *(f"the same start {k:02} and end" for k in range(35))]
ROWS = 1100
# Which word each row has: nearly always the first of the arms, all of them equally often, or mostly none.
SHARES = {"first": lambda k: k % 40 if k % 97 == 0 else 1, "even": lambda k: k * 7 % 40, "nulls": lambda k: k % 40 if k % 19 == 0 else None, "one": lambda k: 1}


@pytest.mark.parametrize("where", ["", "WHERE k % 97 = 5", "WHERE k >= 10"])
@pytest.mark.parametrize("arms", [2, 5, 16, 17, 38])
@pytest.mark.parametrize("share", SHARES)
def test_many_arms(session, share, arms, where):
    picks = [SHARES[share](k) for k in range(ROWS)]
    table = pa.table({"s": column([None if p is None else WORDS[p] for p in picks], pa.string()), "k": range(ROWS), "n": pa.array([None if k % 3 == 0 else k for k in range(ROWS)], pa.int32()),
                      "d": pa.array([decimal.Decimal(k) / 10 for k in range(ROWS)], pa.decimal128(8, 1)), "t": [f"row {k}" for k in range(ROWS)], "one": ["x" if p == 1 else "1" for p in picks]})
    # The first arms are of the words 1, 2 and so on, so that word 0 and the last ones take none.
    results = {"a": (lambda i: str(i), lambda i, k: i, "-1", lambda k: -1), "b": (lambda i: "n" if i % 2 else "k + 1", lambda i, k: k + 1 if i % 2 == 0 else None if k % 3 == 0 else k, "NULL", lambda k: None),
               "c": (lambda i: "t" if i % 2 else f"'arm {i}'", lambda i, k: f"row {k}" if i % 2 else f"arm {i}", "upper(t)", lambda k: f"ROW {k}"),
               "e": (lambda i: "d" if i % 2 else "0.25", lambda i, k: decimal.Decimal(k) / 10 if i % 2 else decimal.Decimal("0.25"), "d", lambda k: decimal.Decimal(k) / 10),
               # Fails in the rows of the first arm.
               "f": (lambda i: "7" if i == 1 else "CAST(one AS INTEGER)", lambda i, k: 7 if i == 1 else 1, "CAST(one AS INTEGER)", lambda k: 1)}
    for start in ("CASE s", "CASE"):
        chosen = [f"{start} " + " ".join(f"WHEN {'s = ' if start == 'CASE' else ''}'{WORDS[i]}' THEN {then(i)}" for i in range(1, arms + 1)) + f" ELSE {other} END AS {name}" for name, (then, _, other, _) in results.items()]
        got = run(session, f"SELECT k, {', '.join(chosen)} FROM t {where} ORDER BY k", table)
        rows = [k for k in range(ROWS) if not where or (k % 97 == 5 if "%" in where else k >= 10)]
        assert got["k"] == rows
        for name, (_, taken, _, other) in results.items():
            assert got[name] == [taken(picks[k], k) if picks[k] and picks[k] <= arms else other(k) for k in rows], (start, name)


def test_arms_with_other_conditions(session):
    texts = [None if k % 11 == 0 else WORDS[k % 6] for k in range(ROWS)]
    table = pa.table({"s": column(texts, pa.string()), "k": range(ROWS), "i": pa.array([None if k % 5 == 0 else k % 9 for k in range(ROWS)], pa.int32())})
    arms = [("s IN ('a', 'ab') AND i > 6", lambda s, i, k: s in ("a", "ab") and i is not None and i > 6), ("NOT (s = 'abc' OR i < 8)", lambda s, i, k: s is not None and s != "abc" and i is not None and i >= 8),
            ("i = 3 OR s NOT IN ('', 'abd', 'a')", lambda s, i, k: i == 3 or s is not None and s not in ("", "abd", "a")), ("i IS NULL AND s IS NOT NULL", lambda s, i, k: i is None and s is not None),
            ("k % 7 = 0", lambda s, i, k: k % 7 == 0), ("s = ''", lambda s, i, k: s == ""), ("s IS NULL", lambda s, i, k: s is None), ("k BETWEEN 500 AND 700", lambda s, i, k: 500 <= k <= 700)]
    expected = [next((n for n, (_, holds) in enumerate(arms) if holds(texts[k], table["i"][k].as_py(), k)), None) for k in range(ROWS)]
    assert set(expected) == {*range(8), None}
    assert run(session, f"SELECT CASE {' '.join(f'WHEN {c} THEN {n}' for n, (c, _) in enumerate(arms))} END AS x FROM t ORDER BY k", table)["x"] == expected
