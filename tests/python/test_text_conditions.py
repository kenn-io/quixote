"""Texts compared with constants in filters and in the conditions of CASE and FILTER, checked against Python."""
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
    for where, rows in ((f"s = {c} OR k = 1", [k for k, s in enumerate(same) if s or k == 1]),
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
