"""An expensive operand of CASE, COALESCE, AND or OR is computed only for the rows that need it."""
import hashlib
import re

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

N = 3000
S = [None if k % 11 == 0 else f"path/{k % 100}?q={k}" for k in range(N)]
O = [f"known {k}" if k % 7 else None for k in range(N)]
T = pa.table({"k": range(N), "g": [k % 10 for k in range(N)], "s": S, "o": O, "a": ["a" * 1000] * N})


@pytest.fixture(scope="module", params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=700)))
        yield session


def values(session, expression, where="", **options):
    return pa.table(session.sql(f"SELECT {expression} AS x FROM t {where} ORDER BY k").collect(**options))["x"].to_pylist()


def md5(text):
    return None if text is None else hashlib.md5(text.encode()).hexdigest()


def digits(text):
    return None if text is None else re.sub("[0-9]+", "n", text)


DIGITS = "regexp_replace(s, '[0-9]+', 'n', 'g')"


@pytest.mark.parametrize("divisor", [1, 2, 3, 10, 1000, 100_000])
def test_results_for_any_share_of_the_rows(session, divisor):
    for where, rows in (("", range(N)), ("WHERE g < 4", [k for k in range(N) if k % 10 < 4]), ("WHERE k % 500 = 7", range(7, N, 500))):
        taken = f"k % {divisor} = {divisor - 1}"
        assert values(session, f"CASE WHEN {taken} THEN md5(s) ELSE o END", where) == [md5(S[k]) if k % divisor == divisor - 1 else O[k] for k in rows]
        assert values(session, f"CASE WHEN {taken} THEN o ELSE {DIGITS} END", where) == [O[k] if k % divisor == divisor - 1 else digits(S[k]) for k in rows]
        assert values(session, f"CASE WHEN {taken} THEN length({DIGITS}) END", where) == [len(digits(S[k])) if k % divisor == divisor - 1 and S[k] else None for k in rows]
        for op, combine in (("AND", all), ("OR", any)):
            expected = []
            for k in rows:
                first, second = k % divisor == divisor - 1, None if S[k] is None else bool(re.search("/[0-9]*7", S[k]))
                expected.append(first if second is None and first == (op == "OR") else None if second is None else combine((first, second)))
            assert values(session, f"{taken} {op} regexp_matches(s, '/[0-9]*7')", where) == expected
            assert values(session, f"regexp_matches(s, '/[0-9]*7') {op} {taken}", where) == expected


def test_nested_and_repeated_expressions(session):
    nested = values(session, "CASE WHEN g = 1 THEN md5(s) WHEN g = 2 THEN CASE WHEN k > 1500 THEN upper(s) ELSE lower(o) END WHEN regexp_matches(s, '9$') THEN 'nine' ELSE coalesce(o, md5(s)) END")
    assert nested == [md5(S[k]) if k % 10 == 1 else (S[k] and S[k].upper()) if k % 10 == 2 and k > 1500 else O[k] and O[k].lower() if k % 10 == 2 else "nine" if S[k] and S[k][-1] == "9" else O[k] or md5(S[k]) for k in range(N)]
    # The two sides are the same expression of the subquery.
    both = pa.table(session.sql(f"SELECT CASE WHEN g = 0 THEN f ELSE f END AS x FROM (SELECT k, g, {DIGITS} AS f FROM t) q ORDER BY k").collect())["x"].to_pylist()
    assert both == list(map(digits, S))
    for g in (1, 5, 10):
        table = pa.table(session.sql(f"SELECT CASE WHEN g < {g} THEN {DIGITS} ELSE 'none' END AS x, {DIGITS} AS y, CASE WHEN {DIGITS} <> 'path/n?q=n' THEN 'odd' WHEN g < {g} THEN {DIGITS} END AS z FROM t ORDER BY k").collect()).to_pydict()
        assert table == {"x": [digits(S[k]) if k % 10 < g else "none" for k in range(N)], "y": list(map(digits, S)), "z": [digits(S[k]) if k % 10 < g else None for k in range(N)]}


@pytest.mark.parametrize("expression,expected", [
    # A megabyte for each row it is computed for.
    ("length(CASE WHEN k = 1234 THEN repeat(a, 1000) END)", lambda k: 10**6 if k == 1234 else None),
    ("length(CASE WHEN k <> 1234 THEN 'short' ELSE repeat(a, 1000) END)", lambda k: 10**6 if k == 1234 else 5),
    ("length(coalesce(CASE WHEN k <> 1234 THEN 'some' END, repeat(a, 1000)))", lambda k: 10**6 if k == 1234 else 4),
    ("CASE k WHEN 1234 THEN length(repeat(a, 1000)) ELSE 0 END", lambda k: 10**6 if k == 1234 else 0),
    ("CASE WHEN g < 5 THEN 1 WHEN k < 2990 THEN 2 WHEN length(repeat(a, 1000)) > 5 THEN 3 END", lambda k: 1 if k % 10 < 5 else 2 if k < 2990 else 3),
    (f"k = 1234 AND length(replace(a, 'a', '{'b' * 1000}')) = 1000000", lambda k: k == 1234),
    (f"length(replace(a, 'a', '{'b' * 1000}')) <> 1000000 OR k <> 1234", lambda k: k != 1234),
])
def test_other_rows_cost_no_memory(session, expression, expected):
    assert values(session, expression, memory_limit="64 MiB") == [expected(k) for k in range(N)]


def test_an_error_counts_only_in_a_row_that_needs_the_operand(session):
    bad = "CAST(substr(s, 6, 2) AS INTEGER)"  # Fails for the numbers below ten, whose text ends with a question mark.
    assert values(session, f"CASE WHEN k % 100 BETWEEN 40 AND 41 THEN {bad} END") == [k % 100 if k % 100 in (40, 41) and S[k] else None for k in range(N)]
    for expression in (f"CASE WHEN k % 100 = 3 THEN {bad} END", f"CASE WHEN k % 100 <> 3 THEN 1 ELSE {bad} END", f"coalesce(CASE WHEN k % 100 <> 3 THEN 1 END, {bad})",
                       f"k < 7 AND {bad} = 3", f"k >= 7 OR {bad} = 3", f"{bad} = 3 AND k < 7"):
        with pytest.raises(ValueError, match="a string cannot be converted to int32"):
            values(session, expression)
    # The side of AND or OR that decides alone.
    for expression, decided in ((f"k < 0 AND {bad} = 3", False), (f"{bad} = 3 AND k < 0", False), (f"k >= 0 OR {bad} = 3", True), (f"{bad} = 3 OR k >= 0", True)):
        assert values(session, expression) == [decided] * N
