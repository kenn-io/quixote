# SPDX-License-Identifier: MIT
"""The first rows of a filtered Arrow table with long texts need only the memory of a few small steps. Texts that come as the numbers of
dictionary entries take large steps, but all others are copied behind a filter, and a step must not have too many of them."""
import random

import pyarrow as pa
import pytest

import quixote as qe

ROWS = 80_000


@pytest.fixture(scope="module")
def columns():
    numbers = random.Random(1)
    words = ["x" * numbers.randrange(300, 500) + str(k) for k in range(300)]
    entries = pa.array([numbers.randrange(300) for _ in range(ROWS)], pa.int32())
    dictionary = pa.DictionaryArray.from_arrays(entries, pa.array(words))
    return {
        "dictionary": dictionary,
        "plain": dictionary.cast(pa.string()),
        "views": pa.DictionaryArray.from_arrays(entries, pa.array(words, pa.string_view())),
    }


@pytest.mark.parametrize("mebibytes", [3, 16])
@pytest.mark.parametrize("first, second", [("plain", "plain"), ("dictionary", "plain"), ("views", "views"), ("dictionary", "dictionary")])
def test_first_rows_behind_a_filter(columns, first, second, mebibytes):
    places = list(range(ROWS))
    table = pa.table({"i": places, "v": [place * 7919 % 1000 for place in places], "d": columns[first], "e": columns[second]})
    with qe.Runtime(cpu_threads=4) as runtime, qe.Session(runtime, query_memory_limit=mebibytes << 20) as session:
        session.register("t", session.from_arrow(table))
        got = pa.table(session.sql("SELECT i, d, e FROM t WHERE i % 2 = 1 ORDER BY v, i LIMIT 40").collect())
    wanted = sorted((place * 7919 % 1000, place) for place in places if place % 2)[:40]
    assert got["i"].to_pylist() == [place for _, place in wanted]
    plain = columns["plain"]
    assert got["d"].to_pylist() == got["e"].to_pylist() == [plain[place].as_py() for _, place in wanted]
