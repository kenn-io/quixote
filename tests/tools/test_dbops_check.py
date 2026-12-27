"""check.py of benchmarks/dbops has to notice wrong answers: it compares sums over all rows, not the rows."""
from __future__ import annotations

from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from benchmarks.dbops.check import difference  # noqa: E402
from benchmarks.dbops.spec import ALL_DATA_SETS, QUERIES, SIZES, data_sets, queries_of  # noqa: E402


@pytest.fixture
def con():
    with duckdb.connect(":memory:", config={"threads": "2"}) as con:
        con.execute("""CREATE TABLE g AS SELECT 'id' || i % 5 AS id1, 'id' || i % 7 AS id2, 'id' || i % 97 AS id3,
                       (i % 5)::INT AS id4, (i % 7)::INT AS id5, (i % 97)::INT AS id6, (i * i % 11 % 5 + i % 5 % 2 + 1)::INT AS v1,
                       (i * 13 % 15 + 1)::INT AS v2, (i * 7919 % 10007) / 100.0::DOUBLE AS v3 FROM range(2000) AS r(i)""")
        yield con


def problem(con, tmp_path: Path, query: str, change: str) -> str | None:
    """What the check says of an answer after `change`, which reads the right one from `a`."""
    con.execute(f"CREATE OR REPLACE TEMP TABLE a AS {QUERIES[query].sql}")
    path = tmp_path / "answer.parquet"
    con.execute(f"COPY ({change}) TO '{path}' (FORMAT parquet)")
    return difference(con, QUERIES[query], f"read_parquet('{path}')")


# Sums of integers are HUGEINT in DuckDB, which Parquet cannot hold.
G1, G3 = "id1, v1::BIGINT AS v1", "id3, v1::BIGINT AS v1, v3"


@pytest.mark.parametrize("query, right", [("g1", f"SELECT {G1} FROM a"), ("g3", f"SELECT {G3} FROM a ORDER BY random()"),
                                          ("g8", "SELECT * FROM a ORDER BY v3"), ("g10", "SELECT * FROM a")])
def test_right_answers_pass_in_any_order(con, tmp_path, query, right):
    assert problem(con, tmp_path, query, right) is None


@pytest.mark.parametrize("query, change, said", [
    ("g1", f"SELECT {G1} FROM a WHERE id1 <> 'id3'", "4 rows, not 5"),
    ("g1", "SELECT id1, (v1 + CASE id1 WHEN 'id3' THEN 1 ELSE 0 END)::BIGINT AS v1 FROM a", "other keys, integers or texts"),
    ("g1", "SELECT CASE id1 WHEN 'id3' THEN 'id9' ELSE id1 END AS id1, v1::BIGINT AS v1 FROM a", "other keys, integers or texts"),
    # The same numbers, but two of them beside the key of the other.
    ("g1", """SELECT id1, (CASE id1 WHEN 'id0' THEN (SELECT v1 FROM a WHERE id1 = 'id1') WHEN 'id1' THEN (SELECT v1 FROM a WHERE id1 = 'id0')
              ELSE v1 END)::BIGINT AS v1 FROM a""", "other keys, integers or texts"),
    ("g3", """SELECT id3, v1::BIGINT AS v1, CASE id3 WHEN 'id0' THEN (SELECT v3 FROM a WHERE id3 = 'id1')
              WHEN 'id1' THEN (SELECT v3 FROM a WHERE id3 = 'id0') ELSE v3 END AS v3 FROM a""", "other fractions"),
    ("g3", "SELECT id3, v1::BIGINT AS v1, CASE id3 WHEN 'id0' THEN v3 + 0.001 ELSE v3 END AS v3 FROM a", "other fractions"),
    ("g3", "SELECT id3, v1::BIGINT AS v1, CASE WHEN id3 <> 'id0' THEN v3 END AS v3 FROM a", "other fractions"),
    ("g3", "SELECT id3, v1::DOUBLE AS v1, v3 FROM a", "column v1 is DOUBLE"),
    ("g3", "SELECT id3, v3 FROM a", "2 columns, not 3"),
    ("g8", "SELECT id6, CASE WHEN row_number() OVER (ORDER BY id6, v3) = 1 THEN v3 - 1 ELSE v3 END AS v3 FROM a", "other fractions"),
])
def test_wrong_answers_are_noticed(con, tmp_path, query, change, said):
    assert said in (problem(con, tmp_path, query, change) or "nothing")


def test_undefined_values_may_be_null_or_nan(con, tmp_path):
    con.execute("CREATE OR REPLACE TABLE g AS SELECT * FROM g WHERE id4 * 100 + id5 <> 302 OR v3 = 0")
    con.execute("INSERT INTO g SELECT 'id9', 'id9', 'id999', 9, 9, 999, 1, 1, 5.0")  # One row: no deviation.
    for undefined in ("NULL", "'nan'"):
        change = f"SELECT id4, id5, middle, CASE id4 WHEN 9 THEN {undefined}::DOUBLE ELSE deviation END AS deviation FROM a"
        assert problem(con, tmp_path, "g6", change) is None
    zero = "SELECT id4, id5, middle, coalesce(deviation, 0) AS deviation FROM a"
    assert "other fractions" in (problem(con, tmp_path, "g6", zero) or "nothing")


def test_each_size_has_eight_sets_with_names_of_their_own():
    for rows in SIZES:
        assert len({data.name for data in data_sets(rows)}) == 8
    assert ALL_DATA_SETS["grouping-1e7-k100-nulls5"].nulls == 5
    assert [q.id for q in queries_of("join")] == ["j1", "j2", "j3", "j4", "j5"]
