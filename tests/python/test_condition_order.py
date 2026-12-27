# SPDX-License-Identifier: MIT
"""Simple conditions of a WHERE can run before a costly one, and the statistics of a file count for all of them. Neither the
answer nor an error may depend on how they are written: an error counts only for a row that all the other conditions
let through."""
import itertools
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS, GROUP = 4000, 500
TABLE = pa.table({
    "id": pa.array(range(ROWS), pa.int64()),
    "digits": [str(i) if i % 5 else "none" for i in range(ROWS)],
    "words": [None if i % 11 == 0 else ("special foxes", "quick requests", "Special deposits")[i % 3] for i in range(ROWS)],
    "mode": [("AIR", "RAIL", "SHIP", "TRUCK")[i % 4] for i in range(ROWS)],
})


@pytest.fixture(scope="module", params=["memory", "stream", "dictionary", "plain"])
def table(request, tmp_path_factory):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        if request.param in ("memory", "stream"):
            session.register("t", TABLE)
        elif not os.environ.get("QUIXOTE_TEST_PARQUET"):
            pytest.skip("requires the optional Parquet component")
        else:
            path = tmp_path_factory.mktemp("order") / "t.parquet"
            pq.write_table(TABLE, path, row_group_size=GROUP, use_dictionary=request.param == "dictionary")
            session.register("t", path)
        # The rows of a subquery with a limit reach the filter through a channel.
        source = f"(SELECT * FROM t LIMIT {ROWS}) t" if request.param == "stream" else "t"
        yield lambda where, select="id": pa.table(session.sql(f"SELECT {select} FROM {source} WHERE {where} ORDER BY 1").collect())


def test_the_answer_does_not_depend_on_the_order(table):
    conditions = {
        "regexp_matches(words, 's[a-z]+ [fd]')": lambda row: row["words"] == "special foxes",
        "id % 100 < 60": lambda row: row["id"] % 100 < 60,
        "upper(mode) LIKE '%AI%'": lambda row: "AI" in row["mode"],
        "words LIKE '%foxes%'": lambda row: row["words"] is not None and "foxes" in row["words"],
        "id > 700": lambda row: row["id"] > 700,
        "mode <> 'AIR'": lambda row: row["mode"] != "AIR",
    }
    rows = TABLE.to_pylist()
    for chosen in itertools.permutations(conditions, 3):
        expected = [row["id"] for row in rows if all(conditions[c](row) for c in chosen)]
        assert table(" AND ".join(chosen))["id"].to_pylist() == expected, chosen


@pytest.mark.parametrize("where, rows", [
    # The first condition keeps the texts away that are no numbers.
    ("digits <> 'none' AND CAST(digits AS INTEGER) < 3", [1, 2]),
    ("regexp_matches(digits, '^[0-9]+$') AND CAST(digits AS INTEGER) < 3", [1, 2]),
    ("length(digits) <> 4 AND CAST(digits AS INTEGER) < 3 AND id > 1", [2]),
    ("regexp_matches(digits, '^[0-9]+$') AND CAST(digits AS INTEGER) < 12 AND mode = 'SHIP' AND id > 1", [2, 6]),
    # So does one after the cast, whether it is cheap or not.
    ("CAST(digits AS INTEGER) < 3 AND digits <> 'none'", [1, 2]),
    ("CAST(digits AS INTEGER) < 3 AND id < 0", []),
    ("regexp_matches(words, 'x') AND id < 0 AND CAST(digits AS INTEGER) < 3", []),
    ("id >= 0 AND CAST(digits AS INTEGER) < 3 AND regexp_matches(digits, '^[0-9]+$') AND mode = 'RAIL'", [1]),
    ("CAST(digits AS INTEGER) < 3 AND 10 // (id % 5) > 4 AND digits <> 'none' AND id % 5 > 0", [1, 2]),
    # And one that could fail itself.
    ("CAST(digits AS INTEGER) < 3 AND 10 // (id + 1) < 0", []),
    ("10 // (id + 1) < 0 AND CAST(digits AS INTEGER) < 3", []),
    ("CAST(digits AS INTEGER) < 3 AND 10 // (id % 5) > 4", None),
    ("CAST(digits AS INTEGER) < 3 AND mode <> 'AIR'", None),
    ("id < 5 AND upper(mode) <> 'AIR' AND CAST(digits AS INTEGER) < 3", [1, 2]),
])
def test_an_error_needs_a_row_that_no_other_condition_drops(table, where, rows):
    if rows is None:
        with pytest.raises(ValueError, match="(?i)cast|convert|integer"):
            table(where)
    else:
        assert table(where)["id"].to_pylist() == rows


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("costly", ["regexp_matches(words, 'spec[a-z]+ f')", "upper(mode) = 'RAIL'", "length(words) > 3"])
def test_statistics_count_behind_a_costly_condition(tmp_path, costly):
    path = tmp_path / "t.parquet"
    pq.write_table(TABLE, path, row_group_size=GROUP)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        for where in (f"{costly} AND id < 600", f"id < 600 AND {costly}"):
            result = session.sql(f"SELECT count(*) FROM t WHERE {where}").collect(profile=True)
            assert sum(op["row_groups_pruned"] for op in result.profile.operators) == ROWS // GROUP - 2, where


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_pages_are_left_out_behind_a_costly_condition(tmp_path):
    path = tmp_path / "t.parquet"
    pq.write_table(TABLE, path, data_page_size=1000, write_batch_size=100, write_page_index=True, use_dictionary=False)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", path)

        def pruned(where):
            result = session.sql(f"SELECT count(*), sum(id) FROM t WHERE {where}").collect(profile=True)
            assert pa.table(result).to_pylist() == [{"count(*)": 600, "sum(id)": 600 * 599 // 2}]
            return sum(op["pages_pruned"] for op in result.profile.operators)

        first = pruned("id < 600 AND length(mode) > 2")
        assert first > 0
        assert pruned("length(mode) > 2 AND id < 600") == first
