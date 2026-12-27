# SPDX-License-Identifier: MIT
"""Conditions that the statistics of a Parquet file settle: a condition that holds for every row needs no look at the
column, and one that no row of a row group meets skips the row group. Also for the first characters of a text."""
import datetime as dt
import math
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from parquet_footer import MAX, MIN, NULL_COUNT, edit_statistics
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS, GROUP = 2000, 250


def ask(session, query):
    result = session.sql(query).collect(profile=True)
    scans = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
    return pa.table(result), sum(op["pages_total"] for op in scans), sum(op["row_groups_pruned"] for op in scans)


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    r = random.Random(11)
    start = dt.date(2020, 1, 1)
    group = [i // GROUP for i in range(ROWS)]
    table = pa.table({
        "id": pa.array(range(ROWS), pa.int64()),
        "clerk": [f"Clerk#{r.randint(1, 999):09d}" for _ in range(ROWS)],
        "city": [f"é😀{g}-{r.choice('abc')}" for g in group],
        "code": [f"{10 + g}-{r.randint(0, 99)}" for g in group],
        "mixed": [r.choice(["", "a", "ab", "abc", "abd", "é", "éa", "😀", "zz"]) for _ in range(ROWS)],
        "holes": [None if r.random() < .1 else f"x{r.randint(0, 9)}" for _ in range(ROWS)],
        "one": [f"c{g % 2}" for g in group],
        "day": [start + dt.timedelta(days=i // 10) for i in range(ROWS)],
        "price": pa.array([r.randint(100, 900) for _ in range(ROWS)], pa.decimal128(9, 2)),
        "ratio": [math.nan if i == 700 else r.random() for i in range(ROWS)],
        "flag": [True] * ROWS,
    }, schema=pa.schema([pa.field("id", pa.int64(), nullable=False), ("clerk", pa.string()), ("city", pa.string()),
                         ("code", pa.string()), ("mixed", pa.string()), ("holes", pa.string()), ("one", pa.string()),
                         ("day", pa.date32()), ("price", pa.decimal128(9, 2)), ("ratio", pa.float64()), ("flag", pa.bool_())]))
    folder = tmp_path_factory.mktemp("settled")
    pq.write_table(table, folder / "t.parquet", row_group_size=GROUP)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("memory", table)
        session.register("t", folder / "t.parquet")
        yield session


# Every row meets these, and the statistics show it.
HOLDS = ["substr(clerk, 7, 3) = '000'", "substr(clerk, 1, 5) = 'Clerk'", "substr(clerk, 1, 6) IN ('x', 'Clerk#')",
         "left(clerk, 5) = 'Clerk'", "left(clerk, 5) <> 'clerk'", "clerk LIKE 'Clerk#%'", "starts_with(clerk, 'Clerk')",
         "clerk >= 'Clerk'", "clerk BETWEEN 'A' AND 'D'", "substr(clerk, 3, 2) BETWEEN 'aa' AND 'zz'", "substr(city, 1, 2) = 'é😀'",
         "substr(city, 2, 1) = '😀'", "substring(clerk FROM 1 FOR 1) = 'C'", "clerk IS NOT NULL", "id >= 0", "id < 2000", "-1 < id",
         "id <> 5000", "NOT id = 5000", "id >= 0 AND clerk > 'A'", "id < 100 OR id >= 100 OR id < 9999", "one IN ('c0', 'c1', 'c2')",
         "day >= DATE '2020-01-01'", "day BETWEEN DATE '2020-01-01' AND DATE '2020-12-31'", "price > 99.5", "price <> 1000",
         "NOT (id < 0)", "clerk NOT LIKE 'D%'", "substr(clerk, 1, 0) = ''", "left(clerk, 0) = ''"]
# No row meets these.
NEVER = ["substr(clerk, 7, 3) = '001'", "left(clerk, 2) = 'cl'", "substr(clerk, 7, 3) IN ('1', '01')", "clerk NOT LIKE 'Clerk%'",
         "NOT starts_with(clerk, 'C')", "substr(city, 2, 1) = 'é'", "one NOT IN ('c0', 'c1')", "substr(clerk, 1, 5) < 'Clerk'",
         "left(code, 2) = '19'", "left(code, 1) > '1'"]


def test_a_condition_that_always_holds_does_not_read_its_column(session):
    _, plain, _ = ask(session, "SELECT sum(price) FROM t")
    for condition in HOLDS:
        answer, pages, _ = ask(session, f"SELECT count(*) AS n FROM t WHERE {condition}")
        assert (answer["n"].to_pylist(), pages) == ([ROWS], 0), condition
        assert ask(session, f"SELECT sum(price) FROM t WHERE {condition}")[1] == plain, condition
    # The other part of the condition is still tested.
    answer, _, _ = ask(session, "SELECT count(*) AS n FROM t WHERE id >= 0 AND substr(clerk, 7, 3) = '000' AND id % 2 = 0")
    assert answer["n"].to_pylist() == [ROWS // 2]


def test_a_condition_on_a_part_of_a_text_skips_row_groups(session):
    groups = ROWS // GROUP
    for condition in NEVER:
        assert ask(session, f"SELECT count(*) AS n FROM t WHERE {condition}")[1:] == (0, groups), condition
    for condition, skipped in (("left(code, 2) = '12'", groups - 1), ("substr(code, 1, 2) IN ('11', '16')", groups - 2),
                               ("substr(code, 2, 1) = '3'", groups - 1), ("one NOT IN ('c1')", groups // 2)):
        # A sum needs the rows. The footer could answer `count(*)` for a row group in which the condition holds.
        assert ask(session, f"SELECT sum(id) AS n FROM t WHERE {condition}")[2] == skipped, condition


def test_a_condition_only_has_to_hold_where_the_others_leave_rows(session):
    def pages(condition):
        answer, pages, skipped = ask(session, f"SELECT sum(id) AS n FROM t WHERE {condition}")
        assert answer.equals(ask(session, f"SELECT sum(id) AS n FROM memory WHERE {condition}")[0]), condition
        return pages, skipped

    one, groups = pages("id >= 1750 AND id <> 1800")[0], ROWS // GROUP
    assert one > 0
    # In the last row group all codes begin with 17, and in the others none does.
    assert pages("id >= 1750 AND left(code, 2) = '17' AND id <> 1800") == (one, groups - 1)
    assert pages("id >= 1750 AND substr(code, 1, 2) IN ('17', '18') AND id <> 1800") == (one, groups - 1)
    # One of two conditions that exclude the same row groups has to stay, and so has each of two that exclude different ones.
    assert pages("id >= 1750 AND left(code, 2) = '17'")[1] == groups - 1
    assert pages("id >= 500 AND id < 1000")[1] == pages("left(code, 2) >= '12' AND id < 1000")[1] == groups - 2


def test_conditions_over_files_where_only_one_settles_them(tmp_path):
    for i, text in enumerate(["ax", "ay", None]):
        pq.write_table(pa.table({"s": pa.array([text, "az" if text else None] * 5, pa.string()), "n": [i] * 10}), tmp_path / f"{i}.parquet")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("two", [tmp_path / "0.parquet", tmp_path / "1.parquet"])
        session.register("all_files", [tmp_path / f"{i}.parquet" for i in range(3)])
        for table, rows in (("two", 20), ("all_files", 20)):
            for condition in ("left(s, 1) = 'a'", "s LIKE 'a%'", "s >= 'a'", "s IS NOT NULL"):
                answer, pages, _ = ask(session, f"SELECT count(n + 0) AS n FROM {table} WHERE {condition}")
                assert answer["n"].to_pylist() == [rows], (table, condition)
                assert pages == (2 if table == "two" else 4), (table, condition)  # Those of `n`, and of `s` if it is read.


@pytest.mark.parametrize("values, low, high, settled, unsettled", [
    # Bounds that a writer has cut. The last character of the upper one is then the next one.
    (["Clerk 1", "Clerk 2"], b"Cle", b"Clf", ["left(s, 2) = 'Cl'", "substr(s, 2, 1) = 'l'"],
     ["left(s, 3) = 'Cle'", "substr(s, 3, 1) = 'e'", "substr(s, 3, 1) < 'f'", "substr(s, 7) = '1'"]),
    # The upper bound is no text, so its first character says nothing. The reader may have to report such a text.
    (["a", "é"], b"a", b"\xc3\xff", [], ["left(s, 1) = 'é'", "left(s, 1) > 'b'", "left(s, 1) >= 'a'", "s >= 'a'"]),
    # Bounds in the wrong order mean nothing.
    (["ab", "bc"], b"az", b"aa", [], ["left(s, 1) = 'a'", "left(s, 1) = 'b'", "substr(s, 2, 1) = 'b'", "s >= 'a'", "s LIKE 'a%'",
                                      "s NOT LIKE 'a%'", "left(s, 1) LIKE 'a%'", "left(s, 1) NOT LIKE 'a%'", "s < 'b'", "s <= 'az'"]),
])
def test_unusual_bounds(tmp_path, values, low, high, settled, unsettled):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"s": values}), path, use_dictionary=False)
    edit_statistics(path, "s", lambda statistics, group: statistics.update({MIN: low, MAX: high}))
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        session.register("memory", pa.table({"s": values}))
        for condition in settled + unsettled:
            answer, pages, _ = ask(session, f"SELECT count(*) AS n FROM t WHERE {condition}")
            assert answer.equals(ask(session, f"SELECT count(*) AS n FROM memory WHERE {condition}")[0]), condition
            assert (pages == 0) == (condition in settled), condition


@pytest.mark.parametrize("kind, fits, too_large", [(pa.int8(), 127, 128), (pa.uint16(), 65535, 65536), (pa.int32(), 2**31 - 1, None)])
def test_bounds_that_no_value_of_the_type_can_have(tmp_path, kind, fits, too_large):
    # Such a file is damaged, and the reader reports it if the value itself is too large as well.
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"n": pa.array([1, 2], kind)}), path)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for bound in filter(None, (fits, too_large)):
            edit_statistics(path, "n", lambda statistics, group: statistics.update({MAX: bound.to_bytes(4, "little")}))
            session.register("t", path)
            answer, pages, _ = ask(session, "SELECT count(*) AS n FROM t WHERE n >= 0")
            assert answer["n"].to_pylist() == [2] and (pages == 0) == (bound == fits), bound


def test_an_unknown_number_of_nulls_settles_nothing(tmp_path):
    for name, nullable in (("nullable", True), ("required", False)):
        schema = pa.schema([pa.field("s", pa.string(), nullable=nullable)])
        path = tmp_path / name
        pq.write_table(pa.table({"s": ["ab", None if nullable else "aa", "ac"]}, schema), path)
        edit_statistics(path, "s", lambda statistics, group: statistics.pop(NULL_COUNT, None))
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for name, rows in (("nullable", 2), ("required", 3)):
            session.register(name, tmp_path / name)
            answer, pages, _ = ask(session, f"SELECT count(*) AS n FROM {name} WHERE left(s, 1) = 'a'")
            assert answer["n"].to_pylist() == [rows] and (pages == 0) == (name == "required")
