# SPDX-License-Identifier: MIT
"""COUNT, MIN and MAX under a filter. A row group whose statistics prove the filter for all of its rows, and that name what
the query asks for, answers from the footer. The scan reads only those at the edges of a range."""
import datetime as dt
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from parquet_footer import MAX, MAX_EXACT, NULL_COUNT, edit_statistics
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS, GROUP = 6000, 500


def _table():
    r = random.Random(9)
    start = dt.datetime(2024, 1, 1)
    return pa.table({
        "id": pa.array(range(ROWS), pa.int64()),
        "ts": pa.array([start + dt.timedelta(minutes=i) for i in range(ROWS)], pa.timestamp("us")),
        "price": pa.array([r.randint(-900, 900) for _ in range(ROWS)], pa.decimal128(12, 2)),
        "text": [f"é{r.randint(0, 99_999):05d}" for _ in range(ROWS)],
        # NULLs in the row group from 1,000 on, and nothing else in the one from 2,500 on.
        "holes": pa.array([None if i // GROUP == 5 or (i // GROUP == 2 and i % 7 == 0) else r.randint(0, 999) for i in range(ROWS)], pa.int32()),
        "ratio": pa.array([r.random() for _ in range(ROWS)], pa.float64()),
    })


TABLE = _table()
# Row group 0 is ruled out, 1 and 10 are cut, 2 to 9 lie inside, and 11 is ruled out.
RANGE = "id >= 700 AND id < 5100"


def ask(session, query, contexts=None):
    result = session.sql(query).collect(profile=True, max_contexts=contexts)
    scans = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
    return pa.table(result), sum(op["pages_total"] for op in scans), sum(op["row_groups_total"] - op["row_groups_pruned"] for op in scans)


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    folder = tmp_path_factory.mktemp("extremes")
    pq.write_table(TABLE, folder / "plain.parquet", row_group_size=GROUP, use_dictionary=False)
    pq.write_table(TABLE, folder / "indexed.parquet", row_group_size=GROUP, write_page_index=True, data_page_size=600, write_batch_size=50)
    pq.write_table(TABLE, folder / "bare.parquet", row_group_size=GROUP, write_statistics=False)
    with make_runtime(cpu_threads=4, io_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("memory", TABLE)
        for name in ("plain", "indexed", "bare"):
            session.register(name, folder / f"{name}.parquet")
        session.register("mixed", [folder / "plain.parquet", folder / "bare.parquet"])
        session.register("memory_twice", pa.concat_tables([TABLE, TABLE]))
        session.register("keys", pa.table({"k": pa.array(range(0, ROWS, 13), pa.int64())}))
        yield session


@pytest.mark.parametrize("values, columns", [
    ("count(*) AS a", 0), ("max(ts) AS a", 1), ("min(id) AS a, max(id) AS b, count(*) AS c", 0), ("count(holes) AS a, count(*) AS b", 1),
    ("min(price) AS a, max(price) AS b, min(text) AS c, max(text) AS d, min(holes) AS e, count(holes) AS f", 3)])
def test_only_the_edges_of_a_range_are_read(session, values, columns):
    answer, pages, groups = ask(session, f"SELECT {values} FROM plain WHERE {RANGE}")
    assert answer.equals(ask(session, f"SELECT {values} FROM memory WHERE {RANGE}")[0])
    assert (pages, groups) == (2 * (1 + columns), 2)


@pytest.mark.parametrize("condition, groups", [
    # Two filters that hold in different row groups: both do in 3 to 9.
    ("id >= 700 AND ts < TIMESTAMP '2024-01-04 12:00:00'", 2), ("id >= 700 OR id < 10", 2), ("NOT (id BETWEEN 100 AND 700)", 2),
    # A NULL does not pass a filter, so the row groups with one are read.
    ("holes >= 0", 1), ("holes >= 0 AND id >= 700", 2), ("holes IS NOT NULL", 1),
    # The statistics prove nothing about these.
    ("id % 2 = 0", 12), ("id >= 700 AND ratio > 0.5", 11)])
def test_which_row_groups_are_read(session, condition, groups):
    for values in ("count(*) AS n", "count(*) AS n, min(price) AS a, max(text) AS b, count(holes) AS c"):
        for file in ("plain", "indexed", "bare"):
            answer, _, read = ask(session, f"SELECT {values} FROM {file} WHERE {condition}")
            assert answer.equals(ask(session, f"SELECT {values} FROM memory WHERE {condition}")[0]), (file, values)
            assert read == (ROWS // GROUP if file == "bare" else groups), (file, values)


@pytest.mark.parametrize("query", [
    "SELECT sum(id) AS a, count(*) AS b FROM {t} WHERE " + RANGE,
    "SELECT max(ratio) AS a, count(*) AS b FROM {t} WHERE " + RANGE,
    "SELECT max(price + 1) AS a FROM {t} WHERE " + RANGE,
    "SELECT count(DISTINCT holes) AS a, max(id) AS b FROM {t} WHERE " + RANGE,
    "SELECT max(id) FILTER (WHERE holes > 500) AS a, count(*) AS b FROM {t} WHERE " + RANGE,
    "SELECT holes % 3 AS k, count(*) AS n, max(id) AS a FROM {t} WHERE " + RANGE + " GROUP BY 1 ORDER BY 1 NULLS LAST",
    "SELECT count(*) AS n, max(id) AS a FROM (SELECT * FROM {t} WHERE " + RANGE + " LIMIT 10000)",
    "SELECT count(*) AS n, max(ts) AS a FROM {t} JOIN keys ON id = k WHERE " + RANGE,
    "SELECT count(*) AS n, max(ts) AS a FROM {t} WHERE id IN (SELECT k FROM keys) AND " + RANGE,
    "SELECT count(*) AS n, max(ts) AS a FROM {t} WHERE " + RANGE + " HAVING count(*) > 5000",
    "SELECT id FROM {t} WHERE ts = (SELECT max(ts) FROM {t} WHERE " + RANGE + ")",
    "SELECT count(*) AS n, max(id) AS a, count(holes) AS b FROM {t} WHERE id > 100000",
    "SELECT count(*) AS n, max(id) AS a FROM {t} WHERE id >= 700 AND id < 600",
])
def test_other_queries_give_the_same_rows(session, query):
    for file, memory in (("plain", "memory"), ("indexed", "memory"), ("mixed", "memory_twice")):
        for contexts in (1, 4):
            assert ask(session, query.format(t=file), contexts)[0].equals(ask(session, query.format(t=memory))[0]), (file, contexts)


def test_files_with_and_without_statistics(session):
    query = f"SELECT count(*) AS n, min(text) AS a, max(ts) AS b, count(holes) AS c FROM {{}} WHERE {RANGE}"
    for contexts in (1, 2, 4):
        assert ask(session, query.format("mixed"), contexts)[0].equals(ask(session, query.format("memory_twice"))[0])


def test_threads_share_only_row_groups_that_are_read(tmp_path):
    # Threads share row groups of more than 65,536 rows. The first of these is cut, and the second lies inside.
    group = 70_000
    table = pa.table({"id": pa.array(range(2 * group), pa.int64()), "value": pa.array([i * 7919 % 100_003 for i in range(2 * group)], pa.int64())})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=group, use_dictionary=False)
    with make_runtime(cpu_threads=4, io_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", tmp_path / "t.parquet")
        result = session.sql("SELECT count(*) AS n, min(value) AS a, max(value) AS b FROM t WHERE id >= 20000").collect(profile=True, max_contexts=4)
        values = table["value"][20_000:].to_pylist()
        assert pa.table(result).to_pylist() == [{"n": len(values), "a": min(values), "b": max(values)}]
        assert sum(span["name"] == "ParquetScan.RowRange" for span in result.profile.spans) == 2


def test_the_profile_counts_the_rows_all_the_same(session):
    result = session.sql(f"SELECT count(*) AS n, max(price) AS a FROM plain WHERE {RANGE}").collect(profile=True)
    rows = {op["name"]: (op["rows_in"], op["rows_out"]) for op in result.profile.operators}
    assert rows["Filter"] == (ROWS, 5100 - 700)


def _change(number, value):
    def change(statistics, group):
        statistics.pop(number, None)
        if value is not None:
            statistics[number] = value
    return change


# `id >= 2` cuts through the first of three row groups and holds in the others.
@pytest.mark.parametrize("statistics, changes, read", [
    (True, [], {"count(*)": 1, "max(s)": 1, "count(s)": 1, "max(n)": 1}),
    # Statistics for some columns only.
    (["id"], [], {"count(*)": 1, "max(s)": 3, "count(s)": 3, "max(n)": 3}),
    (["id", "n"], [], {"count(*)": 1, "max(s)": 3, "max(n)": 1}),
    (["s", "n"], [], {"count(*)": 3, "max(s)": 3, "max(n)": 3}),
    # Without the number of NULLs, or with one that cannot be, nobody knows how many texts there are.
    (True, [("s", NULL_COUNT, None)], {"count(*)": 1, "max(s)": 1, "count(s)": 3}),
    (True, [("s", NULL_COUNT, 5)], {"count(*)": 1, "count(s)": 3}),
    (True, [("s", NULL_COUNT, -1)], {"count(*)": 1, "count(s)": 3}),
    # A row whose `id` is NULL would not pass the filter.
    (True, [("id", NULL_COUNT, None)], {"count(*)": 3, "max(s)": 3}),
    (True, [("id", NULL_COUNT, 5)], {"count(*)": 3, "max(s)": 3}),
    # A writer may cut a long text, and then the largest value is only a limit.
    (True, [("s", MAX, b"zz"), ("s", MAX_EXACT, False)], {"count(*)": 1, "max(s)": 3, "count(s)": 1}),
    (True, [("s", MAX, b"zz"), ("s", MAX_EXACT, None)], {"count(*)": 1, "max(s)": 3, "count(s)": 1}),
])
def test_statistics_that_say_too_little(tmp_path, statistics, changes, read):
    table = pa.table({"id": pa.array(range(12), pa.int64()), "n": pa.array([5, 1, 9, 4, 7, 3, 8, 2, 6, 0, 11, 10], pa.int64()),
                      "s": ["b", "y", "a", "c", None, "q", "d", "x", "e", None, "w", "f"]})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=4, write_statistics=statistics, use_dictionary=False)
    for column, number, value in changes:
        edit_statistics(tmp_path / "t.parquet", column, _change(number, value))
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("memory", table)
        session.register("t", tmp_path / "t.parquet")
        for value, groups in read.items():
            answer, _, seen = ask(session, f"SELECT {value} AS a FROM t WHERE id >= 2")
            assert answer.equals(ask(session, f"SELECT {value} AS a FROM memory WHERE id >= 2")[0]), value
            assert seen == groups, value


def test_a_long_text_inside_the_range_is_read(tmp_path):
    # Our writer cuts these, and the largest one is in the second row group.
    texts = ["a", "b", "x" * 3000 + "a", "x" * 3000 + "z", "n", "o"]
    table = pa.table({"id": pa.array(range(6), pa.int64()), "s": texts})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("memory", table)
        session.sql("SELECT * FROM memory").write_parquet(tmp_path / "t.parquet", row_group_rows=2, page_rows=2)
        session.register("t", tmp_path / "t.parquet")
        answer, _, groups = ask(session, "SELECT max(s) AS a, min(s) AS b, count(*) AS n FROM t WHERE id >= 1")
        assert answer.to_pylist() == [{"a": texts[3], "b": "b", "n": 5}] and groups == 2
