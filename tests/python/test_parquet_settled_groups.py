# SPDX-License-Identifier: MIT
"""A filter that the statistics prove for a whole row group does not read its column there, while it is still tested in the
row groups at the edges of a range. The answer, positions and counts have to be those of a scan that reads everything."""
import datetime as dt
import itertools
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS, GROUP = 6000, 500


def _table():
    r = random.Random(5)
    start = dt.datetime(2024, 1, 1)
    return pa.table({
        "id": pa.array(range(ROWS), pa.int64()),
        "ts": pa.array([start + dt.timedelta(minutes=i) for i in range(ROWS)], pa.timestamp("us")),
        "day": pa.array([(start + dt.timedelta(minutes=30 * i)).date() for i in range(ROWS)], pa.date32()),
        "seq": pa.array([i - 3000 for i in range(ROWS)], pa.int32()),
        "big": pa.array([2**63 + i for i in range(ROWS)], pa.uint64()),
        "price": pa.array([i // 10 for i in range(ROWS)], pa.decimal128(12, 2)),
        "wide": pa.array([10**25 + i for i in range(ROWS)], pa.decimal128(30, 0)),
        "holes": pa.array([None if 1000 <= i < 1500 and i % 7 == 0 else i for i in range(ROWS)], pa.int64()),
        "small": pa.array([i // 60 for i in range(ROWS)], pa.int16()),
        "ratio": pa.array([float("nan") if i == 2700 else i / 10 for i in range(ROWS)], pa.float64()),
        "kind": [("a", "b", "c")[i % 3] for i in range(ROWS)],
        "value": pa.array([r.randint(0, 1000) for _ in range(ROWS)], pa.int64()),
    })


TABLE = _table()
# Each cuts through a row group at one end at least.
RANGES = ["ts >= TIMESTAMP '2024-01-01 12:00:00' AND ts < TIMESTAMP '2024-01-04 01:00:00'", "ts > TIMESTAMP '2024-01-02 00:00:00'",
          "day BETWEEN DATE '2024-01-20' AND DATE '2024-04-01'", "seq > -2700 AND seq <= 2100", "seq <> 1234", "big >= CAST('9223372036854776500' AS UBIGINT)",
          "price < 555.5", "wide >= CAST('10000000000000000000000700' AS DECIMAL(30, 0))", "holes > 700", "holes IS NOT NULL", "small >= 11 AND small < 90",
          "ratio > 70", "id NOT IN (17, 5000)", "NOT (seq BETWEEN 100 AND 200)", "id >= 700 OR id < 10"]


def ask(session, query, contexts=None):
    result = session.sql(query).collect(profile=True, max_contexts=contexts)
    scans = [op for op in result.profile.operators if op["name"] == "ParquetScan"]
    return pa.table(result), sum(op["pages_total"] - op["pages_pruned"] for op in scans)


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    folder = tmp_path_factory.mktemp("groups")
    pq.write_table(TABLE, folder / "plain.parquet", row_group_size=GROUP, use_dictionary=False)
    pq.write_table(TABLE, folder / "indexed.parquet", row_group_size=GROUP, write_page_index=True, data_page_size=600, write_batch_size=50)
    pq.write_table(TABLE, folder / "integers.parquet", row_group_size=GROUP, store_decimal_as_integer=True)
    # One row group is so large that several threads read it.
    pq.write_table(TABLE, folder / "single.parquet", row_group_size=ROWS, write_page_index=True, data_page_size=600, write_batch_size=50)
    with make_runtime(cpu_threads=4, io_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("memory", TABLE)
        for name in ("plain", "indexed", "integers", "single"):
            session.register(name, folder / f"{name}.parquet")
        # The files store the decimals in different ways.
        session.register("mixed", [folder / "integers.parquet", folder / "plain.parquet"])
        session.register("memory_twice", pa.concat_tables([TABLE, TABLE]))
        session.register("keys", pa.table({"k": pa.array(range(0, ROWS, 13), pa.int64())}))
        yield session


@pytest.mark.parametrize("file, memory", [("plain", "memory"), ("indexed", "memory"), ("single", "memory"), ("mixed", "memory_twice")])
def test_answers_equal_those_over_memory(session, file, memory):
    more = ["", " AND kind = 'b'", " AND value < 300", " AND seq % 3 = 0 AND kind <> 'a'"]
    for where, rest in itertools.product(RANGES, more):
        for query in (f"SELECT count(*) AS n, sum(value) AS v, min(kind) AS k FROM {{}} WHERE {where}{rest}",
                      f"SELECT value, kind FROM {{}} WHERE {where}{rest} ORDER BY id, value LIMIT 700",
                      f"SELECT kind, count(*) AS n, max(value) AS m FROM {{}} WHERE {where}{rest} GROUP BY kind ORDER BY kind",
                      f"SELECT id, ts, price, seq FROM {{}} WHERE {where}{rest} ORDER BY id LIMIT 300"):
            assert ask(session, query.format(file))[0].equals(ask(session, query.format(memory))[0]), (query, file)


@pytest.mark.parametrize("contexts", [1, 4])
def test_two_filters_that_different_row_groups_settle(session, contexts):
    for query in ("SELECT sum(value) AS v FROM {} WHERE seq > -2700 AND ts < TIMESTAMP '2024-01-03 12:00:00' AND wide > CAST('10000000000000000000000100' AS DECIMAL(30, 0))",
                  "SELECT sum(value) AS v FROM {} WHERE seq < -2300 OR price > 100",
                  "SELECT sum(value) AS v FROM {} WHERE (seq < -2300 OR price > 100) AND seq <> 40",
                  "SELECT sum(value) AS v FROM {} WHERE holes >= 0 AND holes < 5500 AND id < 5300"):
        for file in ("plain", "indexed", "integers", "single"):
            assert ask(session, query.format(file), contexts)[0].equals(ask(session, query.format("memory"))[0]), (query, file)


def test_joins_top_k_and_limits(session):
    where = "seq > -2700 AND seq < 2100"
    for query in (f"SELECT sum(value) AS v, count(*) AS n FROM {{}} JOIN keys ON id = k WHERE {where}",
                  f"SELECT sum(value) AS v, count(*) AS n FROM {{}} JOIN keys ON id = k WHERE id > 620 AND id < 5100",
                  f"SELECT * FROM {{}} WHERE {where} ORDER BY value DESC, id LIMIT 20",
                  f"SELECT id, value FROM {{}} WHERE {where} ORDER BY seq DESC LIMIT 5",
                  f"SELECT id, seq, ts, price FROM {{}} WHERE {where} AND ts > TIMESTAMP '2024-01-01 03:00:00' ORDER BY id",
                  f"SELECT sum(seq) AS s, max(price) AS p FROM {{}} WHERE {where} AND price > 20",
                  # The scan tests the keys of the subquery itself, on a column that it does not deliver.
                  f"SELECT sum(value) AS v, count(*) AS n FROM {{}} WHERE id IN (SELECT k FROM keys) AND id > 620 AND id < 5100",
                  f"SELECT sum(value) AS v FROM {{}} WHERE id IN (SELECT k FROM keys WHERE k % 5 = 0) AND id >= 0",
                  f"SELECT sum(value) AS v FROM {{}} WHERE id NOT IN (SELECT k FROM keys) AND id >= 100",
                  f"SELECT id FROM {{}} WHERE {where} ORDER BY id LIMIT 10 OFFSET 1000",
                  f"SELECT count(DISTINCT value) AS n FROM {{}} WHERE {where}"):
        for file in ("plain", "indexed", "single"):
            assert ask(session, query.format(file))[0].equals(ask(session, query.format("memory"))[0]), (query, file)


@pytest.mark.parametrize("index", [False, True])
def test_threads_that_split_a_settled_row_group(tmp_path, index):
    # Threads share only row groups of more than 65,536 rows. The filter on `seq` cuts through the first one and holds in all
    # of the second one. If it held in both, the scan would never see it.
    group = 70_000
    table = pa.table({"seq": pa.array(range(2 * group), pa.int64()), "other": pa.array(range(2 * group), pa.int32()),
                      "value": pa.array([i * 7919 % 1000 for i in range(2 * group)], pa.int64())})
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, row_group_size=group, write_page_index=index, use_dictionary=False)
    with make_runtime(cpu_threads=4, io_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", path)
        def run(where):
            result = session.sql(f"SELECT count(*) AS n, sum(value) AS v FROM t WHERE {where}").collect(profile=True, max_contexts=4)
            pages = sum(op["pages_total"] - op["pages_pruned"] for op in result.profile.operators if op["name"] == "ParquetScan")
            return pa.table(result).to_pylist(), pages, sum(span["name"] == "ParquetScan.RowRange" for span in result.profile.spans)
        for where, first in (("seq >= 20000", 20_000), ("seq >= 20000 AND other >= 100001", 100_001)):
            answer, pages, ranges = run(where)
            assert answer == [{"n": 2 * group - first, "v": sum(table["value"][first:].to_pylist())}]
            assert ranges > 1
            # The statistics prove nothing about `seq + 0`, so it is read everywhere.
            assert pages < run(where.replace("seq", "seq + 0"))[1]
        # The second row group alone is left, and there `seq` costs no page at all.
        assert pages == run("other >= 100001")[1]


def test_only_the_edges_of_a_range_are_read(session):
    _, value_pages = ask(session, "SELECT sum(value) FROM plain")
    groups = ROWS // GROUP
    assert value_pages == groups
    for where, read, edges in (("seq > -2700 AND seq < 2100", 11, 2), ("ts > TIMESTAMP '2024-01-02 00:00:00'", 10, 1),
                               ("holes > 700", 11, 2),  # One of the two has a NULL.
                               ("price < 555.5", groups, 1), ("seq > -2700 AND ts < TIMESTAMP '2024-01-04 01:00:00'", 9, 2)):
        answer, pages = ask(session, f"SELECT sum(value) AS v FROM plain WHERE {where}")
        assert answer.equals(ask(session, f"SELECT sum(value) AS v FROM memory WHERE {where}")[0]), where
        assert pages == read + edges, (where, pages)


def test_the_profile_counts_rows_all_the_same(session):
    result = session.sql("SELECT sum(value) FROM plain WHERE seq > -2700").collect(profile=True)
    rows = {op["name"]: (op["rows_in"], op["rows_out"]) for op in result.profile.operators}
    assert rows["Filter"] == (ROWS, ROWS - 301)
