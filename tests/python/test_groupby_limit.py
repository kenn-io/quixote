# SPDX-License-Identifier: MIT
"""A LIMIT without ORDER BY returns any groups, but each one must be complete."""
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        yield session
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0


def grouping(result):
    return next(op for op in result.profile.operators if op["name"] in ("GroupBy", "Distinct"))


# Two groups arrive before a page of three can be chosen, and come back later.
# A group that was seen early and then not chosen has lost rows.
EARLY = [["a", "b"], ["c", "d", "a", "b", "e"], ["b", "a", "d", "f", "c"], ["a", "b", "e", "g", "h"]]
COUNTS = {"a": 4, "b": 4, "c": 2, "d": 2, "e": 2, "f": 1, "g": 1, "h": 1}
NAMES = {
    "integer": (pa.int64(), dict(zip("abcdefgh", [70, -5, 2**62, 0, None, 9, 11, 13]))),
    "narrow": (pa.int16(), dict(zip("abcdefgh", range(-3, 5)))),
    "date": (pa.date32(), dict(zip("abcdefgh", [5, None, 1, 2, 3, 4, 6, 7]))),
    "string": (pa.string(), dict(zip("abcdefgh", ["x", "", None, "yy", "z" * 40, "u", "v", "w"]))),
    "float": (pa.float64(), dict(zip("abcdefgh", [0.0, None, 1.5, float("inf"), -2.0, 3.0, 4.0, 5.0]))),
    "wide_decimal": (pa.decimal128(38, 0), dict(zip("abcdefgh", [Decimal(10**30 + i) for i in range(8)]))),
}


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.parametrize(("limit", "offset", "rows"), [(3, 0, 3), (1, 2, 1), (2, 7, 1), (9, 0, 8)])
def test_groups_seen_before_the_choice(session, name, limit, offset, rows):
    dtype, values = NAMES[name]
    schema = pa.schema([("k", dtype)])
    batches = [pa.record_batch([pa.array([values[k] for k in batch], dtype)], schema=schema) for batch in EARLY]
    reader = pa.RecordBatchReader.from_batches(schema, batches)
    query = session.from_arrow(reader).group_by("k").agg(qe.count_rows().alias("n")).limit(limit, offset=offset)
    groups = pa.table(query.collect()).to_pylist()
    expected = {pa.scalar(values[k], dtype).as_py(): n for k, n in COUNTS.items()}
    assert len(groups) == len({group["k"] for group in groups}) == rows
    assert all(expected[group["k"]] == group["n"] for group in groups)


def test_equal_floats_are_one_key(session):
    nan = float("nan")
    batches = [[0.0, nan], [-0.0, nan, 1.0], [nan, 0.0, 2.0]]
    schema = pa.schema([("k", pa.float64())])
    reader = pa.RecordBatchReader.from_batches(schema, [pa.record_batch([b], schema=schema) for b in batches])
    groups = pa.table(session.from_arrow(reader).group_by("k").agg(qe.count_rows().alias("n")).limit(3).collect())
    expected = {"0.0": 3, "nan": 3, "1.0": 1, "2.0": 1}
    assert groups.num_rows == 3
    assert all(expected[str(abs(row["k"]))] == row["n"] for row in groups.to_pylist())


@pytest.mark.parametrize("contexts", [1, 4])
def test_rows_of_other_groups_are_dropped(contexts):
    # Eight rows for each of 500 pairs, spread over the input.
    data = pa.table({
        "k": [i % 500 for i in range(4000)], "s": [f"s{i % 500}" for i in range(4000)], "v": [i // 500 for i in range(4000)],
    })
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(data.to_batches(max_chunksize=100)))
        result = session.sql("""
            SELECT s, SUM(v) AS total, k, MAX(v) AS top FROM t GROUP BY k, s LIMIT 5
        """).collect(profile=True, max_contexts=contexts)
        rows = pa.table(result).to_pylist()
        assert len(rows) == len({row["k"] for row in rows}) == 5
        assert all((row["s"], row["total"], row["top"]) == (f"s{row['k']}", 28, 7) for row in rows)
        assert grouping(result)["rows_out"] < 100


def test_count_distinct_groups(session):
    # Each key has the values 0 to 3 and a null, twice.
    data = pa.table({
        "k": [i % 40 for i in range(400)], "v": [None if i // 40 % 5 == 4 else i // 40 % 5 for i in range(400)],
    })
    session.register("t", pa.Table.from_batches(data.to_batches(max_chunksize=16)))
    for aggregates, expected in (("COUNT(DISTINCT v) AS d", (4,)), ("COUNT(DISTINCT v) AS d, COUNT(*) AS n", (4, 10))):
        rows = pa.table(session.sql(f"SELECT k, {aggregates} FROM t GROUP BY k LIMIT 7").collect()).to_pylist()
        assert len({row["k"] for row in rows}) == 7
        assert all(tuple(row.values())[1:] == expected for row in rows)


@pytest.mark.parametrize("form", ["distinct", "group_by"])
def test_distinct_stops_its_input(session, form):
    pulled = []

    def batches():
        for i in range(100):
            pulled.append(i)
            yield pa.record_batch({"k": [2 * i, 2 * i + 1]})

    query = session.from_arrow(pa.RecordBatchReader.from_batches(pa.schema([("k", pa.int64())]), batches()))
    groups = query.distinct() if form == "distinct" else query.group_by("k").agg()
    keys = pa.table(groups.limit(2, offset=1).collect())["k"].to_pylist()
    assert len(set(keys)) == len(keys) == 2
    assert len(pulled) < 10


@pytest.mark.parametrize(("sql", "expected"), [
    # The first keys do not pass the filter on groups.
    ("SELECT k FROM t GROUP BY k HAVING COUNT(*) > 1 LIMIT 1", [{"k": 90}]),
    # A window reads every group before the limit.
    ("SELECT COUNT(*) OVER () AS n FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k) g LIMIT 1", [{"n": 91}]),
    # The outer grouping needs all groups of the inner one: their keys differ.
    ("SELECT c, COUNT(*) AS n FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k) g GROUP BY c LIMIT 2",
     [{"c": 1, "n": 90}, {"c": 2, "n": 1}]),
])
def test_stages_that_need_every_group(session, sql, expected):
    data = pa.table({"k": [*range(91), 90]})
    session.register("t", pa.Table.from_batches(data.to_batches(max_chunksize=8)))
    rows = pa.table(session.sql(sql).collect()).to_pylist()
    assert sorted(rows, key=lambda row: tuple(row.values())) == expected


@pytest.mark.parametrize(("expression", "message"), [
    ("SUM(100 % v)", "invalid modulo"), ("SUM(CAST(v AS TINYINT))", "cast overflow"), ("SUM(d)", "decimal sum overflow"),
])
def test_dropped_rows_do_not_hide_errors(session, expression, message):
    data = pa.table({
        "k": [*range(30), 29], "v": [1] * 29 + [0, 1000],
        "d": pa.array([Decimal(1)] * 29 + [Decimal("9" * 38)] * 2, pa.decimal128(38, 0)),
    })
    session.register("t", pa.Table.from_batches(data.to_batches(max_chunksize=8)))
    with pytest.raises(ValueError, match=message):
        session.sql(f"SELECT k, {expression} AS x FROM t GROUP BY k LIMIT 1").collect()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
class TestParquet:
    def write(self, path, keys):
        rows = len(keys)
        table = pa.table({"k": pa.array(keys, pa.int64()), "s": [f"s{i % 3}" for i in range(rows)], "v": [1] * rows})
        pq.write_table(table, path, row_group_size=50, data_page_size=128, write_page_index=True)

    def test_scan_reads_the_other_columns_of_few_rows(self, session, tmp_path):
        self.write(tmp_path / "t.parquet", [(i % 200) * 10**6 for i in range(600)])
        session.register("t", str(tmp_path / "t.parquet"))
        result = session.sql("SELECT k, COUNT(*) AS n, MIN(s) AS a, MAX(s) AS b FROM t GROUP BY k LIMIT 4").collect(
            profile=True)
        rows = pa.table(result).to_pylist()
        assert len({row["k"] for row in rows}) == 4
        # Rows 200 apart hold different strings.
        assert all((row["n"], row["a"], row["b"]) == (3, "s0", "s2") for row in rows)
        scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
        assert scan["rows_out"] < 200

    def test_filter_and_choice(self, session, tmp_path):
        self.write(tmp_path / "t.parquet", [(i % 200) * 10**6 for i in range(600)])
        session.register("t", str(tmp_path / "t.parquet"))
        rows = pa.table(session.sql("SELECT k, s, SUM(v) AS n FROM t WHERE s <> 's1' GROUP BY k, s LIMIT 6").collect())
        assert len(set(zip(*rows.drop(["n"]).to_pydict().values()))) == 6
        assert set(rows["n"].to_pylist()) == {1} and "s1" not in rows["s"].to_pylist()

    @pytest.mark.parametrize("limit", [3, 100])
    def test_null_keys(self, session, tmp_path, limit):
        self.write(tmp_path / "t.parquet", [None if i % 5 == 4 else (i % 5) * 10**9 for i in range(200)])
        session.register("t", str(tmp_path / "t.parquet"))
        rows = pa.table(session.sql(f"SELECT k, SUM(v) AS n FROM t GROUP BY k LIMIT {limit}").collect())
        assert rows["n"].to_pylist() == [40] * min(limit, 5)
        assert limit == 3 or set(rows["k"].to_pylist()) == {None, 0, 10**9, 2 * 10**9, 3 * 10**9}
