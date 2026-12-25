# SPDX-License-Identifier: MIT
"""A LIMIT without ORDER BY returns any groups, but each one must be complete."""
from decimal import Decimal
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

needs_parquet = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                   reason="requires the optional Parquet component")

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
    "unsigned": (pa.uint64(), dict(zip("abcdefgh", [2**64 - 1, 0, None, 1, 2**63, 5, 6, 7]))),
    "timestamp": (pa.timestamp("us"), dict(zip("abcdefgh", [0, 1, 2**50, None, -5, 6, 7, 8]))),
    "large_string": (pa.large_string(), dict(zip("abcdefgh", ["x", None, "", "yy", "é", "u", "v", "w"]))),
    "single": (pa.float32(), dict(zip("abcdefgh", [1.5, None, 0.0, -2.5, 3.0, 4.0, 5.0, 6.0]))),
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


@pytest.mark.parametrize(("dtype", "bits", "nans"), [
    (pa.float64(), pa.int64(), [0x7FF8 << 48, -(1 << 51), (0x7FF8 << 48) + 7]),
    (pa.float32(), pa.int32(), [0x7FC0 << 16, -(1 << 22), (0x7FC0 << 16) + 7]),
])
def test_equal_floats_are_one_key(session, dtype, bits, nans):
    # Three NaNs that differ in their bits, and both zeros.
    first, second, third = pa.array(nans, bits).view(dtype)
    batches = [[0.0, first], [-0.0, second, 1.0], [third, 0.0, 2.0]]
    schema = pa.schema([("k", dtype)])
    reader = pa.RecordBatchReader.from_batches(schema, [
        pa.record_batch([pa.concat_arrays([pa.array([v], dtype) if v == v else pa.array([nans[i]], bits).view(dtype)
                                           for v in batch])], schema=schema) for i, batch in enumerate(batches)])
    groups = pa.table(session.from_arrow(reader).group_by("k").agg(qe.count_rows().alias("n")).limit(3).collect())
    counts = {str(abs(row["k"])): row["n"] for row in groups.to_pylist()}
    assert groups.num_rows == len(counts) == 3
    assert counts.items() <= {"0.0": 3, "nan": 3, "1.0": 1, "2.0": 1}.items()


@pytest.mark.parametrize("contexts", [1, 4])
def test_rows_of_other_groups_are_dropped(contexts):
    # Eight rows for each of 500 pairs, spread over the input. The number alone
    # tells only five groups apart.
    data = pa.table({
        "k": [i % 5 for i in range(4000)], "s": [f"s{i % 500}" for i in range(4000)], "v": [i // 500 for i in range(4000)],
    })
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(data.to_batches(max_chunksize=100)))
        result = session.sql("""
            SELECT s, SUM(v) AS total, k, MAX(v) / 2 AS half FROM t GROUP BY k, s LIMIT 5
        """).collect(profile=True, max_contexts=contexts)
        rows = pa.table(result).to_pylist()
        assert len(rows) == len({row["s"] for row in rows}) == 5
        assert all((row["k"], row["total"], row["half"]) == (int(row["s"][1:]) % 5, 28, 3.5) for row in rows)
        assert grouping(result)["rows_out"] < 100


@pytest.mark.parametrize("contexts", [1, 3])
@pytest.mark.parametrize("nullable", [False, True])
def test_count_distinct_groups(contexts, nullable):
    # Each key has five values twice, or four and a null. Key 0 has only nulls then.
    keys = [i % 40 for i in range(400)]
    values = [None if nullable and (k == 0 or i // 40 % 5 == 4) else i // 40 % 5 for i, k in enumerate(keys)]
    data = pa.table({"k": keys, "v": values})
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(data.to_batches(max_chunksize=16)))
        for aggregates, more in (("COUNT(DISTINCT v) AS d", ()), ("COUNT(DISTINCT v) AS d, COUNT(*) AS n", (10,))):
            for limit in (7, 100):
                result = session.sql(f"SELECT k, {aggregates} FROM t GROUP BY k LIMIT {limit}").collect(
                    profile=True, max_contexts=contexts)
                rows = {row["k"]: tuple(row.values())[1:] for row in pa.table(result).to_pylist()}
                assert len(rows) == pa.table(result).num_rows == min(limit, 40)
                assert all(row == (0 if nullable and k == 0 else 4 if nullable else 5, *more) for k, row in rows.items())
                # No grouping hands on more than a few keys and their values.
                assert limit == 100 or all(op["rows_out"] <= 60 for op in result.profile.operators if op["name"] == "GroupBy")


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


@pytest.mark.parametrize("expression", ["100 % (n - 2)", "CAST(s AS TINYINT)"])
def test_groups_beyond_the_limit_are_not_computed(session, expression):
    # Only group 29, the last one, fails.
    session.register("t", pa.table({"k": [*range(30), 29], "v": [1] * 30 + [1000]}))
    groups = f"SELECT k, {expression} AS x FROM (SELECT k, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY k ORDER BY k) g"
    assert [row["k"] for row in pa.table(session.sql(groups + " LIMIT 5").collect()).to_pylist()] == [0, 1, 2, 3, 4]
    with pytest.raises(ValueError, match="invalid modulo|cast overflow"):
        session.sql(groups).collect()


def test_distinct_counts_a_repeated_string_once():
    # In a grouping that cannot spill, a context may store a string again
    # without a lookup once nearly every row brings a new one. Two of every ten
    # rows here repeat a string from two rows before.
    rows = 200_000
    ids = [i - 2 if i % 10 > 7 else i for i in range(rows)]
    data = pa.table({"k": [f"customer-{i:07d}" for i in ids]})
    with make_runtime(cpu_threads=2, memory_limit="1 GiB") as runtime, qe.Session(runtime) as session:
        for limit, offset in ((50_000, 0), (40_000, 15_000), (190_000, 0)):
            query = session.from_arrow(pa.Table.from_batches(data.to_batches(max_chunksize=2048)))
            keys = pa.table(query.distinct().limit(limit, offset=offset).collect(max_contexts=2))["k"]
            assert len(keys) == len(set(keys.to_pylist())) == min(limit, 160_000)


@pytest.mark.parametrize("memory", ["96 KiB", "192 KiB", "1 MiB"])
def test_a_limit_needs_no_larger_budget(session, memory):
    # Every row passes the choice of groups, so a list of the passing rows is
    # as long as the batch: 128 KiB.
    query = session.from_arrow(pa.record_batch({"k": [7] * 32768})).group_by("k").agg(qe.count_rows().alias("n"))
    for groups in (query, query.limit(1)):
        assert pa.table(groups.collect(memory_limit=memory, max_contexts=1)).to_pylist() == [{"k": 7, "n": 32768}]


def write_parquet(path, keys):
    rows = len(keys)
    table = pa.table({"k": pa.array(keys, pa.int64()), "s": [f"s{i % 3}" for i in range(rows)], "v": [1] * rows})
    pq.write_table(table, path, row_group_size=50, data_page_size=128, write_page_index=True)


@needs_parquet
def test_scan_reads_the_other_columns_of_few_rows(session, tmp_path):
    write_parquet(tmp_path / "t.parquet", [(i % 200) * 10**6 for i in range(600)])
    session.register("t", str(tmp_path / "t.parquet"))
    result = session.sql("SELECT k, COUNT(*) AS n, MIN(s) AS a, MAX(s) AS b FROM t GROUP BY k LIMIT 4").collect(
        profile=True)
    rows = pa.table(result).to_pylist()
    assert len({row["k"] for row in rows}) == 4
    # Rows 200 apart hold different strings.
    assert all((row["n"], row["a"], row["b"]) == (3, "s0", "s2") for row in rows)
    scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
    assert scan["rows_out"] < 200


@needs_parquet
def test_filter_and_choice(session, tmp_path):
    write_parquet(tmp_path / "t.parquet", [(i % 200) * 10**6 for i in range(600)])
    session.register("t", str(tmp_path / "t.parquet"))
    rows = pa.table(session.sql("SELECT k, s, SUM(v) AS n FROM t WHERE s <> 's1' GROUP BY k, s LIMIT 6").collect())
    assert len(set(zip(*rows.drop(["n"]).to_pydict().values()))) == 6
    assert set(rows["n"].to_pylist()) == {1} and "s1" not in rows["s"].to_pylist()


@needs_parquet
@pytest.mark.parametrize("limit", [3, 5, 100])
def test_null_keys(session, tmp_path, limit):
    write_parquet(tmp_path / "t.parquet", [None if i % 5 == 4 else (i % 5) * 10**9 for i in range(200)])
    session.register("t", str(tmp_path / "t.parquet"))
    rows = pa.table(session.sql(f"SELECT k, SUM(v) AS n FROM t GROUP BY k LIMIT {limit}").collect())
    assert rows["n"].to_pylist() == [40] * min(limit, 5)
    keys = set(rows["k"].to_pylist())
    assert len(keys) == rows.num_rows and keys <= {None, 0, 10**9, 2 * 10**9, 3 * 10**9}


@needs_parquet
@pytest.mark.parametrize("contexts", [1, 4])
def test_skipped_row_groups_hold_no_returned_key(tmp_path, contexts):
    # The first 512 rows settle the two groups by their hash: 0 and 10,000,000.
    # A Bloom filter of those two also accepts 67,895, whose other rows are in a
    # row group that the scan can skip.
    with pq.ParquetWriter(tmp_path / "t.parquet", pa.schema([("k", pa.int64())])) as writer:
        writer.write_table(pa.table({"k": [67895, 0, 10_000_000]}))
        writer.write_table(pa.table({"k": [67895] * 10}))
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(tmp_path / "t.parquet").group_by("k").agg(qe.count_rows().alias("n"))
        groups = pa.table(query.limit(2).collect(max_contexts=contexts)).to_pydict()
        counts = dict(zip(groups["k"], groups["n"]))
        assert len(counts) == 2 and counts.items() <= {67895: 11, 0: 1, 10_000_000: 1}.items()


def random_rows(seed, rows=12_000):
    # Sparse integers, some null, and strings that share a long prefix. A key
    # comes about four times. The second half is sorted, so its small row
    # groups and pages each cover a narrow range of keys.
    rng = random.Random(seed)
    ids = [rng.randrange(-(2**62), 2**62) for _ in range(rows // 4)]
    picked = [rng.randrange(len(ids)) for _ in range(rows)]
    picked[rows // 2:] = sorted(picked[rows // 2:], key=ids.__getitem__)
    prefix = "https://example.com/a/long/path/shared/by/every/key/"
    return pa.table({
        "k": pa.array([ids[i] for i in picked], pa.int64()),
        "n": pa.array([None if i % 9 == 0 else ids[i] >> 40 for i in picked], pa.int32()),
        "s": [None if i % 11 == 0 else "" if i % 11 == 1 else f"{prefix}{ids[i] % 5000}" for i in picked],
        "v": [rng.randrange(-1000, 1000) for _ in range(rows)],
    })


@needs_parquet
@pytest.mark.parametrize("contexts", [1, 2, 5])
@pytest.mark.parametrize("source", ["parquet", "arrow"])
def test_every_group_matches_the_full_grouping(tmp_path, contexts, source):
    data = random_rows(contexts)
    pq.write_table(data, tmp_path / "t.parquet", row_group_size=300, data_page_size=256, write_page_index=True)
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        session.register("t", str(tmp_path / "t.parquet") if source == "parquet" else
                         pa.Table.from_batches(data.to_batches(max_chunksize=700)))
        for keys in ("k", "n", "s", "k, s", "s, n"):
            count = keys.count(",") + 1
            groups = data.group_by(keys.split(", ")).aggregate([([], "count_all"), ("v", "sum"), ("v", "max")])
            full = {tuple(row[k] for k in keys.split(", ")): (row["count_all"], row["v_sum"], row["v_max"])
                    for row in groups.to_pylist()}
            for limit, offset in ((1, 0), (7, 3), (60, 0), (1000, 500), (len(full) - 2, 0), (len(full) + 5, 0), (9, len(full) - 4)):
                page = f"LIMIT {limit} OFFSET {offset}"
                rows = [tuple(row.values()) for row in pa.table(session.sql(
                    f"SELECT {keys}, COUNT(*) AS c, SUM(v) AS total, MAX(v) AS top FROM t GROUP BY {keys} {page}"
                ).collect(max_contexts=contexts)).to_pylist()]
                assert len(rows) == len({row[:count] for row in rows}) == min(limit, len(full) - offset), (keys, page)
                assert all(full[row[:count]] == row[count:] for row in rows), (keys, page)
                distinct = pa.table(session.sql(f"SELECT DISTINCT {keys} FROM t {page}").collect(max_contexts=contexts))
                rows = {tuple(row.values()) for row in distinct.to_pylist()}
                assert len(rows) == distinct.num_rows == min(limit, len(full) - offset) and rows <= full.keys(), (keys, page)
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize(("contexts", "memory"), [(1, "3 MiB"), (2, "5 MiB")])
@pytest.mark.parametrize("keys", ["s", "k, s"])
def test_groups_that_spill_before_the_choice(tmp_path, contexts, memory, keys):
    # Finding 500 of these long keys takes more memory than the budget has for
    # groups. Some go to disk first and come back beside groups that were never
    # finished.
    ids = [i * 7919 % 2003 for i in range(6009)]
    data = pa.table({"k": ids, "s": [f"{i}-{'x' * 4000}" for i in ids], "v": [i % 11 for i in range(6009)]})
    sums = {i: 0 for i in ids}
    for i, v in zip(ids, data["v"].to_pylist()):
        sums[i] += v
    with make_runtime(cpu_threads=contexts, spill_directory=tmp_path) as runtime, \
            qe.Session(runtime, query_memory_limit=memory) as session:
        session.register("t", pa.Table.from_batches(data.to_batches(max_chunksize=100)))
        result = session.sql(f"SELECT {keys}, COUNT(*) AS c, SUM(v) AS total FROM t GROUP BY {keys} LIMIT 500").collect(
            max_contexts=contexts, profile=True)
        groups = pa.table(result).to_pylist()
        found = {int(row["s"].split("-")[0]): (row["c"], row["total"]) for row in groups}
        assert len(groups) == len(found) == 500 and all(row == (3, sums[i]) for i, row in found.items())
        assert runtime.stats()["total_spilled_bytes"] > 0
        assert grouping(result)["rows_out"] < 1000
