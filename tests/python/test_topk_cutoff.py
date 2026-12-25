# SPDX-License-Identifier: MIT
"""A Parquet scan that feeds a top-K may skip rows the top-K would reject.

Results are compared with the same query over an in-memory table, which has no
scan to push a cutoff into, and with orders worked out by hand.
"""
import datetime as dt
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import MAX, MAX_EXACT, MIN, MIN_EXACT, NULL_COUNT, OLD_MAX, OLD_MIN, edit_statistics
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS = 4096
GROUP = 256


def _scan(profile):
    return next(op for op in profile.operators if op["name"] == "ParquetScan")


def _mixed_table():
    day, ts = dt.date(1999, 12, 1), dt.datetime(1969, 12, 31, 23, 0, 0)
    # A multiplier coprime with ROWS visits every value once in a scattered order.
    mix = [(i * 1237) % ROWS for i in range(ROWS)]
    def nullable(values, every, type):
        return pa.array([None if i % every == 0 else v for i, v in enumerate(values)], type)
    return pa.table({
        "id": pa.array(range(ROWS), pa.int64()),
        "ties": nullable([m % 23 - 11 for m in mix], 19, pa.int64()),
        "i8": nullable([m % 256 - 128 for m in mix], 29, pa.int8()),
        "i16": nullable([m * 15 - 30000 for m in mix], 31, pa.int16()),
        "i32": pa.array([m - 2000 for m in mix], pa.int32()),
        "i64": nullable([(m - 2048) * 2**51 for m in mix], 37, pa.int64()),
        "u8": nullable([m % 256 for m in mix], 41, pa.uint8()),
        "u16": nullable([m * 15 for m in mix], 43, pa.uint16()),
        # The upper half of each unsigned range is negative in Parquet's storage.
        "u32": nullable([m * 2**20 for m in mix], 47, pa.uint32()),
        "u64": nullable([m * 2**52 for m in mix], 53, pa.uint64()),
        "day": nullable([day + dt.timedelta(days=m) for m in mix], 59, pa.date32()),
        "ts": nullable([ts + dt.timedelta(seconds=m) for m in mix], 61, pa.timestamp("us")),
        "dec9": nullable([Decimal(m - 2048).scaleb(-2) for m in mix], 67, pa.decimal128(9, 2)),
        "dec18": nullable([Decimal((m - 2048) * 10**12).scaleb(-3) for m in mix], 71, pa.decimal128(18, 3)),
        "dec30": nullable([Decimal((m - 2048) * 10**20).scaleb(-3) for m in mix], 73, pa.decimal128(30, 3)),
        "f64": nullable([float("nan") if m % 97 == 0 else m / 7 - 200 for m in mix], 79, pa.float64()),
        "word": nullable([f"w{m % 300:03d}" for m in mix], 83, pa.string()),
        # Unique values fall back to PLAIN, repeated ones stay in a dictionary.
        "url": pa.array([f"http://{'google' if m % 9 == 0 else 'example'}.test/{m}" for m in mix]),
        "phrase": pa.array(["" if m % 3 else f"phrase {m % 40}" for m in mix]),
        # Most strings begin alike, for longer than a shared bound holds, and some
        # are the start of others. Bytes from 80 on sort after ASCII.
        "long": nullable(["p" * (m % 5 * 16) + ["", "é", "z", "\0"][m % 4] + str(m % 700) for m in mix], 89, pa.string()),
        "large": nullable([f"é{m % 50}" if m % 2 else "" for m in mix], 7, pa.large_string()),
        "raw": nullable([bytes([m % 256, 255, m % 7]) * (m % 30) for m in mix], 97, pa.binary()),
        # Each row group has its own range, one of them only nulls.
        "sorted": pa.array([None if i // GROUP == 5 else f"{'k' * 60}{i // 3:06d}" for i in range(ROWS)]),
    })


KEYS = ["ties", "i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "day", "ts", "dec9", "dec18", "dec30",
        "f64", "word", "url", "phrase", "long", "large", "raw", "sorted"]
ORDERS = ["ASC NULLS LAST", "ASC NULLS FIRST", "DESC NULLS LAST", "DESC NULLS FIRST"]


@pytest.fixture(scope="module")
def mixed(tmp_path_factory):
    table = _mixed_table()
    folder = tmp_path_factory.mktemp("cutoff")
    # Whole pages of a few rows let a scan skip pages inside each row group.
    options = dict(row_group_size=GROUP, data_page_size=256, write_batch_size=32, dictionary_pagesize_limit=2048)
    pq.write_table(table, folder / "plain.parquet", write_page_index=False, **options)
    pq.write_table(table, folder / "no_stats.parquet", write_statistics=False, **options)
    pq.write_table(table, folder / "indexed.parquet", write_page_index=True, **options)
    # PLAIN pages of 32 strings beside pages of 64 or 128 numbers.
    pq.write_table(table, folder / "uneven.parquet", write_page_index=False, row_group_size=GROUP,
                   data_page_size=512, write_batch_size=32, use_dictionary=False)
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        s.from_arrow(table).write_parquet(str(folder / "own.parquet"), row_group_rows=GROUP, page_rows=32)
    for i in range(4):
        part = table.slice(i * ROWS // 4, ROWS // 4)
        pq.write_table(part, folder / f"part{i}.parquet", write_page_index=False, **options)
    return table, folder


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("layout", ["plain", "uneven", "no_stats", "indexed", "own", "part*"])
def test_every_key_type_and_direction_matches_a_table(mixed, layout, workers):
    table, folder = mixed
    shapes = [
        # The key is read only for the order, by the filter too, or not selected.
        "SELECT id, {k} FROM {t} WHERE url LIKE '%google%' ORDER BY {k} {o} LIMIT 7",
        "SELECT id FROM {t} WHERE phrase <> '' AND {k} IS NOT NULL ORDER BY {k} {o} LIMIT 5 OFFSET 3",
        "SELECT * FROM {t} WHERE phrase <> '' ORDER BY {k} {o}, id DESC LIMIT 9",
        "SELECT id, url FROM {t} ORDER BY {k} {o} LIMIT 6",
    ]
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("pq", str(folder / f"{layout}.parquet"))
        for key in KEYS:
            for order in ORDERS:
                for shape in shapes:
                    sql = shape.format(k=key, o=order, t="{t}")
                    expected = pa.table(s.sql(sql.format(t="ref")).collect(max_contexts=1))
                    actual = pa.table(s.sql(sql.format(t="pq")).collect(max_contexts=workers))
                    # Table equality treats NaN as unequal to itself.
                    assert actual.to_pydict().__repr__() == expected.to_pydict().__repr__(), sql


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("layout", ["plain", "uneven", "own"])
@pytest.mark.parametrize("filter, order", [
    # Mixed predicates: a range on another column, an OR over both, a negated
    # search, and a filter that keeps fewer rows than the limit.
    ("i32 BETWEEN -500 AND 900 AND url LIKE '%google%'", "ts, id"),
    ("(i32 < -1500 OR url LIKE '%/77%') AND phrase <> ''", "day DESC, id"),
    ("url LIKE '%google%' AND phrase NOT LIKE '%1%'", "i64"),
    # Matches several pages of the key apart, too few to set a cutoff, and
    # then just enough.
    ("id IN (5, 900, 4000)", "ts DESC"),
    ("id IN (200, 250, 1000, 1500, 1700, 2030, 2200, 2500, 3000, 3300, 3500, 3830, 4000, 4090)", "ts"),
    ("id + 1 > 4090", "ts"),
    ("ts > TIMESTAMP '1970-01-01 00:00:30' AND url LIKE '%google%'", "ts"),
    ("ts IS NULL", "ts, id"),
    ("url LIKE '%nothing%'", "ts"),
])
def test_filters_beside_the_key_match_a_table(mixed, layout, filter, order, workers):
    table, folder = mixed
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("pq", str(folder / f"{layout}.parquet"))
        for columns in ("id, ts", "*"):
            sql = f"SELECT {columns} FROM {{t}} WHERE {filter} ORDER BY {order} LIMIT 12"
            expected = pa.table(s.sql(sql.format(t="ref")).collect(max_contexts=1)).to_pydict()
            assert repr(pa.table(s.sql(sql.format(t="pq")).collect(max_contexts=workers)).to_pydict()) == repr(expected)


def _clustered(path, groups=16, **options):
    # Row group g holds keys g*1000 .. g*1000 + 255 in a scattered order.
    n = groups * GROUP
    keys = [i // GROUP * 1000 + (i * 77) % GROUP for i in range(n)]
    pq.write_table(pa.table({
        "k": pa.array(keys, pa.int64()),
        "s": pa.array([f"value-{i}" if i % 2 else "" for i in range(n)]),
        "p": pa.array([-i for i in range(n)], pa.int32()),
    }), path, row_group_size=GROUP, write_page_index=False, **options)


@pytest.mark.parametrize("columns", ["s", "k", "k, p", "*"])
@pytest.mark.parametrize("order, keys", [("k DESC", [15255, 15253, 15251]), ("k", [1, 3, 5])])
def test_reads_only_row_groups_that_can_hold_a_winner(tmp_path, order, keys, columns):
    path = tmp_path / "clustered.parquet"
    _clustered(path)
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        result = s.sql(f"SELECT {columns} FROM t WHERE s <> '' ORDER BY {order} LIMIT 3").collect(profile=True)
        got = pa.table(result)
        # i * 77 % 256 is odd exactly when i is, so the odd keys survive the filter.
        rows = [next(i for i in range(k // 1000 * GROUP, 16 * GROUP) if i * 77 % GROUP == k % 1000) for k in keys]
        expected = {"k": keys, "s": [f"value-{i}" for i in rows], "p": [-i for i in rows]}
        assert got.to_pydict() == {name: expected[name] for name in got.column_names}
        assert got.num_rows == 3
        # Reading p for the winners alone takes a second pass over the file. It would read s again if that is wanted too.
        assert ("Fetch" in [op["name"] for op in result.profile.operators]) == (columns == "k, p")
        scan = _scan(result.profile)
        # The best group runs first. The channel holds a batch or two before
        # the top-K reads the first, so a few more groups may start.
        assert scan["row_groups_total"] == 16
        assert scan["row_groups_pruned"] >= 12


def test_split_row_groups_and_nested_payloads(tmp_path):
    # Two groups are few enough for eight contexts to divide each into ranges.
    n = 140_000
    mix = [(i * 7919) % n for i in range(n)]
    table = pa.table({
        "k": pa.array([None if m % 50 == 0 else m // 40 for m in mix], pa.int32()),
        "s": pa.array([f"word{m % 97}" for m in mix]),
        "l": pa.array([[m, m + 1] if m % 3 else None for m in mix], pa.list_(pa.int64())),
        "id": pa.array(range(n)),
    })
    path = tmp_path / "ranges.parquet"
    pq.write_table(table, path, row_group_size=n // 2, data_page_size=8192)
    with make_runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("pq", str(path))
        for order in ("k", "k DESC", "k NULLS FIRST", "k, id DESC"):
            for columns, limit in (("id", 40), ("id, l", 5000)):
                sql = f"SELECT {columns} FROM {{t}} WHERE s LIKE '%7%' ORDER BY {order} LIMIT {limit}"
                expected = pa.table(s.sql(sql.format(t="ref")).collect(max_contexts=1))
                result = s.sql(sql.format(t="pq")).collect(max_contexts=8, profile=True)
                assert pa.table(result).equals(expected), sql
                spans = {span["name"] for span in result.profile.spans}
                # Nested columns keep whole groups.
                assert ("ParquetScan.RowRange" in spans) == (columns == "id")


def test_unfiltered_order_also_skips_row_groups(tmp_path):
    path = tmp_path / "clustered.parquet"
    _clustered(path)
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        result = s.sql("SELECT k FROM t ORDER BY k DESC LIMIT 2").collect(profile=True)
        assert pa.table(result)["k"].to_pylist() == [15255, 15254]
        assert _scan(result.profile)["row_groups_pruned"] >= 12


@pytest.mark.parametrize("order, first, pruned", [
    ("t", 0, 12), ("t DESC", 4095, 12), ("t DESC, id", 4095, 12),
    # Equal strings: the first rows of the file win, so later groups cannot.
    ("same", 0, 12), ("same DESC", 0, 12),
    # Rows that tie on the first key may win by the second.
    ("same, id DESC", 4095, 0),
    # Group 3 is all null.
    ("holes NULLS LAST", 0, 12), ("holes DESC NULLS LAST", 4095, 12), ("holes NULLS FIRST", 768, 0),
    # Only the first group has strings.
    ("mostly NULLS LAST", 0, 12), ("mostly DESC NULLS LAST", GROUP - 1, 12),
])
def test_text_keys_skip_row_groups(tmp_path, order, first, pruned):
    path = tmp_path / "text.parquet"
    keys = [f"key {i:05d}" for i in range(16 * GROUP)]
    pq.write_table(pa.table({
        "id": pa.array(range(16 * GROUP), pa.int64()), "t": keys, "same": ["x"] * len(keys),
        "holes": [None if i // GROUP == 3 else k for i, k in enumerate(keys)],
        "mostly": pa.array([k if i < GROUP else None for i, k in enumerate(keys)]),
    }), path, row_group_size=GROUP)
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        result = s.sql(f"SELECT id FROM t ORDER BY {order} LIMIT 3").collect(profile=True)
        assert pa.table(result)["id"][0].as_py() == first
        scan = _scan(result.profile)
        assert scan["row_groups_total"] == 16 and scan["row_groups_pruned"] >= pruned


def _signed(text):
    """The order of old writers, which compared bytes as signed numbers."""
    return [byte - 256 if byte > 127 else byte for byte in text]


def _shorten(size):
    def change(statistics, _):
        # A shorter minimum is still a bound. The last byte of a shorter maximum goes up.
        if len(statistics[MIN]) > size:
            statistics.update({MIN: statistics[MIN][:size], MIN_EXACT: False})
        if len(statistics[MAX]) > size:
            statistics.update({MAX: statistics[MAX][:size - 1] + bytes([statistics[MAX][size - 1] + 1]), MAX_EXACT: False})
    return change


def _drop(*fields):
    return lambda statistics, _: [statistics.pop(field, None) for field in fields]


def _swap(statistics, _):
    statistics[MIN], statistics[MAX] = statistics[MAX], statistics[MIN]


# What a writer may leave in the footer: how to change the statistics, whether the
# file declares the order of its bounds, and whether the scan has to use the bounds
# (True), must not trust them (False) or may do either (None).
FOOTERS = {
    "exact": (lambda statistics, _: None, True, True),
    "short_1": (_shorten(1), True, None), "short_64": (_shorten(64), True, None),
    "short_65": (_shorten(65), True, True), "short_70": (_shorten(70), True, True),
    "only_minimum": (_drop(MAX, MAX_EXACT, MIN_EXACT), True, None), "only_maximum": (_drop(MIN, MAX_EXACT, MIN_EXACT), True, None),
    "exactness_unknown": (_drop(MAX_EXACT, MIN_EXACT), True, True), "no_null_count": (_drop(NULL_COUNT), True, True),
    "swapped": (_swap, True, False),
    # Bounds in the order of signed bytes, in the old fields or without a declared order.
    "old_fields": ("old", True, False), "old_fields_and_no_order": ("old", False, False), "no_order": ("signed", False, False),
}


def _keys(shared):
    """4,096 strings in 16 groups, one of them all null. Signed and unsigned bytes sort differently."""
    letters = "aéz€~ß"
    keys = [None if i % 11 == 0 else shared + letters[i // GROUP % 6] + f"{(i * 77) % GROUP + i // GROUP * 1000:05d}" + "é" * (i % 3)
            for i in range(16 * GROUP)]
    keys[5 * GROUP:6 * GROUP] = [None] * GROUP
    # The best keys in either direction lie one to a group, the best one in the last.
    for group in range(16):
        if group != 5:
            keys[group * GROUP + 100] = f"{shared}A{15 - group:02d}"
            keys[group * GROUP + 101] = f"{shared}😀{group:02d}"
    return keys


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("shared", ["", "p" * 64], ids=["differ_early", "differ_after_64"])
@pytest.mark.parametrize("footer", FOOTERS)
def test_text_keys_with_other_statistics(tmp_path, footer, shared, workers):
    change, column_orders, useful = FOOTERS[footer]
    keys = _keys(shared)
    table = pa.table({"id": pa.array(range(len(keys)), pa.int64()), "k": pa.array(keys, pa.string())})
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, row_group_size=GROUP, data_page_size=512)

    def signed(statistics, group):
        texts = [k.encode() for k in keys[group * GROUP:(group + 1) * GROUP] if k is not None]
        for field in (MIN, MAX, MIN_EXACT, MAX_EXACT):
            statistics.pop(field, None)
        if texts:
            low, high = min(texts, key=_signed), max(texts, key=_signed)
            statistics.update({OLD_MIN: low, OLD_MAX: high} if change == "old" else {MIN: low, MAX: high})

    def edit(statistics, group):
        if callable(change):
            if MIN in statistics:
                change(statistics, group)
        else:
            signed(statistics, group)

    edit_statistics(path, "k", edit, column_orders)
    assert pq.read_table(path).equals(table)
    queries = skipped = 0
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("pq", str(path))
        for order in ORDERS:
            for sql in (f"SELECT id, k FROM {{t}} ORDER BY k {order} LIMIT 7", f"SELECT id FROM {{t}} ORDER BY k {order}, id DESC LIMIT 5 OFFSET 4",
                        f"SELECT k, id FROM {{t}} WHERE k LIKE '%7%' AND id % 3 = 0 ORDER BY k {order} LIMIT 400"):
                expected = pa.table(s.sql(sql.format(t="ref")).collect(max_contexts=1))
                result = s.sql(sql.format(t="pq")).collect(max_contexts=workers, profile=True)
                assert pa.table(result).equals(expected), sql
                queries += 1
                skipped += _scan(result.profile)["row_groups_pruned"]
    # The group of nulls may be skipped by their number, once for each query. The
    # bound holds 64 bytes, so it cannot tell strings apart that differ later.
    if workers == 1 and useful is not None:
        assert (skipped > queries) == (useful and not shared)


@pytest.mark.parametrize("writer", ["polars", "duckdb"])
def test_text_keys_with_the_statistics_of_other_writers(tmp_path, writer):
    # Both cut long bounds, Polars after 64 bytes and DuckDB after 256.
    for shared in ("", "p" * 60, "p" * 300):
        table = pa.table({"id": pa.array(range(16 * GROUP), pa.int64()), "k": pa.array(_keys(shared), pa.string())})
        path = str(tmp_path / "t.parquet")
        if writer == "polars":
            pytest.importorskip("polars").from_arrow(table).write_parquet(path, row_group_size=GROUP)
        else:
            pytest.importorskip("duckdb").from_arrow(table).write_parquet(path, row_group_size=GROUP)
        with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
            s.register("ref", table)
            s.register("pq", path)
            for order in ORDERS:
                sql = f"SELECT id, k FROM {{t}} ORDER BY k {order} LIMIT 7"
                assert pa.table(s.sql(sql.format(t="pq")).collect()).to_pylist() == pa.table(s.sql(sql.format(t="ref")).collect()).to_pylist()


def test_filter_pages_without_a_candidate_are_not_decoded(tmp_path):
    # Every group holds a winner, so statistics exclude none. The small keys sit
    # together in each group, on the last of its string pages.
    groups, rows = 8, 2048
    n = groups * rows
    path = tmp_path / "pages.parquet"
    pq.write_table(pa.table({
        "k": pa.array([(rows - 1 - i % rows) * 10 + i // rows for i in range(n)], pa.int64()),
        "s": pa.array([f"text {i:06d} " + "x" * 40 for i in range(n)]),
    }), path, row_group_size=rows, data_page_size=4096, write_batch_size=64, use_dictionary=False,
        write_page_index=False)
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        result = s.sql("SELECT k FROM t WHERE s LIKE '%text%' ORDER BY k LIMIT 12").collect(profile=True)
        assert pa.table(result)["k"].to_pylist() == [0, 1, 2, 3, 4, 5, 6, 7, 10, 11, 12, 13]
        scan = _scan(result.profile)
        assert scan["row_groups_pruned"] == 0
        assert scan["pages_pruned"] > scan["pages_total"] // 2


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("type", [pa.int32(), pa.string()], ids=str)
def test_equal_keys_keep_source_order_across_files(tmp_path, type, workers):
    # The last file sorts first by its statistics but ties on the key that
    # decides the limit, where the earliest rows must win.
    n = 1024
    for i, low in enumerate((5, 5, 5, 4)):
        keys = [5] * n
        keys[-1] = low
        pq.write_table(pa.table({"k": pa.array(keys, pa.int32()).cast(type), "id": pa.array(range(i * n, (i + 1) * n))}),
                       tmp_path / f"f{i}.parquet", row_group_size=128)
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("t", str(tmp_path / "f*.parquet"))
        for _ in range(5):
            got = pa.table(s.sql("SELECT id FROM t WHERE id >= 100 ORDER BY k LIMIT 5").collect(max_contexts=workers))
            assert got["id"].to_pylist() == [4095, 100, 101, 102, 103]
            got = pa.table(s.sql("SELECT id FROM t ORDER BY k DESC LIMIT 3 OFFSET 1").collect(max_contexts=workers))
            assert got["id"].to_pylist() == [1, 2, 3]


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("type, low, high", [
    (pa.int8(), -128, 127), (pa.int16(), -2**15, 2**15 - 1), (pa.int32(), -2**31, 2**31 - 1),
    (pa.int64(), -2**63, 2**63 - 1), (pa.uint8(), 0, 255), (pa.uint16(), 0, 2**16 - 1),
    (pa.uint32(), 0, 2**32 - 1), (pa.uint64(), 0, 2**64 - 1),
])
def test_type_limits_and_groups_of_nulls(tmp_path, type, low, high, workers):
    # Five row groups: the middle of the range, all nulls, the lowest value
    # twice, the highest value twice, and nulls beside the middle again.
    mid = (low + high) // 2
    groups = [[mid] * 4, [None] * 4, [low, mid, low, mid], [high, mid, high, mid], [None, mid, None, mid]]
    path = tmp_path / "limits.parquet"
    pq.write_table(pa.table({"k": pa.array(sum(groups, []), type), "id": pa.array(range(20))}), path, row_group_size=4)
    expected = {
        ("k NULLS LAST", 3): [8, 10, 0], ("k DESC NULLS LAST", 3): [12, 14, 0],
        ("k NULLS FIRST", 7): [4, 5, 6, 7, 16, 18, 8], ("k DESC NULLS FIRST", 7): [4, 5, 6, 7, 16, 18, 12],
        ("k NULLS FIRST", 2): [4, 5], ("k DESC NULLS LAST", 16): [12, 14, 0, 1, 2, 3, 9, 11, 13, 15, 17, 19, 8, 10, 4, 5],
    }
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        for (order, limit), ids in expected.items():
            sql = f"SELECT id FROM t WHERE id >= 0 ORDER BY {order} LIMIT {limit}"
            assert pa.table(s.sql(sql).collect(max_contexts=workers))["id"].to_pylist() == ids, sql


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("statistics", [True, False])
@pytest.mark.parametrize("type, order, best", [
    (pa.uint64(), "ASC", 0), (pa.uint64(), "DESC", 2**64 - 1), (pa.int64(), "ASC", -2**63),
    (pa.int64(), "DESC", 2**63 - 1), (pa.int32(), "ASC", -2**31), (pa.uint8(), "DESC", 255),
    (pa.string(), "ASC", ""), (pa.binary(), "ASC", b""),
])
def test_later_nulls_beat_the_best_possible_value(tmp_path, type, order, best, statistics, workers):
    # The heap fills with the best value the type has before any null appears,
    # in the next row group and further down the same one.
    path = tmp_path / "nulls.parquet"
    keys = [best] * 6 + [None] + [best] * 5 + [None] * 4
    pq.write_table(pa.table({"k": pa.array(keys, type), "id": pa.array(range(16))}), path, row_group_size=8,
                   write_batch_size=2, data_page_size=1, use_dictionary=False, write_statistics=statistics)
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        for limit, ids in ((2, [6, 12]), (4, [6, 12, 13, 14]), (7, [6, 12, 13, 14, 15, 0, 1])):
            sql = f"SELECT id FROM t ORDER BY k {order} NULLS FIRST LIMIT {limit}"
            assert pa.table(s.sql(sql).collect(max_contexts=workers))["id"].to_pylist() == ids, sql


def test_equal_keys_after_the_last_winner_are_skipped(tmp_path):
    n = 16 * GROUP
    path = tmp_path / "constant.parquet"
    pq.write_table(pa.table({"k": pa.array([7] * n), "id": pa.array(range(n))}), path, row_group_size=GROUP)
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        result = s.sql("SELECT id FROM t WHERE id > 1 ORDER BY k LIMIT 3").collect(profile=True)
        assert pa.table(result)["id"].to_pylist() == [2, 3, 4]
        assert _scan(result.profile)["row_groups_pruned"] >= 12


@pytest.mark.parametrize("sql", [
    # The last row group, which a cutoff on k would never read, holds the zero.
    "SELECT k FROM t WHERE 100 % d >= 0 ORDER BY k LIMIT 2",
    "SELECT k, 100 % d AS m FROM t ORDER BY k LIMIT 2",
    "SELECT s FROM t WHERE 100 % d >= 0 ORDER BY s LIMIT 2",
])
def test_an_error_on_a_losing_row_is_still_raised(tmp_path, sql):
    n = 8 * GROUP
    path = tmp_path / "zero.parquet"
    pq.write_table(pa.table({"k": pa.array(range(n)), "s": [f"{i:05d}" for i in range(n)], "d": pa.array([1] * (n - 1) + [0])}), path,
                   row_group_size=GROUP)
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        with pytest.raises(ValueError, match="modulo"):
            s.sql(sql).collect()


@pytest.mark.parametrize("workers, memory, n, limit, width", [
    (1, "24 MiB", 1536, 300, 2**15), (4, "24 MiB", 1536, 300, 2**15),
    # From 64 MiB every context keeps its own winners until they spill together.
    (4, "64 MiB", 1024, 250, 2**16),
])
@pytest.mark.parametrize("key", ["k", "s"])  # The strings are in the order of the numbers.
def test_spilled_winners_survive_the_cutoff(tmp_path, workers, memory, n, limit, width, key):
    # The winners exceed a third of the budget, so the top-K moves them to disk
    # while the scan keeps testing rows against its cutoff.
    keys = [(i * 1021) % n for i in range(n)]
    path = tmp_path / "wide.parquet"
    pq.write_table(pa.table({"k": pa.array(keys), "s": pa.array([f"{k:05d}" + "y" * width for k in keys])}), path,
                   row_group_size=64, compression="zstd")
    spill = tmp_path / "spill"
    spill.mkdir()
    with qe.Runtime(cpu_threads=workers, io_threads=2, spill_directory=spill) as rt, qe.Session(rt) as s:
        s.register("t", str(path))
        query = s.sql(f"SELECT k, s FROM t WHERE s <> '' ORDER BY {key} DESC LIMIT {limit}")
        got = []
        with query.stream(memory_limit=memory, max_contexts=workers) as reader:
            for batch in reader:
                rows = pa.record_batch(batch)
                got += [(k, s[:5]) for k, s in zip(rows["k"].to_pylist(), rows["s"].to_pylist())]
                del rows, batch
        assert got == [(k, f"{k:05d}") for k in range(n - 1, n - 1 - limit, -1)]
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["working_live_bytes"] == 0
