# SPDX-License-Identifier: MIT
"""Data pages that the scan skips because no dictionary entry passes the filter."""
import datetime as dt
import os
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

GROUP, GROUPS = 400, 5
LAYOUTS = {
    "dictionary": dict(),
    # The dictionary overflows part way through a row group.
    "fallback": dict(dictionary_pagesize_limit=60),
    "plain": dict(use_dictionary=False),
}
# Each converts a small integer to a value, and an integer to an SQL literal.
TYPES = {
    "int8": (pa.int8(), int, str),
    "uint16": (pa.uint16(), int, str),
    "int32": (pa.int32(), int, str),
    "int64": (pa.int64(), lambda v: v * 10**12, lambda v: str(v * 10**12)),
    "uint64": (pa.uint64(), lambda v: 2**63 + v, lambda v: f"CAST('{2**63 + v}' AS UBIGINT)"),
    "float32": (pa.float32(), lambda v: v / 2, lambda v: str(v / 2)),
    "float64": (pa.float64(), lambda v: v / 8, lambda v: str(v / 8)),
    "date": (pa.date32(), lambda v: dt.date(2020, 1, 1) + dt.timedelta(v),
             lambda v: f"DATE '{dt.date(2020, 1, 1) + dt.timedelta(v)}'"),
    "timestamp": (pa.timestamp("us"), lambda v: dt.datetime(2020, 1, 1, v), lambda v: f"TIMESTAMP '2020-01-01 {v:02d}:00:00'"),
    "small_decimal": (pa.decimal128(9, 2), lambda v: Decimal(v) / 4, lambda v: str(Decimal(v) / 4)),
    "decimal": (pa.decimal128(15, 2), lambda v: Decimal(v) / 4, lambda v: str(Decimal(v) / 4)),
    "wide_decimal": (pa.decimal128(30, 2), lambda v: Decimal(v) * 10**20, lambda v: f"CAST('{v * 10**20}' AS DECIMAL(30, 2))"),
    "string": (pa.string(), lambda v: f"v{v:02d}", lambda v: f"'v{v:02d}'"),
}


def _table(arrow_type, value):
    # Every group spans 0 to 20, so its bounds exclude nothing between. Group g
    # also holds the odd numbers up to 2g + 1, and 12 comes last in group 3 only.
    def number(i):
        group, row = divmod(i, GROUP)
        if row % 9 == 4:
            return None
        if group == 3 and row > GROUP - 40:
            return 12
        return (0, 20, *range(1, 2 * group + 2, 2))[row * 7 % (group + 3)]
    numbers = [number(i) for i in range(GROUP * GROUPS)]
    return pa.table({"i": pa.array(range(len(numbers))),
                     "v": pa.array([None if n is None else value(n) for n in numbers], arrow_type),
                     "w": pa.array([(i // 70) % 4 * 10 for i in range(len(numbers))]),
                     "t": pa.array([f"t{i % 17}" for i in range(len(numbers))])})


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize("layout", LAYOUTS)
@pytest.mark.parametrize("name", TYPES)
def test_filters_match_a_table(tmp_path, name, layout, workers):
    arrow_type, value, literal = TYPES[name]
    table = _table(arrow_type, value)
    filters = [
        f"v = {literal(12)}", f"v = {literal(14)}", f"v = {literal(7)}", f"v IN ({literal(9)}, {literal(12)})",
        f"v > {literal(6)} AND v < {literal(9)}", f"v = {literal(7)} AND i % 5 <> 2", f"w = 20 AND v = {literal(5)}",
        f"w = 5 OR v = {literal(12)}", f"w = 15 AND v = {literal(0)}", f"v = {literal(5)} AND t LIKE '%1%' AND w > 0",
        # These keep null rows, which no dictionary entry stands for.
        f"coalesce(v, {literal(12)}) = {literal(12)}", f"v IS NULL OR v = {literal(14)}", f"v IS NOT NULL AND v <> {literal(0)}",
    ]
    for version, options in (("1.0", {}), ("2.0", dict(compression="zstd"))):
        path = str(tmp_path / f"v{version[0]}.parquet")
        # Pages of the columns end at different rows.
        pq.write_table(table, path, row_group_size=GROUP, data_page_size=100, write_batch_size=30,
                       data_page_version=version, store_decimal_as_integer=version == "2.0", **options, **LAYOUTS[layout])
        with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as session:
            session.register("ref", table)
            session.register("t", path)
            for where in filters:
                for select in ("SELECT i, v, t FROM {t} WHERE {w} ORDER BY i", "SELECT count(*), sum(w), max(v) FROM {t} WHERE {w}",
                               "SELECT i, t FROM {t} WHERE {w} ORDER BY w DESC, i LIMIT 7", "SELECT v, i FROM {t} WHERE {w} ORDER BY v, i LIMIT 7"):
                    sql = select.format(t="{t}", w=where)
                    expected = pa.table(session.sql(sql.format(t="ref")).collect(max_contexts=1))
                    actual = pa.table(session.sql(sql.format(t="t")).collect(max_contexts=workers))
                    assert actual.equals(expected), (version, sql)


def _pruned(session, sql):
    result = session.sql(sql).collect(max_contexts=1, profile=True)
    scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
    return pa.table(result).num_rows, scan["pages_pruned"], scan["pages_total"]


@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_which_pages_are_skipped(tmp_path, version):
    # Two row groups of four pages for each column. Only the second holds a 5.
    n = [0, 9, None, 0] * 16 + [0, 9, 9, 0] * 15 + [0, 5, None, 9]
    table = pa.table({"n": pa.array(n), "s": pa.array([None if v is None else f"s{v}" for v in n]), "i": pa.array(range(128))})
    path = str(tmp_path / "t.parquet")
    pq.write_table(table, path, row_group_size=64, max_rows_per_page=16, write_batch_size=16, data_page_version=version,
                   use_dictionary=["n", "s"])
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", path)
        assert _pruned(session, "SELECT n FROM t WHERE n = 5") == (1, 4, 8)
        assert _pruned(session, "SELECT s FROM t WHERE s = 's5'") == (1, 4, 8)
        assert _pruned(session, "SELECT n FROM t WHERE n = 4") == (0, 8, 8)
        assert _pruned(session, "SELECT n FROM t WHERE n * 2 + 1 = 11") == (1, 4, 8)
        # Null rows pass, or an entry does.
        assert _pruned(session, "SELECT n FROM t WHERE coalesce(n, 5) = 5") == (18, 0, 8)
        assert _pruned(session, "SELECT n FROM t WHERE n = 0")[1] == 0


@pytest.mark.parametrize("dictionary", [True, False])
def test_an_entry_that_no_selected_row_uses_cannot_fail(tmp_path, dictionary):
    # 1000 does not fit a TINYINT. A null row and one group without it follow.
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"i": range(8), "n": pa.array([1000, 2, 3, 2, None, 2, 2, 3])}), path, row_group_size=5,
                   use_dictionary=dictionary)
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", path)
        def ids(where):
            return pa.table(session.sql(f"SELECT i FROM t WHERE {where} ORDER BY i").collect())["i"].to_pylist()
        assert ids("i <> 0 AND CAST(n AS TINYINT) = 3") == [2, 7]
        assert ids("i <> 0 AND CAST(n AS TINYINT) = 4") == []
        with pytest.raises(ValueError):
            ids("CAST(n AS TINYINT) = 4")


def test_an_earlier_condition_still_fails(tmp_path):
    # No entry of k or s passes, but the condition before them fails first.
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"n": [1000, 2] * 40, "k": [1, 9] * 40, "s": ["a", "z"] * 40}), path)
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", path)
        for absent in ("k = 5", "s = 'm'"):
            assert pa.table(session.sql(f"SELECT n FROM t WHERE {absent} AND CAST(n AS TINYINT) = 2").collect()).num_rows == 0
            with pytest.raises(ValueError):
                session.sql(f"SELECT n FROM t WHERE CAST(n AS TINYINT) = 2 AND {absent}").collect()


@pytest.mark.parametrize("nullable", [True, False])
def test_a_null_that_no_row_holds_cannot_fail(tmp_path, nullable):
    # For null, the first condition asks for more text than an offset can address.
    schema = pa.schema([pa.field("n", pa.int32(), nullable=nullable)])
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"n": [3, 4] * 50}, schema=schema), path)
    with make_runtime() as rt, qe.Session(rt, query_memory_limit="64 MiB") as session:
        session.register("t", path)
        for where, rows in (("length(repeat('x', coalesce(n, 2000000000))) = 3", 50),
                            ("length(repeat('x', coalesce(n, 2000000000))) = 5", 0), ("n = 3", 50), ("n = 5", 0)):
            assert pa.table(session.sql(f"SELECT n FROM t WHERE {where}").collect()).num_rows == rows, where


def test_split_row_groups_and_streams(tmp_path):
    rows = 200_000
    table = pa.table({"k": pa.array([i // 50_000 * 100 + i % 50 for i in range(rows)]), "i": pa.array(range(rows))})
    path = str(tmp_path / "t.parquet")
    pq.write_table(table, path, row_group_size=rows // 2, data_page_size=20_000, use_dictionary=["k"])
    with make_runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("t", path)
        for key in (7, 57, 107, 160, 349):
            expected = [i for i in range(rows) if i // 50_000 * 100 + i % 50 == key]
            got = pa.table(session.sql(f"SELECT i FROM t WHERE k = {key} ORDER BY i").collect(max_contexts=8))
            assert got["i"].to_pylist() == expected
            scan = session.scan_parquet(path)
            assert pa.table(scan.filter(qe.col("k") == key).select("i").stream())["i"].to_pylist() == expected
