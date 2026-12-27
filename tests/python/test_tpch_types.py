"""TPC-H scalar types across Arrow, Parquet, and query operators."""
import os
from collections import Counter
from decimal import Decimal, localcontext

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe


def test_sliced_int32_range_with_cast_bounds():
    values = [-(2**31), -2, -1, None, 0, 1, 2, 2**31 - 1] * 4096
    batch = pa.record_batch({"i": pa.array([0] + values, pa.int32())}).slice(1)
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(batch)
        i = qe.col("i")
        lo, hi = (qe.lit(n).cast(qe.Type.int32) for n in (-1, 2))
        # The selection fits this budget. Materializing both cast bounds per row does not.
        selected = q.filter((i >= lo) & (i < hi)).select(qe.count_rows().alias("n"))
        assert pa.table(selected.collect(memory_limit="256 KiB")).to_pydict() == {"n": [3 * 4096]}
        with pytest.raises(ValueError, match="overflow"):
            q.filter(i < qe.lit(2**31).cast(qe.Type.int32)).select(qe.count_rows()).collect()


def test_sliced_types_group_and_sort():
    data = pa.record_batch({
        "s": ["skip", "é", "", None, "é"],
        "i": pa.array([0, 2, 1, 3, 2], pa.int32()),
        "f": [0., 1., 2., None, 5.],
    }).slice(1)
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(data)
        assert pa.table(query.collect()).equals(pa.Table.from_batches([data]))
        result = query.group_by("s", "i").agg(
            qe.col("f").avg().alias("mean"), qe.col("f").min().alias("low"),
            qe.col("f").max().alias("high")).sort("s")
        assert pa.table(result.collect()).to_pydict() == {
            "s": ["", "é", None], "i": [1, 2, 3], "mean": [2., 3., None],
            "low": [2., 1., None], "high": [2., 5., None]}


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("encoding", ["PLAIN", "dictionary", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"])
def test_string_page_encodings(tmp_path, encoding):
    table = pa.table({"s": ["", None, "prefixα", "prefixβ", "prefixα"] * 113})
    path = tmp_path / "input.parquet"
    pq.write_table(table, path, compression="zstd", use_dictionary=encoding == "dictionary",
                   column_encoding=None if encoding == "dictionary" else encoding)
    with qe.Runtime() as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path)
        assert pa.table(query.collect()).equals(table)
        output = tmp_path / "output.parquet"
        query.write_parquet(output, page_rows=53)
        assert pq.read_table(output).equals(table)


def test_numeric_and_string_expressions():
    data = pa.record_batch({"i": pa.array([4, -2, None], pa.int32()),
                            "f": [2.5, -1., 0.], "s": ["z", "", None]})
    with qe.Runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(data)
        i, f, s = qe.col("i"), qe.col("f"), qe.col("s")
        result = q.select((-i).alias("neg"), (i.cast(qe.Type.float64) / f).alias("div"),
                          ((f * 2.) + 1.).alias("mul"), (s > "").alias("cmp"))
        assert pa.table(result.collect()).to_pydict() == {
            "neg": [-4, 2, None], "div": [1.6, 2., None], "mul": [6., -1., 1.],
            "cmp": [True, False, None]}
        assert pa.table(q.select(i.avg(), s.min(), s.max()).collect()).to_pydict() == {
            "avg(i)": [1.], "min(s)": [""], "max(s)": ["z"]}


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("encoding", ["PLAIN", "dictionary", "DELTA_BINARY_PACKED"])
def test_numeric_parquet(tmp_path, nullable, encoding):
    schema = pa.schema([pa.field("i", pa.int32(), nullable), pa.field("f", pa.float64(), nullable)])
    values = [None if nullable and i % 7 == 1 else i for i in range(1001)]
    table = pa.Table.from_arrays([pa.array(values, pa.int32()), pa.array(values, pa.float64())], schema=schema)
    path = tmp_path / "input.parquet"
    pq.write_table(table, path, compression="NONE", use_dictionary=encoding == "dictionary",
                   column_encoding=None if encoding == "dictionary" else {"i": encoding, "f": "PLAIN"})
    with qe.Runtime() as runtime, qe.Session(runtime) as session:
        q = session.scan_parquet(path)
        assert pa.table(q.collect()).equals(table)
        out = tmp_path / "out.parquet"
        q.write_parquet(out, compression="uncompressed")
        assert pq.read_table(out).equals(table)


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("codec", ["uncompressed", "zstd", "snappy", "lz4"])
def test_written_page_encodings(tmp_path, codec):
    values = list(range(1000))
    table = pa.table({
        "dict_i": pa.array(([0, 1000000, -11] * 334)[:1000], pa.int32()),
        "dict_f": [1.5, 7.5] * 500,
        "dict_s": ["alpha", "omega"] * 500,
        "delta_i": pa.array(values, pa.int32()),
        "prefix_s": [f"shared long prefix {i:05d}" for i in values],
        "length_s": [chr(65 + i % 26) + str(i) for i in values],
    })
    path = tmp_path / "encodings.parquet"
    with qe.Runtime() as runtime, qe.Session(runtime) as session:
        session.from_arrow(table).write_parquet(path, compression=codec)
        assert pa.table(session.scan_parquet(path).collect()).equals(table)
    assert pq.read_table(path).equals(table)
    metadata = pq.read_metadata(path).row_group(0)
    encodings = [metadata.column(i).encodings for i in range(table.num_columns)]
    for actual, expected in zip(encodings, ["RLE_DICTIONARY"] * 3 + [
            "DELTA_BINARY_PACKED", "DELTA_BYTE_ARRAY", "DELTA_LENGTH_BYTE_ARRAY"], strict=True):
        assert expected in actual


def test_float_group_identity_and_sort_order():
    from math import inf, isnan

    data = pa.record_batch({"f": [float("nan"), -0., inf, None, float("nan"), 0., -inf]})
    with qe.Runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(data).group_by("f").agg(qe.count_rows().alias("n")).sort("f")
        result = pa.table(query.collect()).to_pydict()
    assert result["f"][:3] == [-inf, 0., inf]
    assert isnan(result["f"][3]) and result["f"][4] is None
    assert result["n"] == [1, 2, 1, 2, 1]


def test_parallel_string_groups_remap_dictionary_ids():
    batches = [pa.record_batch({"s": [key, "x"] * 20000, "n": [n, n] * 20000})
               for n, key in enumerate(["z", "a", "m", "β"])]
    data = pa.Table.from_batches(batches)
    with qe.Runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        result = session.from_arrow(data).group_by("s").agg(qe.col("n").sum().alias("total")).sort("s")
        assert pa.table(result.collect(max_contexts=4)).to_pydict() == {
            "s": ["a", "m", "x", "z", "β"], "total": [20000, 40000, 120000, 0, 60000]}


def test_decimal_average_uses_wide_group_partials():
    from decimal import Decimal

    value = Decimal("9" * 38)
    data = pa.record_batch({"d": pa.array([value, value, None], pa.decimal128(38, 0)),
                            "key": ["a", "a", "a"]})
    with qe.Runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(data)
        for result in [query.select(qe.col("d").avg().alias("mean")),
                       query.group_by("key").agg(qe.col("d").avg().alias("mean"))]:
            assert pa.table(result.collect()).column("mean").to_pylist() == [float(value)]


@pytest.mark.parametrize("grouped", [False, True])
def test_monotonic_string_extrema_fit_query_budget(grouped):
    def word(i):
        return f"{i:04d}-" + "é" * 32

    # Each input batch fits comfortably. Every non-null row replaces a winner.
    batches = [pa.record_batch({
        "key": [i % 2 for i in range(start, start + 64)],
        "asc": [word(i) for i in range(start, start + 64)],
        "desc": [word(4095 - i) for i in range(start, start + 64)],
    }) for start in range(0, 4096, 64)]
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches(batches))
        extremes = [qe.col("asc").max().alias("hi"), qe.col("desc").min().alias("lo")]
        if grouped:
            query = query.group_by("key").agg(*extremes).sort("key")
            expected = {"key": [0, 1], "hi": [word(4094), word(4095)], "lo": [word(1), word(0)]}
        else:
            query = query.select(*extremes)
            expected = {"hi": [word(4095)], "lo": [word(0)]}
        assert pa.table(query.collect(memory_limit="192 KiB", max_contexts=1)).to_pydict() == expected


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_parquet_large_string_literal_min(tmp_path):
    path = tmp_path / "rows.parquet"
    pq.write_table(pa.table({"id": [1, 2, 3]}), path)
    value = "é" * (256 * 1024)
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path).select(qe.lit(value).min().alias("winner"))
        with pytest.raises(qe.ResourceLimitError):
            query.collect(memory_limit="128 KiB", max_contexts=1)
        result = query.collect(memory_limit="4 MiB", max_contexts=1)
        assert pa.table(result).column("winner").to_pylist() == [value]


@pytest.mark.parametrize("k", [0, 13, 128, 4097])
def test_topk_sliced_stable_ties(k):
    rows = [(None if i % 5 == 0 else i % 3, i % 4, i) for i in range(4096)]
    table = pa.table({name: [r[c] for r in rows] for c, name in enumerate(("a", "b", "id"))})
    table = pa.Table.from_batches(table.slice(1).to_batches(max_chunksize=113))
    expected = sorted(rows[1:], key=lambda r: (r[0] is not None, r[0], -r[1]))[:k]
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        q = session.from_arrow(table).sort(qe.SortKey("a", nulls_first=True), qe.SortKey("b", descending=True, nulls_first=True))
        assert pa.table(q.limit(k).collect())["id"].to_pylist() == [r[2] for r in expected]


def test_topk_under_small_index_budget():
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(pa.record_batch({"x": range(32768)})).sort(qe.SortKey("x", descending=True))
        assert pa.table(q.limit(3).collect(memory_limit="480 KiB"))["x"].to_pylist() == [32767, 32766, 32765]
        assert rt.stats()["working_live_bytes"] == 0


def test_short_pair_group_keys_with_mixed_batches():
    pairs = [("A", "F"), ("C", "H"), ("N", "O"), ("", "F"), ("long key" * 9, "F"),
             ("\0", "F"), (None, "F"), ("A", None), ("é", "F")]
    rows = [pairs[i % 3] if i < 33001 else pairs[i % len(pairs)] for i in range(70003)]
    batches = [
        pa.record_batch({"a": [a for a, b in chunk], "b": [b for a, b in chunk]})
        for chunk in (rows[:33001], rows[33001:])
    ]
    table = pa.Table.from_batches(batches).slice(1)
    with qe.Runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        result = pa.table(session.from_arrow(table).group_by("a", "b").agg(qe.count_rows().alias("n")).collect())
        assert {(r["a"], r["b"]): r["n"] for r in result.to_pylist()} == Counter(rows[1:])


def test_grouped_narrow_decimal_products_and_fallback():
    with localcontext() as ctx:
        ctx.prec = 60
        raw = [0, 10, -100, 2**31, 2**63 - 1, -(2**63), 10**19] * 9
        v = [Decimal(x).scaleb(-2) for x in raw]
        t = pa.table({"key": [i % 3 for i in range(len(v))],
                      "v": pa.array(v, pa.decimal128(24, 2))}).slice(1)
        with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
            col = qe.col("v")
            expression = (Decimal("1") - col) * Decimal("1.03") + col
            q = session.from_arrow(t).group_by("key").agg(expression.sum().alias("s"))
            got = pa.table(q.collect()).to_pylist()
            assert {r["key"]: r["s"] for r in got} == {
                k: sum((1 - v[i]) * Decimal("1.03") + v[i] for i in range(1, len(v)) if i % 3 == k)
                for k in range(3)}
            with pytest.raises(ValueError, match="overflow"):
                session.from_arrow(t).group_by("key").agg((col * col).sum()).collect()
            assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_physical_int64_decimal_group_expressions(tmp_path):
    # Four-lane blocks include 32-bit product overflow, 64-bit product overflow,
    # cancellation, and a scalar tail. Parquet exposes the physical INT64 lanes.
    values = [1, -9, 30, 12, 2**31, 2**32, -10**17] * 75
    with localcontext() as ctx:
        ctx.prec = 60
        data = [Decimal(n).scaleb(-2) for n in values]
        path = tmp_path / "narrow.parquet"
        pq.write_table(pa.table({"k": [i % 2 for i in range(len(data))],
                                 "x": pa.array(data, pa.decimal128(18, 2))}), path,
                       store_decimal_as_integer=True, use_dictionary=False, compression="NONE")
        assert pq.ParquetFile(path).schema.column(1).physical_type == "INT64"
        with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
            x = qe.col("x")
            result = session.scan_parquet(path).group_by("k").agg(
                ((Decimal("1") - x) * (x + Decimal("2"))).sum().alias("s"))
            got = {r["k"]: r["s"] for r in pa.table(result.collect()).to_pylist()}
            assert got == {k: sum((1 - d) * (d + 2) for d in data[k::2]) for k in (0, 1)}


def test_string_group_budget_exhaustion_releases_each_query():
    table = pa.table({"key": [f"customer-{i:06d}-long-key" for i in range(4096)]})
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        def grouped():
            return session.from_arrow(table).group_by("key").agg(qe.count_rows())

        # One context makes the allocation order independent of worker scheduling.
        # Vary the available capacity as the string index and group buffers grow.
        for kib in range(32, 256, 2):
            with pytest.raises(qe.ResourceLimitError):
                grouped().collect(memory_limit=kib * 1024)
            stats = rt.stats()
            assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0
        assert pa.table(grouped().collect()).num_rows == table.num_rows


def test_high_cardinality_string_keys_merge_and_release():
    keys = [f"customer-{i:06d}-long-key" for i in range(36007)]
    first = pa.record_batch({"key": keys})
    second = pa.record_batch({"key": keys[::-1]})
    with qe.Runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        table = pa.Table.from_batches([first, second])
        with pytest.raises(qe.ResourceLimitError):
            session.from_arrow(table).group_by("key").agg(qe.count_rows()).collect(memory_limit="512 KiB")
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0
        q = session.from_arrow(table)
        result = pa.table(q.group_by("key").agg(qe.count_rows().alias("n")).collect())
        assert dict(zip(result["key"].to_pylist(), result["n"].to_pylist(), strict=True)) == dict.fromkeys(keys, 2)
        assert result.num_rows == len(keys)
        assert rt.stats()["working_live_bytes"] == 0


def test_decimal_sum_and_avg_when_group_count_grows():
    keys = [0, 1, 2] * 1024 + list(range(32)) * 8
    values = [None if k == 1 or i % 11 == 0 else Decimal(i % 23 - 7) for i, k in enumerate(keys)]
    table = pa.table({"k": keys, "v": pa.array(values, pa.decimal128(15, 2))})
    table = pa.Table.from_batches(table.to_batches(max_chunksize=1024))
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        v = qe.col("v")
        q = session.from_arrow(table).group_by("k").agg(v.avg().alias("avg"), v.sum().alias("sum"))
        rows = pa.table(q.collect()).to_pylist()
        for row in rows:
            group = [v for k, v in zip(keys, values, strict=True) if k == row["k"] and v is not None]
            assert row["sum"] == (sum(group) if group else None)
            assert row["avg"] == (pytest.approx(float(sum(group) / len(group))) if group else None)
        assert {r["k"] for r in rows} == set(keys)


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_grouped_decimal_partial_sums_exceed_int64(tmp_path):
    # A single group's values at every fourth position exceed INT64_MAX in
    # a 512-row block. The neighboring group has the opposite sign.
    keys = [i % 4 for i in range(1031)]
    unit = 10**17
    amounts = [Decimal(unit if k == 0 else -unit if k == 1 else k) for k in keys]
    path = tmp_path / "wide-partials.parquet"
    pq.write_table(pa.table({"k": keys, "v": pa.array(amounts, pa.decimal128(18, 0))}),
                   path, store_decimal_as_integer=True, use_dictionary=False)
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        v = qe.col("v")
        query = session.scan_parquet(path).group_by("k").agg(v.sum().alias("s"), qe.count_rows().alias("n"))
        assert {r["k"]: (r["s"], r["n"]) for r in pa.table(query.collect()).to_pylist()} == {
            0: (258 * unit, 258), 1: (-258 * unit, 258), 2: (516, 258), 3: (771, 257)}
