from collections import Counter
import gc
import os
import struct
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime


def rows(table):
    return Counter(tuple(row.values()) for row in table.to_pylist())


@pytest.mark.parametrize("contexts", [1, 4])
def test_grouped_nullable_tuples(contexts):
    data = pa.record_batch({
        "k": [1, 1, 2, None, None, 0, 1, 2] * 10001,
        "b": [True, True, False, False, False, None, False, False] * 10001,
        "v": [10, None, 7, 3, 4, 5, 20, None] * 10001,
    })
    with make_runtime(cpu_threads=4, memory_limit="64 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="32 MiB") as session:
            source = session.from_arrow(data)
            builder = source.group_by("k", qe.col("b"))
            del source
            gc.collect()
            query = builder.agg(qe.col("v").sum().alias("s"),
                                qe.col("v").count().alias("n"), qe.count_rows().alias("rows"))
            result = pa.table(query.collect(max_contexts=contexts))
            assert rows(result) == Counter({
                (None, False, 70007, 20002, 20002): 1,
                (0, None, 50005, 10001, 10001): 1,
                (1, False, 200020, 10001, 10001): 1,
                (1, True, 100010, 10001, 20002): 1,
                (2, False, 70007, 10001, 20002): 1,
            })
            with query.stream(max_contexts=contexts) as stream:
                retained = pa.RecordBatchReader.from_stream(stream).read_all()
            assert runtime.stats()["working_live_bytes"] == 0
    assert rows(retained) == rows(result)


def test_dirty_null_keys_and_overflow():
    key = pa.Array.from_buffers(pa.int64(), 3,
                                [pa.py_buffer(b"\x04"), pa.py_buffer(struct.pack("<qqq", 111, -222, 0))])
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"k": key, "v": [2**63 - 1, 1, None]}))
        result = q.group_by("k").agg(qe.col("v").sum().alias("s"),
                                    qe.col("v").count().alias("n"), qe.count_rows().alias("rows")).collect()
        assert rows(pa.table(result)) == Counter({(None, -(2**63), 2, 2): 1, (0, None, 0, 1): 1})
        assert rows(pa.table(q.group_by("k").agg().collect())) == Counter({(None,): 1, (0,): 1})
        empty = q.filter(qe.lit(False)).group_by("k").agg(qe.count_rows())
        assert pa.table(empty.collect()).num_rows == 0
        with empty.stream() as stream:
            assert pa.RecordBatchReader.from_stream(stream).read_all().num_rows == 0
        with pytest.raises(ValueError):
            q.group_by().agg(qe.count_rows())
        with pytest.raises(ValueError):
            q.group_by("missing").agg(qe.count_rows())
        with pytest.raises(ValueError):
            q.group_by("k").agg(qe.col("v"))
        with pytest.raises(ValueError):
            q.group_by("k").agg(qe.count_rows().alias("k"))


@pytest.mark.parametrize("codec", ["NONE", "zstd"])
@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_parquet_grouping_prunes_and_hydrates(tmp_path, codec):
    path = tmp_path / "groups.parquet"
    table = pa.table({"filter": [0, 0, 1, None, 0, 1, 0, 1] * 20001,
                      "key": [1, 1, 2, 3, None, 2, 1, 2] * 20001,
                      "value": [10, None, 20, 30, 40, 50, 60, 70] * 20001,
                      "unused": [99] * 160008})
    pq.write_table(table, path, compression=codec, data_page_version="2.0",
                   row_group_size=4097, max_rows_per_page=257, dictionary_pagesize_limit=128)
    bad = pq.read_metadata(path).row_group(0).column(3)
    with path.open("r+b") as file:
        file.seek(bad.dictionary_page_offset)
        file.write(b"\xff" * bad.total_compressed_size)
    with make_runtime(cpu_threads=4, io_threads=2, memory_limit="32 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="16 MiB") as session:
            query = session.scan_parquet(str(path)).select(
                qe.col("filter").alias("f"), (qe.col("key") + 1).alias("k"), qe.col("value").alias("v"))
            query = query.filter(qe.col("f") < 1).group_by("k").agg(
                (qe.col("v") + 1).sum().alias("s"), qe.col("v").count().alias("n"), qe.count_rows().alias("rows"))
            for contexts in (1, 4):
                assert rows(pa.table(query.collect(max_contexts=contexts))) == Counter({
                    (2, 1440072, 40002, 60003): 1, (None, 820041, 20001, 20001): 1})
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0


def test_grouped_stream_growth_budget_and_teardown():
    batch = pa.record_batch({"k": range(98305), "v": [1] * 98305})
    held = []
    with make_runtime(cpu_threads=1, memory_limit="32 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="24 MiB") as session:
            query = session.from_arrow(batch).group_by("k").agg(qe.col("v").sum().alias("s"))
            with pytest.raises(qe.ResourceLimitError):
                query.collect(memory_limit="128 KiB")
            assert runtime.stats()["working_live_bytes"] == 0
            with query.stream(max_contexts=4) as stream:
                held = list(stream)
            assert len(held) >= 4
            assert all(b.num_rows <= 32768 for b in held)
            assert runtime.stats()["working_live_bytes"] == 0
    result = pa.Table.from_batches([pa.record_batch(b) for b in held]).sort_by("k")
    assert result.to_pydict() == {"k": list(range(98305)), "s": [1] * 98305}


@pytest.mark.parametrize("threads", [1, 8])
def test_overlapping_high_cardinality_groups(threads):
    # Each repeated batch contributes to the same keys from a different morsel.
    keys = list(range(-65536, 65537))
    batch = pa.record_batch({
        "k": pa.array(keys, type=pa.int32()),
        "d": pa.array([None if k % 3 == 0 else k for k in keys], type=pa.date32()),
        "v": pa.array([None if k == 0 else (1 << 62) for k in keys], type=pa.int64()),
    })
    data = pa.Table.from_batches([batch] * 4)
    with make_runtime(cpu_threads=threads, memory_limit="256 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="192 MiB") as session:
            def aggregate():
                return session.from_arrow(data).group_by("k", "d").agg(
                    qe.col("v").sum().alias("s"), qe.count_rows().alias("n"))

            with pytest.raises(qe.ResourceLimitError):
                aggregate().collect(memory_limit="1 MiB")
            assert runtime.stats()["active_reserved_bytes"] == runtime.stats()["working_live_bytes"] == 0
            result = pa.table(aggregate().collect()).sort_by("k")
            assert result["k"].combine_chunks().equals(batch["k"])
            assert result["d"].combine_chunks().equals(batch["d"])
            assert result["s"].to_pylist() == [None if k == 0 else 0 for k in keys]
            assert result["n"].to_pylist() == [4] * len(keys)
            distinct = pa.table(session.from_arrow(data).group_by("k", "d").agg().collect()).sort_by("k")
            assert distinct.equals(pa.Table.from_batches([batch]).select(["k", "d"]))
            assert runtime.stats()["active_reserved_bytes"] == runtime.stats()["working_live_bytes"] == 0


def test_parallel_merge_uses_string_values_across_batches():
    names = [f"group-{i}" for i in range(65537)]
    # Reverse insertion order so local string IDs cannot identify a shared key.
    a = pa.record_batch({"k": names, "v": ["beta"] * len(names)})
    b = pa.record_batch({"k": names[::-1], "v": ["alpha"] * len(names)})
    with make_runtime(cpu_threads=8, memory_limit="256 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="192 MiB") as session:
            source = session.from_arrow(pa.Table.from_batches([a, b, a, b]))
            result = pa.table(source.group_by("k").agg(
                qe.col("v").min().alias("first"), qe.count_rows().alias("n")).collect())
            assert result.num_rows == len(names)
            assert set(result["k"].to_pylist()) == set(names)
            assert result["first"].to_pylist() == ["alpha"] * len(names)
            assert result["n"].to_pylist() == [4] * len(names)
            assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("threads", [1, 8])
@pytest.mark.parametrize("key_type", [pa.int32(), pa.int64()])
def test_integer_runs_across_batches_and_disordered_tail(threads, key_type):
    from decimal import Decimal
    from random import Random

    low = -(1 << (key_type.bit_width - 1))
    high = -(low + 1)
    keys = [low] + [i // 3 for i in range(135001)] + [high]
    random = Random(742)
    tail = [random.randrange(-200, 200) for _ in range(65539)] + [high, None, None]
    with make_runtime(cpu_threads=threads, memory_limit="96 MiB") as runtime, qe.Session(runtime, query_memory_limit="64 MiB") as session:
        for input_keys in (keys, keys + tail):
            values = [None if k == high or i % 9 == 0 else Decimal(i % 11 - 5)
                      for i, k in enumerate(input_keys)]
            table = pa.table({"k": pa.array(input_keys, key_type),
                              "v": pa.array(values, pa.decimal128(15, 2))})
            batches = table.to_batches(max_chunksize=16385)
            def source():
                return session.from_arrow(pa.Table.from_batches(batches))
            def sums():
                return source().group_by("k").agg(qe.col("v").sum().alias("total"))
            with pytest.raises(qe.ResourceLimitError):
                sums().collect(memory_limit="128 KiB")
            assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
            expected = {}
            for k, v in zip(input_keys, values):
                total = expected.setdefault(k, None)
                if v is not None:
                    expected[k] = (total or 0) + v
            result = pa.table(sums().collect())
            assert result.num_rows == len(expected)
            assert dict(zip(result["k"].to_pylist(), result["total"].to_pylist())) == expected
            distinct = pa.table(source().group_by("k").agg().collect())
            assert Counter(distinct["k"].to_pylist()) == Counter(expected.keys())
            assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("threads", [1, 8])
def test_dense_integer_distinct_with_sparse_batches(threads):
    from random import Random

    gen = Random(289)
    dense = [gen.randrange(-2048, 2048) for _ in range(32768)]
    tail = [None, -(1 << 63), 1 << 42, (1 << 63) - 1, 0, -2048]
    batches = [pa.record_batch({"k": dense})] * 4 + [pa.record_batch({"k": tail})]
    table = pa.Table.from_batches(batches)
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        got = pa.table(session.from_arrow(table).group_by("k").agg().collect())
        assert Counter(got["k"].to_pylist()) == Counter(set(dense + tail))


def test_decimal_sum_filter_preserves_nulls_scales_and_overflow():
    from decimal import Decimal

    data = pa.table({"k": [1, 2, 3, 4, 5, 5],
                     "v": pa.array([None, -120, 0, 201, 200, 2], pa.decimal128(15, 2))})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        def summed(table):
            return session.from_arrow(table).group_by("k").agg(qe.col("v").sum().alias("s"))
        for threshold, expected in ((Decimal("200"), [4, 5]), (Decimal("-0.001"), [3, 4, 5]),
                                    (Decimal("1000"), [])):
            result = summed(data).filter(qe.col("s") > threshold).collect()
            assert sorted(pa.table(result)["k"].to_pylist()) == expected
        maximum = Decimal("9" * 38)
        bad = pa.table({"k": [1, 1], "v": pa.array([maximum, maximum], pa.decimal128(38, 0))})
        with pytest.raises(ValueError, match="decimal sum overflow"):
            summed(bad).filter(qe.col("s") < Decimal("0")).collect()
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("precision", [9, 18])
@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_sum_of_narrow_decimal_runs_with_null_key(tmp_path, precision):
    from decimal import Decimal

    count = 131073
    keys = [i // 3 if i % 4096 else None for i in range(count)]
    limit = 10 ** precision - 1
    values = [1 if key is None else limit if i % 9 < 4 else -limit for i, key in enumerate(keys)]
    amounts = pa.array(values, pa.decimal128(precision, 0))
    path = tmp_path / "narrow.parquet"
    pq.write_table(pa.table({"k": pa.array(keys, pa.int32()), "v": amounts}), path,
                   row_group_size=16385, compression="zstd", store_decimal_as_integer=True, use_dictionary=False)
    expected = Counter()
    for k, v in zip(keys, values):
        expected[k] += v
    with make_runtime(cpu_threads=8) as rt, qe.Session(rt) as session:
        grouped = session.scan_parquet(str(path)).group_by("k").agg(qe.col("v").sum().alias("s"))
        for contexts in (1, 8):
            for bound in (0, expected[None]):
                result = pa.table(grouped.filter(qe.col("s") == Decimal(bound)).collect(max_contexts=contexts))
                assert rows(result) == Counter((k, total) for k, total in expected.items() if total == bound)
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("threads", [1, 8])
def test_count_distinct_tuples_by_prefix(threads):
    names = ["", "blue", "red", None]
    keys = [(names[i % 4], (i // 4) % 9, None if i % 31 == 0 else i % 16003)
            for i in range(80001)]
    first = pa.record_batch(dict(zip(("label", "n", "entity"), zip(*keys))))
    reverse = first.take(pa.array(range(len(keys) - 1, -1, -1)))
    data = pa.Table.from_batches([first, reverse, first])
    expected = Counter((label, n) for label, n, entity in set(keys))
    with make_runtime(cpu_threads=threads, memory_limit="256 MiB") as rt, qe.Session(rt, query_memory_limit="128 MiB") as session:
        distinct = session.from_arrow(data).group_by("label", "n", "entity").agg()
        counted = distinct.group_by("label", "n").agg(qe.count_rows().alias("number"))
        result = pa.table(counted.collect())
        assert rows(result) == Counter((label, n, count) for (label, n), count in expected.items())
        assert result.column_names == ["label", "n", "number"]
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


def test_mixed_column_groups_preserve_empty_nulls_and_offsets():
    from random import Random

    gen = Random(484)
    keys = [(gen.choice(["", "m", None, "é"]), gen.choice([None, 3, -(1 << 31)]),
             gen.choice(["", "m", None, "æ"]), gen.choice([None, 0, (1 << 63) - 1]))
            for _ in range(20001)]
    batch = pa.record_batch([pa.array(c, t) for c, t in zip(zip(*keys),
                             (pa.string(), pa.int32(), pa.string(), pa.int64()))],
                            names=["a", "b", "c", "d"]).slice(1)
    expected = Counter(keys[1:])
    with make_runtime(cpu_threads=8) as rt, qe.Session(rt) as session:
        q = session.from_arrow(batch).group_by("a", "b", "c", "d").agg(qe.count_rows())
        assert rows(pa.table(q.collect())) == Counter((*k, n) for k, n in expected.items())


def test_wide_grouped_sum_cancels_intermediate_overflow():
    from decimal import Decimal

    maximum = 10 ** 38 - 1
    values = [maximum, -maximum, maximum, -maximum, -maximum, maximum,
              -maximum, maximum, None, None, 7, -7]
    source = pa.table({"k": [0, 1] * 6,
                       "v": pa.array([None if x is None else Decimal(x) for x in values],
                                     pa.decimal128(38, 0))})
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        grouped = session.from_arrow(source).group_by("k").agg(qe.col("v").sum().alias("s"))
        assert rows(pa.table(grouped.collect())) == Counter([(0, 7), (1, -7)])
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("outlier", [65534, 65535, -1, 2**50])
def test_distinct_prefix_count_with_late_integer_and_nullable_suffix(outlier):
    keys = [("x" if i % 2 else "", None if i % 3 else "é", i % 13,
             None if i % 7 == 0 else i % 101) for i in range(24001)]
    keys.extend([("x", None, outlier, None), ("x", None, outlier, outlier)])
    batch = pa.record_batch(dict(zip(("a", "b", "n", "v"), zip(*keys))))
    data = pa.Table.from_batches([batch, batch, batch])
    with make_runtime(cpu_threads=8) as rt, qe.Session(rt) as session:
        for prefix in [("a", "b"), ("a", "b", "n")]:
            expected = Counter(key[:len(prefix)] for key in set(keys))
            distinct = session.from_arrow(data).group_by("a", "b", "n", "v").agg()
            result = pa.table(distinct.group_by(*prefix).agg(qe.count_rows()).collect(max_contexts=8))
            assert rows(result) == Counter((*key, count) for key, count in expected.items())


def test_partitioned_distinct_prefix_after_cardinality_changes():
    # Change from distinct keys to one repeated key, then revisit the first keys.
    n = 90001
    keys = [(None if i % 13 == 0 else str(i % 541), i % 113, i % 7, i)
            for i in range(n)]
    keys += [keys[17]] * n + keys[::-1]
    batch = pa.record_batch(dict(zip(("a", "b", "c", "d"), zip(*keys))))
    table = pa.Table.from_batches([batch.slice(i, 4093) for i in range(0, len(keys), 4093)])
    expected = Counter(key[:3] for key in set(keys))
    with make_runtime(cpu_threads=8) as rt, qe.Session(rt) as session:
        def query():
            distinct = session.from_arrow(table).group_by("a", "b", "c", "d").agg()
            return distinct.group_by("a", "b", "c").agg(qe.count_rows())
        with pytest.raises(qe.ResourceLimitError):
            query().collect(memory_limit="1 MiB")
        with query().stream() as stream:
            next(iter(stream))
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0
        assert rows(pa.table(query().collect())) == Counter((*k, n) for k, n in expected.items())


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_ordered_sum_filter_across_batch_boundaries(tmp_path):
    from decimal import Decimal

    n = 330007
    keys = pa.array([i // 3 for i in range(n)], type=pa.int32())
    values = [100 if i // 3 % 4001 == 0 else -1 for i in range(n)]
    data = pa.table({"k": keys, "v": pa.array(values, pa.decimal128(9, 0))})
    path = tmp_path / "ordered.parquet"
    pq.write_table(data, path, compression="zstd", row_group_size=16384, store_decimal_as_integer=True)
    with make_runtime(cpu_threads=8) as rt, qe.Session(rt) as session:
        groups = session.scan_parquet(path).group_by("k").agg(qe.col("v").sum().alias("s"))
        query = groups.filter(qe.col("s") > Decimal(0))
        expected = Counter((k, min(3, n - 3 * k) * 100) for k in range(0, (n + 2) // 3, 4001))
        assert rows(pa.table(query.collect())) == expected


def test_distinct_prefix_repeated_tail_fits_working_budget():
    n = 32768
    batch = pa.record_batch({"a": [1] * n, "b": [2] * n, "c": list(range(64)) + [64] * (n - 64)})
    last = pa.record_batch({"a": [1], "b": [2], "c": [65]})
    table = pa.Table.from_batches([batch] * 4 + [last] * 4)
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        distinct = session.from_arrow(table).group_by("a", "b", "c").agg()
        query = distinct.group_by("a", "b").agg(qe.count_rows().alias("n"))
        assert pa.table(query.collect(max_contexts=2, memory_limit="1 MiB")).to_pylist() == [
            {"a": 1, "b": 2, "n": 66}]


def test_parallel_merge_with_more_contexts_than_eight():
    # Sixteen contexts each hold every key, so the merge splits into sixteen
    # destinations and each context frees its own merged input.
    n = 40_000
    names = [f"group-{i}" for i in range(n)]
    batches = [pa.record_batch({"k": names if b % 2 else names[::-1],
                                "i": list(range(n)) if b % 2 else list(range(n))[::-1],
                                "v": [b] * n}) for b in range(16)]
    # The peak depends on how the scheduler shares the batches out. On main it
    # reached 123 MiB of the default 128 MiB, so the limits are explicit here.
    with make_runtime(cpu_threads=16, memory_limit="1 GiB") as runtime, \
            qe.Session(runtime, query_memory_limit="512 MiB") as session:
        query = session.from_arrow(pa.Table.from_batches(batches)).group_by("k", "i").agg(
            qe.col("v").sum().alias("total"), qe.count_rows().alias("n"))
        result = pa.table(query.collect(max_contexts=16))
        assert rows(result) == Counter((name, i, sum(range(16)), 16) for i, name in enumerate(names))
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def _appended_batches(profile):
    return sum(span["name"] == "GroupBy.Append" for span in profile.spans)


@pytest.mark.parametrize("contexts", [1, 4])
@pytest.mark.parametrize("pattern", ["unique", "repeated far apart", "adjacent pairs", "unique then few"])
def test_string_keys_appended_without_lookup(contexts, pattern):
    # A context stops interning a string key column when nearly every row
    # brings a new string, and stores such rows as groups without a lookup.
    # It may then hold one key several times, and the merge must leave one
    # group per key. Each of four contexts needs over 16,384 strings before it
    # can start. A single context has no merge to rely on and keeps its lookups.
    n = 240_000
    ids = {
        "unique": list(range(n)),
        "repeated far apart": [i % (n // 2) for i in range(n)],
        "adjacent pairs": [i // 2 for i in range(n)],
        "unique then few": list(range(n // 2)) + [i % 300 for i in range(n // 2)],
    }[pattern]
    table = pa.table({
        "id": pa.array([None if i % 97 == 0 else i for i in ids], pa.int64()),
        "name": pa.array([None if i % 89 == 0 else f"customer-{i:09d}-with-a-long-name" for i in ids]),
        "tag": [f"tag-{i % 3}" for i in ids],
        "v": pa.array([i % 11 for i in range(n)], pa.int64()),
        "w": [f"w{i % 13}" for i in range(n)],
    })
    table = pa.Table.from_batches(table.to_batches(max_chunksize=4096))
    expected = table.group_by(["id", "name", "tag"]).aggregate(
        [([], "count_all"), ("v", "sum"), ("v", "max"), ("w", "min")])
    with make_runtime(cpu_threads=contexts, memory_limit="1 GiB") as runtime, \
            qe.Session(runtime, query_memory_limit="512 MiB") as session:
        query = session.from_arrow(table).group_by("id", "name", "tag").agg(
            qe.count_rows().alias("n"), qe.col("v").sum().alias("total"),
            qe.col("v").max().alias("largest"), qe.col("w").min().alias("first"))
        result = query.collect(max_contexts=contexts, profile=True)
        assert rows(pa.table(result)) == rows(expected.select(
            ["id", "name", "tag", "count_all", "v_sum", "v_max", "w_min"]))
        # Whether four contexts append depends on how the scheduler shares the
        # batches out; the native state test covers that. One context never may.
        if contexts == 1:
            assert _appended_batches(result.profile) == 0
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def test_string_keys_with_few_values_stay_interned(tmp_path):
    # A string column with few values keeps its lookups even when every row
    # is a new group. So does any plan that can spill: the spill reads a
    # context's groups as one per key.
    n = 120_000
    few = pa.table({"id": pa.array(range(n), pa.int64()), "tag": [f"tag-{i % 5}" for i in range(n)]})
    many = pa.table({"name": [f"customer-{i:09d}-with-a-long-name" for i in range(n)]})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches(few.to_batches(max_chunksize=4096)))
        result = query.group_by("id", "tag").agg(qe.count_rows().alias("n")).collect(profile=True)
        assert pa.table(result).num_rows == n and _appended_batches(result.profile) == 0
    with make_runtime(cpu_threads=2, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches(many.to_batches(max_chunksize=4096)))
        result = query.group_by("name").agg(qe.count_rows().alias("n")).collect(profile=True)
        assert pa.table(result).num_rows == n and _appended_batches(result.profile) == 0


@pytest.mark.parametrize("mixed", [False, True])
def test_partitioned_text_keys_across_handover(mixed):
    # The first two keys share a partition and the full 32-bit SwissTable
    # hash on 64-bit libstdc++. Repeat the first batches after handover.
    special = ["key-0394710", "key-0521948", "", None, "a\0b", "a"]
    keys = special + [f"item-{i}" for i in range(40000)]
    tail = ["x" * size for size in (65535, 65536, (1 << 20) + 1)]
    values = keys + tail + keys + tail + special
    nums = [i % 3 if i % 5 else None for i in range(len(values))]
    data = pa.table({"s": [s.upper() if s else s for s in values] if mixed else values, "n": nums})
    data = pa.Table.from_batches(data.to_batches(max_chunksize=2048))
    with make_runtime(cpu_threads=2, memory_limit="256 MiB") as rt, qe.Session(rt) as session:
        fields = ["n", qe.col("s").lower().alias("folded")] if mixed else ["s"]
        query = session.from_arrow(data).group_by(*fields).agg(qe.count_rows().alias("c"))
        result = query.collect(memory_limit="96 MiB", max_contexts=2, profile=True)
        assert any(span["name"] == "GroupBy.RadixBuild" for span in result.profile.spans)
        counts = Counter(zip(nums, values)) if mixed else Counter((s,) for s in values)
        assert rows(pa.table(result)) == Counter((*key, count) for key, count in counts.items())
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


def test_partitioned_text_extremes_of_repeated_keys():
    # Rows of a key come close together, so most of them join one that waits for its partition. For `rise` the
    # first row of a key has the smallest text, for `fall` the last one. The third column changes the winner at times.
    n, groups = 160_000, 40_000  # One of the two contexts gets at least 20,000 groups, enough for partitions.
    keys = [i * groups // n + i % 3 for i in range(n)]
    texts = {"rise": [f"{i:07d}" for i in range(n)], "fall": [None if i % 11 == 0 else f"{n - i:07d}" for i in range(n)],
             "word": [("", "é", "z", None, "zz")[i * 7 % 5] for i in range(n)]}
    table = pa.table({"k": [f"key {k}" for k in keys], "v": pa.array(range(n), pa.int64()), **texts})
    want = {}
    for k, v, *row in zip(*(table[name].to_pylist() for name in ("k", "v", "rise", "fall", "word"))):
        want.setdefault(k, []).append((v, *row))
    expected = Counter()
    for k, members in want.items():
        v, rise, fall, word = ([x for x in column if x is not None] for column in zip(*members))
        low, high = (lambda x: min(x, key=str.encode, default=None)), (lambda x: max(x, key=str.encode, default=None))
        expected[(k, low(rise), high(rise), low(fall), low(word), high(word), sum(v), len(members))] += 1
    table = pa.Table.from_batches(table.to_batches(max_chunksize=4096))
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        rise, fall, word = (qe.col(name) for name in texts)
        query = session.from_arrow(table).group_by("k").agg(
            rise.min().alias("a"), rise.max().alias("b"), fall.min().alias("c"), word.min().alias("d"), word.max().alias("e"),
            qe.col("v").sum().alias("f"), qe.count_rows().alias("g"))
        result = query.collect(memory_limit="96 MiB", max_contexts=2, profile=True)
        assert any(span["name"] == "GroupBy.RadixBuild" for span in result.profile.spans)
        assert rows(pa.table(result)) == expected
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


def test_partitioned_string_counts_spill(spill_path):
    keys = [f"prefix-{i:06d}" for i in range(80000)] + [None, "", "prefix-000000"]
    table = pa.table({"s": keys + keys})
    table = pa.Table.from_batches(table.to_batches(max_chunksize=2048))
    with make_runtime(cpu_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as session:
        query = session.from_arrow(table).group_by("s").agg(qe.count_rows().alias("c"))
        stream = query.stream(memory_limit="32 MiB", max_contexts=2, profile=True)
        assert rows(pa.table(stream)) == Counter((s, 2 * n) for s, n in Counter(keys).items())
        assert any(span["name"] == "GroupBy.RadixBuild" for span in stream.profile.spans)
        assert rt.stats()["spilled_bytes"] == 0 < rt.stats()["total_spilled_bytes"]
        assert list(spill_path.iterdir()) == []


@pytest.mark.parametrize("contexts", [1, 4])
def test_string_aggregates_over_many_groups(contexts):
    # MIN, MAX and ANY_VALUE of a string keep one value per group in the
    # context's own storage. The winners must survive growth of that storage,
    # values that keep getting replaced by longer ones, values too long for
    # its small blocks, NULLs, and the merge of the contexts.
    n = 60_000
    groups = 20_000
    keys = [(i * 7919) % groups for i in range(n)]
    text = [None if i % 13 == 0 else "v" * (1 + i % 40) + f"{i % 977:03d}" for i in range(n)]
    long = [("L" * 5000 + f"{i % 5}") if i % 3001 == 0 else f"s{i % 11}" for i in range(n)]
    table = pa.table({"k": pa.array(keys, pa.int64()), "text": text, "long": long})
    table = pa.Table.from_batches(table.to_batches(max_chunksize=4096))
    expected = table.group_by("k").aggregate([("text", "min"), ("text", "max"), ("long", "min"), ("text", "count")])
    with make_runtime(cpu_threads=contexts, memory_limit="1 GiB") as runtime, \
            qe.Session(runtime, query_memory_limit="512 MiB") as session:
        query = session.from_arrow(table).group_by("k").agg(
            qe.col("text").min().alias("lo"), qe.col("text").max().alias("hi"),
            qe.col("long").min().alias("longest"), qe.col("text").count().alias("n"),
            qe.col("long").any_value().alias("any"))
        result = pa.table(query.collect(max_contexts=contexts)).sort_by("k")
        wanted = expected.sort_by("k")
        for ours, theirs in (("k", "k"), ("lo", "text_min"), ("hi", "text_max"), ("longest", "long_min"),
                             ("n", "text_count")):
            assert result[ours].to_pylist() == wanted[theirs].to_pylist(), ours
        assert max(len(value) for value in result["longest"].to_pylist()) > 4096
        seen = {}
        for k, value in zip(keys, long):
            seen.setdefault(k, set()).add(value)
        assert all(value in seen[k] for k, value in zip(result["k"].to_pylist(), result["any"].to_pylist()))
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("spill", [False, True])
@pytest.mark.parametrize("contexts", [1, 4])
def test_any_value_of_strings_that_repeat_across_groups(spill_path, contexts, spill):
    # ANY_VALUE lets groups that keep the same text share one stored string.
    # Each column here has one value per group, so every group has an exact
    # answer: five kinds, a few thousand kinds (more than the first slots
    # hold), a kind per group, long values, empty strings and NULLs. MIN and
    # MAX of a column that varies within the group must keep their own strings.
    n = 90_000
    groups = 30_000
    keys = [(i * 7919) % groups for i in range(n)]
    columns = {
        "few": lambda k: f"kind-{k % 5}",
        "some": lambda k: f"Clerk#{k % 3000:09d}",
        "many": lambda k: f"Customer#{k:09d}",
        "long": lambda k: "L" * 5000 + str(k % 3),
        "blank": lambda k: None if k % 7 == 0 else "" if k % 7 == 1 else f"b{k % 2}",
    }
    varying = [f"{(k * 31 + i) % 97:02d}" for i, k in enumerate(keys)]
    table = pa.table({"k": pa.array(keys, pa.int64()), "varying": varying,
                      **{name: pa.array([value(k) for k in keys], pa.string()) for name, value in columns.items()}})
    table = pa.Table.from_batches(table.to_batches(max_chunksize=4096))
    extremes = table.group_by("k").aggregate([("varying", "min"), ("varying", "max")]).sort_by("k")
    seen = {}
    for k, value in zip(keys, varying):
        seen.setdefault(k, set()).add(value)
    limit = "24 MiB" if spill else "1 GiB"
    with make_runtime(cpu_threads=contexts, memory_limit="1 GiB", spill_directory=spill_path if spill else None) as runtime, \
            qe.Session(runtime, query_memory_limit="512 MiB") as session:
        query = session.from_arrow(table).group_by("k").agg(
            *(qe.col(name).any_value().alias(name) for name in columns),
            qe.col("varying").any_value().alias("one"), qe.col("varying").min().alias("lo"),
            qe.col("varying").max().alias("hi"))
        result = pa.table(query.stream(memory_limit=limit, max_contexts=contexts)).sort_by("k")
        assert result["k"].to_pylist() == list(range(groups))
        for name, value in columns.items():
            assert result[name].to_pylist() == [value(k) for k in range(groups)], name
        assert result["lo"].to_pylist() == extremes["varying_min"].to_pylist()
        assert result["hi"].to_pylist() == extremes["varying_max"].to_pylist()
        assert all(value in seen[k] for k, value in enumerate(result["one"].to_pylist()))
        assert (runtime.stats()["total_spilled_bytes"] > 0) == spill
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("threads", [1, 8])
@pytest.mark.parametrize("precision", [9, 15, 18, 19, 38])
@pytest.mark.parametrize("storage", ["arrow", "parquet"])
def test_decimal_group_keys_at_their_bounds(tmp_path, threads, precision, storage):
    from decimal import Decimal, localcontext

    if storage == "parquet" and not os.environ.get("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    # A decimal that fits 64 bits is grouped by value; a wider one keeps its
    # 128 bits. Both must tell apart the largest values, their negatives and
    # NULL, in one context and across a merge.
    cents = 10 ** precision - 1
    with localcontext() as exact:
        exact.prec = 50
        values = [Decimal(c).scaleb(-2) if c is not None else None
                  for c in (cents, -cents, cents - 1, 0, -1, None, 12345)]
    n = 70_000
    keys = pa.array([values[i % len(values)] for i in range(n)], pa.decimal128(precision, 2))
    table = pa.table({"k": keys, "other": [i % 3 for i in range(n)], "v": [1] * n})
    expected = Counter()
    for i in range(n):
        expected[(values[i % len(values)], i % 3)] += 1
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        if storage == "parquet":
            path = tmp_path / "keys.parquet"
            pq.write_table(table, path, row_group_size=8192, store_decimal_as_integer=True)

        def source():
            if storage == "parquet":
                return session.scan_parquet(path)
            return session.from_arrow(pa.Table.from_batches(table.to_batches(max_chunksize=4096)))

        single = pa.table(source().group_by("k").agg(qe.col("v").sum().alias("n")).collect(max_contexts=threads))
        assert single.schema.field("k").type == pa.decimal128(precision, 2)
        assert rows(single) == Counter({(k, sum(c for (key, _), c in expected.items() if key == k)): 1 for k in values})
        pair = pa.table(source().group_by("k", "other").agg(qe.col("v").sum().alias("n")).collect(max_contexts=threads))
        assert rows(pair) == Counter({(k, o, c): 1 for (k, o), c in expected.items()})
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("precision", [15, 18, 19])
def test_decimal_group_keys_spill_and_merge(spill_path, precision):
    from decimal import Decimal, localcontext

    # Enough distinct decimal keys that the groups leave memory and come back.
    n = 120_001
    cents = 10 ** precision - 1
    with localcontext() as exact:
        exact.prec = 50
        keys = [None if i == 0 else Decimal(cents - i if i % 2 else -cents + i).scaleb(-2) for i in range(n)]
    batches = [pa.record_batch({"k": pa.array(keys, pa.decimal128(precision, 2)), "v": [amount] * n})
               for amount in (3, 4)]
    with qe.Runtime(cpu_threads=4, spill_directory=spill_path) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches(batches)).group_by("k").agg(
            qe.col("v").sum().alias("total"), qe.count_rows().alias("n"))
        result = pa.table(query.collect(max_contexts=4, memory_limit="6 MiB"))
        assert runtime.stats()["total_spilled_bytes"] > 0
        assert runtime.stats()["working_live_bytes"] == 0
    assert rows(result) == Counter((key, 7, 2) for key in keys)


def test_parallel_numeric_merge_combines_partial_sums():
    from decimal import Decimal

    n = 48907
    keys = [None if i == 0 else (i * 17) % n for i in range(n)]
    batches = [pa.record_batch({"k": keys, "v": pa.array([amount] * n, type=pa.decimal128(15, 0))})
               for amount in (7, -2, None, 11)]
    table = pa.Table.from_batches(batches)
    with make_runtime(cpu_threads=8) as rt, qe.Session(rt) as session:
        query = session.from_arrow(table).group_by("k").agg(qe.col("v").sum().alias("total"))
        assert rows(pa.table(query.collect(max_contexts=8))) == Counter((k, Decimal(16)) for k in keys)


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_ordered_decimal_runs_fit_budget(tmp_path):
    from decimal import Decimal

    n = 600_000
    path = tmp_path / "runs.parquet"
    pq.write_table(pa.table({"k": pa.array(range(n), pa.int32()),
                             "v": pa.array([1] * n, pa.decimal128(15, 0))}),
                   path, store_decimal_as_integer=True, row_group_size=32768)
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        grouped = session.scan_parquet(path).group_by("k").agg(qe.col("v").sum().alias("s"))
        result = pa.table(grouped.filter(qe.col("s") > Decimal(1)).collect(memory_limit="12 MiB"))
        assert result.num_rows == 0
        assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("contexts", [1, 4])
def test_dense_counts_include_null_only_groups_and_wide_tail(contexts):
    # Each batch covers the same compact domain. The last introduces a null
    # key and an integer well outside the domain.
    keys = [i % 4001 - 8500 for i in range(32768)]
    vals = [None if k % 3 == 0 else 7 for k in keys]
    batch = pa.record_batch({"k": keys, "v": vals})
    tail = pa.record_batch({"k": [None, 2**60, -8500], "v": [1, None, 2]})
    with make_runtime(cpu_threads=contexts) as rt, qe.Session(rt) as s:
        for batches in ([batch.slice(0, 0)], [batch] * 8, [batch] * 8 + [tail]):
            table = pa.Table.from_batches(batches)
            expected = dict.fromkeys(table["k"].to_pylist(), 0)
            for k, v in zip(table["k"].to_pylist(), table["v"].to_pylist()):
                expected[k] += v is not None
            result = s.from_arrow(table).group_by("k").agg(qe.col("v").count().alias("n")).collect()
            assert rows(pa.table(result)) == Counter(expected.items())
            assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_filtered_narrow_sums_promote_without_losing_rows(tmp_path):
    from decimal import Decimal

    large = 10**18 - 1
    n = 32768
    keys = list(range(n)) + [n] * 12 + [n + 1, 1, 2, None]
    amounts = [1] * n + [large] * 11 + [-large, -4, 7, None, 6]
    path = tmp_path / "wider.parquet"
    pq.write_table(pa.table({"k": pa.array(keys, pa.int32()),
                             "v": pa.array(amounts, pa.decimal128(18, 0))}),
                   path, store_decimal_as_integer=True, row_group_size=n)
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        totals = s.scan_parquet(path).group_by("k").agg(qe.col("v").sum().alias("s"))
        for contexts in (1, 4):
            sparse = totals.filter(qe.col("s") > Decimal(5)).collect(max_contexts=contexts)
            assert rows(pa.table(sparse)) == Counter([(1, 8), (n, 10 * large), (None, 6)])
            dense = totals.filter(qe.col("s") >= Decimal(1)).collect(max_contexts=contexts)
            values = dict(zip(pa.table(dense)["k"].to_pylist(), pa.table(dense)["s"].to_pylist()))
            assert len(values) == n + 2
            assert values[1] == 8 and values[2] == 1 and values[n] == 10 * large
            assert values[None] == 6


@pytest.fixture
def spill_path(tmp_path):
    return tmp_path.resolve()


@pytest.mark.parametrize("spill", [False, True])
def test_skewed_prefix_merges_packed_and_wide_suffixes(spill_path, spill):
    # One partition receives more tuples than fit in a bounded sort. Include
    # null, the largest packable suffix, and integers that need the full key.
    suffixes = list(range(70001)) + [None, 2**32 - 2, 2**32 - 1, -17]
    batch = pa.record_batch({"a": ["same"] * len(suffixes), "b": [9] * len(suffixes),
                             "c": suffixes})
    data = pa.Table.from_batches([batch, batch, batch])
    with make_runtime(cpu_threads=4, spill_directory=spill_path if spill else None) as rt, qe.Session(rt) as s:
        full = s.from_arrow(data).group_by("a", "b", "c").agg()
        query = full.group_by("a", "b").agg(qe.count_rows().alias("n"))
        assert pa.table(query.collect(max_contexts=4, memory_limit="4 MiB" if spill else "128 MiB")).to_pylist() == [
            {"a": "same", "b": 9, "n": 70005}]
        assert (rt.stats()["total_spilled_bytes"] > 0) == spill
        assert rt.stats()["spilled_bytes"] == 0
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


def test_count_distinct_prefixes_with_constant_and_varying_bytes():
    # Three suffix bytes vary. Prefixes exercise the high lanes and null marker.
    tuples = [(None if i % 19 == 0 else i % 509, (i % 41) * 257,
               (i * 65537) % (2**32 - 1)) for i in range(15000)]
    a, b, c = zip(*(tuples + tuples[::3]))
    data = pa.table({"a": a, "b": b, "c": c})
    expected = Counter((a, b) for a, b, _ in set(tuples))
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        distinct = s.from_arrow(data).group_by("a", "b", "c").agg()
        result = distinct.group_by("a", "b").agg(qe.count_rows().alias("n")).collect()
        assert rows(pa.table(result)) == Counter((*k, n) for k, n in expected.items())


@pytest.mark.parametrize("workers", [1, 8])
def test_external_groups_merge_partial_aggregates(spill_path, workers):
    n = 60_001
    keys = [None if i == 0 else i for i in range(n)]
    batches = [pa.record_batch({
        "k": keys, "v": pa.array([amount if i % 101 else None for i in range(n)], pa.decimal128(28, 0)),
        "s": pa.array([value] * n, pa.binary()),
        "t": pa.array([None if value is None else value.decode() + "é"] * n, pa.string()),
    }) for amount, value in [(10**24, b"z\x00"), (None, None), (-10**24 + 9, b"\x00x")]]
    data = pa.Table.from_batches(batches)

    def run(directory, limit):
        with qe.Runtime(cpu_threads=workers, spill_directory=directory) as rt, qe.Session(rt) as session:
            query = session.from_arrow(data).group_by("k").agg(
                qe.col("v").sum().alias("sum"), qe.col("v").avg().alias("avg"),
                qe.col("v").min().alias("min_v"), qe.col("v").max().alias("max_v"),
                qe.col("v").count().alias("n"), qe.count_rows().alias("rows"),
                qe.col("s").min().alias("lo"), qe.col("s").max().alias("hi"),
                qe.col("t").min().alias("first"), qe.col("t").max().alias("last"))
            table = pa.table(query.stream(memory_limit=limit, max_contexts=workers))
            return table.sort_by("k"), rt.stats()

    expected, _ = run(None, "256 MiB")
    actual, stats = run(spill_path, "8 MiB")
    assert actual.equals(expected)
    assert stats["total_spilled_bytes"] > 0
    assert stats["peak_working_bytes"] <= 8 * 2**20
    assert stats["spilled_bytes"] == 0
    assert list(spill_path.iterdir()) == []


def test_external_distinct_typed_keys_and_prefix(spill_path):
    from datetime import date, datetime, timezone

    n = 40003
    idx = range(n)
    batch = pa.record_batch({
        "txt": [None if i % 4 == 0 else "é" for i in idx],
        "bin": [None if i % 3 == 0 else b"x\x00y" for i in idx],
        "f": [[-0.0, 0.0, float("nan"), None][i % 4] for i in idx],
        "b": [[True, False, None][i % 3] for i in idx],
        "d": pa.array([date(1980, 1, 2), None] * (n // 2) + [None], pa.date32()),
        "ts": pa.array([None, datetime(2013, 4, 5)] * (n // 2) + [None], pa.timestamp("us")),
        "utc": pa.array([datetime(2021, 4, 5, tzinfo=timezone.utc), None] * (n // 2) + [None],
                        pa.timestamp("us", tz="UTC")),
        "i32": pa.array([i % 101 for i in idx], pa.int32()), "id": pa.array(idx, pa.int64()),
    })
    table = pa.Table.from_batches([batch, batch])

    def run(directory, limit):
        with qe.Runtime(cpu_threads=1, spill_directory=directory) as rt, qe.Session(rt) as s:
            grouped = s.from_arrow(table).group_by(*batch.schema.names).agg()
            result = pa.table(grouped.stream(memory_limit=limit)).combine_chunks().sort_by("id")
            f = result.schema.get_field_index("f")
            result = result.set_column(f, "f", result.column(f).chunk(0).view(pa.int64()))
            grouped = s.from_arrow(table).group_by(*batch.schema.names).agg()
            counts = grouped.group_by("txt", "bin").agg(qe.count_rows().alias("n"))
            subtotal = pa.table(counts.stream(memory_limit=limit))
            return result, rows(subtotal), rt.stats()

    expected, counts, _ = run(None, "96 MiB")
    actual, subtotals, stats = run(spill_path, "2 MiB")
    assert actual.equals(expected)
    assert subtotals == counts
    assert stats["total_spilled_bytes"] > stats["peak_spilled_bytes"] > 0
    assert stats["spilled_bytes"] == 0
    assert list(spill_path.iterdir()) == []


@pytest.mark.parametrize("key_type", [pa.int64(), pa.float32(), pa.uint64()])
def test_external_groups_quota_and_cancel_during_output(spill_path, key_type):
    data = pa.table({"k": pa.array(range(120_000), key_type)})
    for quota in (1024, 0):
        with qe.Runtime(spill_directory=spill_path, max_spill_bytes=quota) as rt, qe.Session(rt) as s:
            q = s.from_arrow(data).group_by("k").agg(qe.col("k").sum().alias("s"))
            with q.stream(memory_limit="2 MiB") as stream:
                if quota:
                    with pytest.raises(qe.ResourceLimitError, match="spill"):
                        next(stream)
                else:
                    assert next(stream).num_rows
                    assert rt.stats()["spilled_bytes"] > 0
                    s.cancel()
            assert rt.stats()["spilled_bytes"] == 0
            assert list(spill_path.iterdir()) == []


def test_external_groups_repartition_and_having(spill_path):
    # Every partition needs more space than its share of the initial pass.
    # Rewriting at least one parent makes total disk writes exceed peak live disk.
    from decimal import Decimal

    n = 220_003
    batch = pa.record_batch({"k": range(n), "v": pa.array([1] * n, pa.decimal128(15, 0))})
    tail = pa.record_batch({"k": [17, 218_993], "v": pa.array([5, 9], pa.decimal128(15, 0))})
    with qe.Runtime(spill_directory=spill_path) as rt, qe.Session(rt) as session:
        table = pa.Table.from_batches([batch, tail])
        grouped = session.from_arrow(table).group_by("k").agg(qe.col("v").sum().alias("total"))
        result = grouped.filter(qe.col("total") > Decimal(1)).collect(memory_limit="2 MiB")
        assert rows(pa.table(result)) == Counter([(17, 6), (218_993, 10)])
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > stats["peak_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["peak_working_bytes"] <= 2 * 2**20
        assert list(spill_path.iterdir()) == []


def test_spill_configured_small_and_empty_groups_stay_in_memory(spill_path):
    with qe.Runtime(spill_directory=spill_path, max_spill_bytes=1) as rt, qe.Session(rt) as session:
        for keys in ([], [None, 2, None, 3]):
            table = pa.table({"k": pa.array(keys, pa.int64())})
            query = session.from_arrow(table).group_by("k").agg(qe.count_rows().alias("n"))
            assert rows(pa.table(query.collect())) == Counter(Counter(keys).items())
        assert rt.stats()["total_spilled_bytes"] == 0


@pytest.mark.parametrize("spill", [False, True])
def test_oversized_binary_distinct_key_fits(spill_path, spill):
    key = b"x\x00y" * (512 * 1024)
    data = pa.table({"k": pa.array([key], pa.binary())})
    with qe.Runtime(cpu_threads=1, spill_directory=spill_path if spill else None) as rt, qe.Session(rt) as s:
        result = s.from_arrow(data).group_by("k").agg().collect(memory_limit="4 MiB", max_contexts=1)
        assert pa.table(result).equals(data)
        stats = rt.stats()
        assert (stats["total_spilled_bytes"] > 0) == spill
        assert stats["spilled_bytes"] == 0
        # The interned key and one output or spill buffer, plus metadata.
        assert stats["peak_working_bytes"] <= 2 * len(key) + 256 * 1024


@pytest.mark.parametrize("spill", [False, True])
def test_oversized_lower_group_key_fits(spill_path, spill):
    key = "AbC" * (512 * 1024)
    data = pa.table({"k": [key]})
    with qe.Runtime(cpu_threads=1, spill_directory=spill_path if spill else None) as rt, qe.Session(rt) as s:
        query = s.from_arrow(data).group_by(qe.col("k").lower().alias("folded")).agg()
        result = pa.table(query.collect(memory_limit="4 MiB", max_contexts=1))
        assert result["folded"].to_pylist() == [key.lower()]
        stats = rt.stats()
        assert stats["peak_working_bytes"] <= 2 * len(key) + 256 * 1024
        assert (stats["total_spilled_bytes"] > 0) == spill
        assert stats["spilled_bytes"] == 0


def test_colliding_oversized_group_keys(spill_path):
    # Seventeen keys guarantee a collision across the sixteen initial partitions.
    keys = [bytes([i]) * (1536 * 1024) for i in range(17)]
    batch = pa.record_batch({"k": pa.array(keys, pa.binary())})
    with qe.Runtime(cpu_threads=1, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        data = pa.Table.from_batches([batch, batch])
        query = s.from_arrow(data).group_by("k").agg(qe.count_rows().alias("n"))
        actual = pa.table(query.stream(memory_limit="4 MiB", max_contexts=1))
        assert rows(actual) == Counter((k, 2) for k in keys)
        stats = rt.stats()
        assert stats["peak_working_bytes"] <= 4 * 2**20
        assert stats["total_spilled_bytes"] > stats["peak_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0


def test_spilled_groups_wait_for_a_slow_consumer(spill_path):
    # Each 1.5 MiB key fills most of the 4 MiB budget while its partition is
    # read back. A batch the consumer has not taken yet still counts against
    # the budget, so the next partition must wait for it.
    keys = [bytes([i]) * (1536 * 1024) for i in range(17)]
    batch = pa.record_batch({"k": pa.array(keys, pa.binary())})
    with qe.Runtime(cpu_threads=1, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        query = s.from_arrow(pa.Table.from_batches([batch, batch])).group_by("k").agg(qe.count_rows().alias("n"))
        seen = Counter()
        with query.stream(memory_limit="4 MiB", max_contexts=1) as stream:
            for result in stream:
                seen.update(rows(pa.Table.from_batches([pa.record_batch(result)])))
                del result
                time.sleep(0.02)  # Let the producer run ahead of the next pull.
        assert seen == Counter((k, 2) for k in keys)
        assert rt.stats()["peak_working_bytes"] <= 4 * 2**20


@pytest.mark.parametrize("op", ["min", "max"])
@pytest.mark.parametrize("type_", [pa.string(), pa.binary(), pa.large_string(), pa.large_binary()])
def test_oversized_extremum_spill(spill_path, type_, op):
    value = "a\x00b" * (512 * 1024)
    if pa.types.is_binary(type_) or pa.types.is_large_binary(type_):
        value = value.encode()
    data = pa.table({"k": [1, 1], "v": pa.array([value, None], type_)})
    with qe.Runtime(cpu_threads=1, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        query = s.from_arrow(data).group_by("k").agg(
            getattr(qe.col("v"), op)().alias("v"), qe.col("v").count().alias("n"))
        result = pa.table(query.collect(memory_limit="4 MiB", max_contexts=1))
        assert result.to_pydict() == {"k": [1], "v": [value], "n": [1]}
        assert rt.stats()["spilled_bytes"] == 0 < rt.stats()["total_spilled_bytes"]


@pytest.mark.parametrize("dtype", [pa.binary(), pa.large_binary()])
def test_external_groups_large_binary_keys(spill_path, dtype):
    keys = [i.to_bytes(4, "little") + bytes(2048) for i in range(4000)]
    batch = pa.record_batch({"k": pa.array(keys, dtype)})
    with qe.Runtime(spill_directory=spill_path) as rt, qe.Session(rt) as session:
        data = pa.Table.from_batches([batch, batch])
        query = session.from_arrow(data).group_by("k").agg(qe.count_rows().alias("n"))
        result = pa.table(query.stream(memory_limit="4 MiB"))
        assert rows(result) == Counter((k, 2) for k in keys)
        assert rt.stats()["total_spilled_bytes"] > 0
        assert rt.stats()["spilled_bytes"] == 0


def test_spill_dense_distinct_before_sparse_tail_expands_bitmap(spill_path):
    keys = [(i * 8191) % 131072 for i in range(131072)] + [-1]
    with qe.Runtime(spill_directory=spill_path) as rt, qe.Session(rt) as session:
        data = pa.table({"k": pa.array(keys, pa.int64())})
        query = session.from_arrow(data).group_by("k").agg()
        actual = pa.table(query.stream(memory_limit="3 MiB"))
        assert actual.num_rows == len(keys)
        assert set(actual["k"].to_pylist()) == set(keys)
        assert rt.stats()["total_spilled_bytes"] > 0
        assert rt.stats()["spilled_bytes"] == 0


@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()])
def test_external_group_float_canonical_keys_and_partial_sums(spill_path, dtype):
    import math

    n = 65_536
    nan = struct.unpack("d", struct.pack("Q", 0x7ff8000000000303))[0]
    if dtype == pa.float32():
        nan = struct.unpack("f", struct.pack("I", 0x7fc00303))[0]
    batches = [pa.record_batch({
        "id": range(n), "f": pa.array([zero if i % 2 else null_nan for i in range(n)], dtype),
        "val": pa.array([amount] * n, dtype),
    }) for zero, null_nan, amount in [(-0.0, nan, -3.25), (0.0, math.nan, 4.5)]]
    with qe.Runtime(spill_directory=spill_path) as rt, qe.Session(rt) as s:
        query = s.from_arrow(pa.Table.from_batches(batches)).group_by("id", "f").agg(
            qe.col("val").sum().alias("total"), qe.col("val").avg().alias("avg"))
        result = pa.table(query.stream(memory_limit="4 MiB")).sort_by("id").combine_chunks()
        assert result["id"].to_pylist() == list(range(n))
        assert result["total"].to_pylist() == [1.25] * n
        assert result["avg"].to_pylist() == [0.625] * n
        word, canonical = (pa.uint32(), 0x7fc00000) if dtype == pa.float32() else (pa.uint64(), 0x7ff8000000000000)
        assert result["f"].chunk(0).view(word).to_pylist() == [canonical, 0] * (n // 2)
        assert rt.stats()["spilled_bytes"] == 0 < rt.stats()["total_spilled_bytes"]


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_external_filtered_scan_resumes_wide_key_slices(spill_path):
    n = 4096
    # Even after filtering, a 512-row group holds more than the 512 KiB input allowance.
    keys = [i.to_bytes(2, "big") + bytes(2048) for i in range(n)]
    keep = [i % 3 != 0 for i in range(n)]
    data = pa.table({"k": keys * 2, "keep": keep * 2})
    path = spill_path / "groups.parquet"
    pq.write_table(data, path, row_group_size=512, use_dictionary=False, compression="zstd")
    with qe.Runtime(spill_directory=spill_path / "runs") as rt, qe.Session(rt) as s:
        query = s.scan_parquet(path).filter(qe.col("keep")).group_by("k").agg(qe.count_rows().alias("n"))
        result = pa.table(query.stream(memory_limit="8 MiB", max_contexts=1))
        assert rows(result) == Counter((k, 2) for k, ok in zip(keys, keep) if ok)
        assert rt.stats()["spilled_bytes"] == 0 < rt.stats()["total_spilled_bytes"]


@pytest.mark.parametrize("scan", [False, pytest.param(True, marks=pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet"))])
def test_external_float_sum_keeps_single_context_addition_order(spill_path, scan):
    # The final two contributions must not be rounded into one partial.
    table = pa.table({"keep": [True] * 100003, "k": list(range(100001)) + [0, 0],
                      "v": [1e16] + [0.] * 100000 + [-1e16, 1.]})
    path = spill_path / "floats.parquet"
    if scan:
        pq.write_table(table, path, row_group_size=4096)
    for directory, limit in ((None, "64 MiB"), (spill_path / "runs", "4 MiB")):
        with qe.Runtime(cpu_threads=1, spill_directory=directory) as rt, qe.Session(rt) as s:
            data = s.scan_parquet(path) if scan else s.from_arrow(table)
            q = data.filter(qe.col("keep")).group_by("k").agg(
                qe.col("v").sum().alias("s"), qe.col("v").avg().alias("avg"))
            got = pa.table(q.filter(qe.col("k") == 0).stream(memory_limit=limit))
            assert got.to_pylist() == [{"k": 0, "s": 1., "avg": 1. / 3.}]
            assert (rt.stats()["total_spilled_bytes"] > 0) == (directory is not None)


@pytest.mark.parametrize("contexts", [1, 32])
def test_dense_counts_across_ranges_and_widths(contexts):
    # Keep the null-only group separate from the hot key. The last batch
    # forces a switch to general grouping after the counts cross 65,535.
    keys = [0, 1, 2, 3, 65535, 65536, 65537, 131071] + [1] * 255 + [3] * 14
    batch = pa.record_batch({"k": keys, "v": [None if k == 65536 else 1 for k in keys]})
    tail = pa.record_batch({"k": [None, -1, 1, 65537], "v": [1, None, 1, 1]})
    n = qe.col("v").count().alias("n")
    with make_runtime(cpu_threads=contexts) as rt, qe.Session(rt) as s:
        for batches in ([batch.slice(0, 0)], [batch] * 257, [batch] * 257 + [tail]):
            table = pa.Table.from_batches(batches)
            # A second aggregate forces the general grouping path.
            general = s.from_arrow(table).group_by("k").agg(n, qe.count_rows().alias("rows"))
            expected = pa.table(general.collect(max_contexts=1)).select(["k", "n"])
            query = s.from_arrow(table).group_by("k").agg(n)
            actual = pa.table(query.collect(max_contexts=contexts))
            assert rows(actual) == rows(expected)
            assert rt.stats()["working_live_bytes"] == 0
            assert rt.stats()["active_reserved_bytes"] == 0

        def cancel_at_eof():
            yield from [batch] * 257
            s.cancel()

        reader = pa.RecordBatchReader.from_batches(batch.schema, cancel_at_eof())
        with pytest.raises(qe.CancelledError):
            s.from_arrow(reader).group_by("k").agg(n).collect(max_contexts=contexts)
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("contexts", [1, 4])
def test_dense_counter_carry_with_nulls(contexts):
    n = 100_000
    batch = pa.record_batch({"k": [0, 1] * n, "v": [1, None] * n})
    table = pa.Table.from_batches([batch] * 3)
    with make_runtime(cpu_threads=contexts) as rt, qe.Session(rt) as session:
        counts = session.from_arrow(table).group_by("k").agg(qe.col("v").count())
        assert rows(pa.table(counts.collect(max_contexts=contexts))) == Counter([(0, 3 * n), (1, 0)])


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("stats", ["exact", "max_inexact", "min_inexact", "no_exact_flags", "missing", "overlap", "null"])
def test_filtered_group_range_certificate(tmp_path, stats):
    from decimal import Decimal

    # With the same working budget only certified ranges can drop interior
    # sums. Re-read the fallback cases with enough memory to check the result.
    n = 384_000
    block = 16_000
    keys = list(range(n))
    if stats == "overlap":
        keys[-1] = 123
    elif stats == "null":
        keys[-1] = None
    path = tmp_path / "ranges.parquet"
    pq.write_table(pa.table({"k": pa.array(keys, pa.int32()),
                             "v": pa.array([1] * n, pa.decimal128(12, 0))}),
                   path, row_group_size=block, store_decimal_as_integer=True,
                   write_statistics=stats != "missing")
    if stats in {"max_inexact", "min_inexact", "no_exact_flags"}:
        # In the Thrift compact Statistics struct, fields 5 and 6 are the
        # little-endian maximum and minimum. Fields 7 and 8 are inline bools.
        data = path.read_bytes()
        length = int.from_bytes(data[-8:-4], "little")
        footer = data[-8 - length:-8]
        bounds = b"\x28\x04" + struct.pack("<i", block - 1) + b"\x18\x04" + bytes(4)
        flags = bounds + b"\x11\x11\x00"
        assert footer.count(flags) == 1
        exact_flags = {"max_inexact": b"\x12\x11", "min_inexact": b"\x11\x12", "no_exact_flags": b""}[stats]
        footer = footer.replace(flags, bounds + exact_flags + b"\x00")
        path.write_bytes(data[:-8 - length] + footer + struct.pack("<I", len(footer)) + data[-4:])

    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        sums = session.scan_parquet(path).group_by("k").agg(qe.col("v").sum().alias("s"))
        query = sums.filter(qe.col("s") > Decimal(1))
        if stats != "exact":
            with pytest.raises(qe.ResourceLimitError):
                query.collect(memory_limit="6 MiB")
        result = query.collect(memory_limit="6 MiB" if stats == "exact" else "128 MiB")
        assert rows(pa.table(result)) == (Counter([(123, 2)]) if stats == "overlap" else Counter())


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("contexts", [1, 4])
def test_filtered_sum_keeps_shared_boundaries_and_disordered_interiors(tmp_path, contexts):
    from decimal import Decimal

    # Both 4 and 8 cross a row-group boundary. Within the second range,
    # the later contribution to 6 changes whether it passes the filter.
    keys = [1, 2, 3, 4, 4,  4, 6, 7, 6, 8,  8, 9, 10, 11, 12]
    values = [0, 7, 0, 2, 1,  3, 4, 0, 4, 9,  -8, 0, 0, 0, 0]
    path = tmp_path / "boundaries.parquet"
    pq.write_table(pa.table({"k": pa.array(keys, pa.int32()), "v": pa.array(values, pa.decimal128(12, 0))}),
                   path, row_group_size=5, store_decimal_as_integer=True)
    with make_runtime(cpu_threads=contexts) as rt, qe.Session(rt) as session:
        sums = session.scan_parquet(path).group_by("k").agg(qe.col("v").sum().alias("s"))
        actual = pa.table(sums.filter(qe.col("s") > Decimal(5)).collect(max_contexts=contexts))
        assert rows(actual) == Counter([(2, 7), (4, 6), (6, 8)])


def test_parallel_fixed_key_flush_combines_sources(spill_path):
    n = 250_000
    keys = pa.array([i << 32 for i in range(n)], pa.int64())
    batch = pa.record_batch({"k": keys})
    table = pa.Table.from_batches([batch] * 4)
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as session:
        grouped = session.from_arrow(table).group_by("k").agg(qe.count_rows().alias("n"))
        actual = pa.table(grouped.stream(memory_limit="16 MiB", max_contexts=4)).sort_by("k")
        assert actual["k"].combine_chunks().equals(keys)
        assert actual["n"].to_pylist() == [4] * n
        stats = rt.stats()
        assert stats["peak_working_bytes"] <= 16 * 2**20
        assert stats["spilled_bytes"] == 0 < stats["total_spilled_bytes"]
        assert list(spill_path.iterdir()) == []


def test_external_distinct_leaves_room_for_hash_table_growth(spill_path):
    n = 300_000
    keys = pa.array([(i ^ 1) << 32 for i in range(n)], pa.int64())
    with qe.Runtime(cpu_threads=1, spill_directory=spill_path) as rt, qe.Session(rt) as session:
        distinct = session.from_arrow(pa.table({"k": keys})).group_by("k").agg()
        stream = distinct.stream(memory_limit="14 MiB", max_contexts=1, profile=True)
        actual = pa.table(stream).sort_by("k")
        profile = stream.profile
        op = next(o for o in profile.operators if o["name"] == "GroupBy")
        assert op["probe_ns"] > 0
        assert any(s["operator_id"] == op["id"] and s["name"] == "GroupBy.Merge" and s["rows"] > 0
                   for s in profile.spans)
        assert op["spill_bytes_written"] == profile.total_spilled_bytes == rt.stats()["total_spilled_bytes"]
        assert op["spill_bytes_read"] > 0 and op["spill_ns"] > 0
        assert profile.peak_spilled_bytes == rt.stats()["peak_spilled_bytes"]
        assert actual["k"].to_pylist() == [i << 32 for i in range(n)]
        stats = rt.stats()
        assert stats["peak_working_bytes"] <= 14 * 2**20
        assert stats["spilled_bytes"] == 0 < stats["total_spilled_bytes"]
        assert list(spill_path.iterdir()) == []


def test_external_counts_leave_room_for_accumulator_growth(spill_path):
    n = 65_536
    data = pa.table({"k": pa.array([i ^ 1 for i in range(n)], pa.int32())})
    names = [f"count_{i}" for i in range(20)]
    with qe.Runtime(cpu_threads=1, spill_directory=spill_path) as rt, qe.Session(rt) as session:
        grouped = session.from_arrow(data).group_by("k").agg(*(qe.count_rows().alias(name) for name in names))
        actual = pa.table(grouped.stream(memory_limit="24 MiB", max_contexts=1)).sort_by("k")
        assert actual["k"].to_pylist() == list(range(n))
        ones = [1] * n
        for name in names:
            assert actual[name].to_pylist() == ones
        stats = rt.stats()
        assert stats["peak_working_bytes"] <= 24 * 2**20
        assert stats["spilled_bytes"] == 0 < stats["total_spilled_bytes"]
        assert list(spill_path.iterdir()) == []


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_external_narrow_decimal_sums_merge_mixed_width_partials(tmp_path):
    from decimal import Decimal

    lo, hi = -(2**31), 2**31 - 1
    # The first ordered run spills before the five keys recur. Keys 1 and 2
    # cross the compact sum bounds, while 3 and 4 sit exactly on them.
    n = 160_000
    keys = [0, 1, 1, 2, 2, 3, 4] + list(range(5, n)) + [0, 0, 1, 2, 3, 4]
    values = [-13, hi, 1, lo, -1, lo, hi] + [0] * (n - 5) + [hi, 1, -8, 9, -2, 2]
    path = tmp_path / "partials.parquet"
    runs = tmp_path.resolve() / "runs"
    runs.mkdir()
    pq.write_table(pa.table({"k": pa.array(keys, pa.int32()), "v": pa.array(values, pa.decimal128(12, 0))}),
                   path, row_group_size=8192, store_decimal_as_integer=True, write_statistics=False)
    # The disk budget fits these partials with compact sums. Writing every
    # one as a full decimal accumulator would exceed it before reduction.
    with qe.Runtime(cpu_threads=1, spill_directory=runs, max_spill_bytes="8 MiB") as rt, qe.Session(rt) as session:
        sums = session.scan_parquet(path).group_by("k").agg(qe.col("v").sum().alias("s"))
        actual = pa.table(sums.filter(qe.col("s") != Decimal(0)).stream(memory_limit="4 MiB", max_contexts=1))
        assert rows(actual) == Counter([(0, hi - 12), (1, hi - 7), (2, lo + 8), (3, lo - 2), (4, hi + 2)])
        stats = rt.stats()
        assert stats["peak_working_bytes"] <= 4 * 2**20
        assert stats["spilled_bytes"] == 0 < stats["total_spilled_bytes"]
        assert list(runs.iterdir()) == []


@pytest.mark.parametrize("limit", ["4 MiB", "14 MiB", "24 MiB", "128 MiB"])
def test_mixed_group_ranges_merge_overlaps_and_spill(spill_path, limit):
    batches = []
    expected = Counter()
    # Disjoint interiors, shared endpoints, a shuffled overlapping range and a
    # null prefix. Different suffixes at the same endpoint are distinct groups.
    for block in [*range(80), 17]:
        keys = list(range(block * 1024, (block + 1) * 1024 + 1))
        if block == 17:
            keys = keys[::2] + keys[1::2]
        tuples = [(key if key % 10007 else None, key % 31,
                   [None, "", "duplicate", "duplicate", "x" + str(key % 500)][key % 5]) for key in keys]
        expected.update(tuples)
        batches.append(pa.record_batch(dict(zip(("k", "n", "s"), zip(*tuples)))))
    with qe.Runtime(cpu_threads=4, spill_directory=spill_path) as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(pa.Table.from_batches(batches))
        result = pa.table(source.group_by("k", "n", "s").agg(qe.count_rows().alias("cnt"))
                          .collect(memory_limit=limit))
        assert rows(result) == Counter((*key, count) for key, count in expected.items())
        stats = runtime.stats()
        assert stats["spilled_bytes"] == stats["working_live_bytes"] == 0
        if limit == "4 MiB":
            assert stats["total_spilled_bytes"] > 0
        assert list(spill_path.iterdir()) == []


def test_mixed_group_repeated_oversized_key(spill_path):
    text = "q" * ((1 << 20) + 1)
    data = pa.record_batch({"k": [1, 1, 1, 1, 1], "n": [0] * 5, "s": [text, text, None, "", ""]})
    with qe.Runtime(cpu_threads=2, spill_directory=spill_path) as runtime, qe.Session(runtime) as session:
        result = session.from_arrow(data).group_by("k", "n", "s").agg(qe.count_rows()).collect(memory_limit="14 MiB")
        assert rows(pa.table(result)) == Counter([(1, 0, text, 2), (1, 0, None, 1), (1, 0, "", 2)])
        assert runtime.stats()["spilled_bytes"] == 0
        assert list(spill_path.iterdir()) == []


def test_mixed_groups_keep_colliding_dictionary_values_distinct():
    # More distinct strings than memo slots guarantees slot collisions. Each
    # name also recurs with the same numeric keys in reverse insertion order.
    names = [f"repeated-prefix-{i}" for i in range(140000)]
    chunks = [pa.record_batch({"k": [7] * len(names), "n": [0] * len(names), "s": values})
              for values in (names, names[::-1])]
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        source = session.from_arrow(pa.Table.from_batches(chunks))
        result = pa.table(source.group_by("k", "n", "s").agg(qe.count_rows().alias("nrows")).collect())
        assert result.num_rows == len(names)
        assert dict(zip(result["s"].to_pylist(), result["nrows"].to_pylist(), strict=True)) == dict.fromkeys(names, 2)
        assert runtime.stats()["working_live_bytes"] == 0


def test_sorted_mixed_groups_meet_at_both_endpoints():
    # The middle batch arrives last. Both endpoints have an existing suffix
    # and a new suffix. The final unsorted batch needs all prior groups.
    batches = []
    expected = Counter()
    for first, end, suffixes in [(0, 100, ["a"]), (200, 300, ["b"]), (100, 200, ["a", "b", None]),
                                 (10, 205, ["a"])]:
        keys = list(range(first, end + 1))
        if first == 10:
            keys.reverse()
        triples = [(k, k % 2, s) for k in keys for s in suffixes]
        expected.update(triples)
        batches.append(pa.record_batch(dict(zip(("k", "n", "s"), zip(*triples)))))
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        data = session.from_arrow(pa.Table.from_batches(batches))
        result = pa.table(data.group_by("k", "n", "s").agg(qe.count_rows()).collect())
        assert rows(result) == Counter((*key, count) for key, count in expected.items())


def test_parallel_mixed_groups_share_prefix_endpoints():
    batches = []
    expected = Counter()
    # Interleave disjoint negative and positive blocks. Neighboring ranges
    # share a prefix, while their null and empty suffixes sometimes differ.
    for block in [*range(-40, 40, 2), *range(-39, 40, 2)]:
        keys = list(range(block * 1024, (block + 1) * 1024 + 1))
        names = [None if k % 3 == 0 else "" if k % 5 == 0 else f"s{k % 411}" for k in keys]
        tuples = [(k, k % 37, name) for k, name in zip(keys, names, strict=True)]
        tuples.append((keys[-1], -1, "other"))
        expected.update(tuples)
        batches.append(pa.record_batch(dict(zip(("k", "n", "s"), zip(*tuples)))))
    with qe.Runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches(batches)).group_by("k", "n", "s").agg(qe.count_rows())
        with query.stream(max_contexts=4) as stream:
            retained = pa.RecordBatchReader.from_stream(stream).read_all()
        assert rows(retained) == Counter((*key, count) for key, count in expected.items())
        assert runtime.stats()["working_live_bytes"] == 0


def test_single_prefix_batches_merge_all_neighboring_suffixes():
    batches = []
    expected = Counter()
    # Insert point ranges first, then the two wider ranges touching them.
    for keys, names in [
        ([5], ["same"]), ([5, 5], ["same", None]), ([5], [""]),
        ([0, 4, 5, 5], ["left", "left", "", "new"]), ([5, 5, 6, 10], [None, "same", "right", "right"]),
        ([5, 5, 5], ["new", "same", ""]), ([9, 3, 5], ["unsorted", "unsorted", None]),
    ]:
        triples = [(k, 11, name) for k, name in zip(keys, names, strict=True)]
        expected.update(triples)
        batches.append(pa.record_batch({"k": keys, "n": [11] * len(keys), "s": pa.array(names, type=pa.string())}))
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        data = session.from_arrow(pa.Table.from_batches(batches))
        result = pa.table(data.group_by("k", "n", "s").agg(qe.count_rows()).collect())
        assert rows(result) == Counter((*key, count) for key, count in expected.items())


def test_mixed_group_releases_point_range_before_output():
    # Two full input slices meet at n - 1. The third context has only the
    # point range, so its large key belongs entirely to the boundary output.
    n = 32768
    text = "p" * (16 << 20)
    batch = pa.record_batch({
        "k": [*range(n), *range(n - 1, 2 * n - 1), n - 1],
        "n": [0] * (2 * n + 1),
        "s": [""] * (2 * n) + [text],
    })
    # One worker takes turns across the three contexts. The budget fits the
    # source and merged key, then the merged key and its published copy.
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        query = session.from_arrow(batch).group_by("k", "n", "s").agg(qe.count_rows().alias("count"))
        result = pa.table(query.stream(memory_limit="44 MiB", max_contexts=3))
        assert result.num_rows == 2 * n
        boundary = result.filter(pc.equal(result["k"], n - 1))
        assert rows(boundary) == Counter([(n - 1, 0, "", 2), (n - 1, 0, text, 1)])
        assert rt.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize(("id_type", "number_type"), [
    (pa.int64(), pa.int64()), (pa.float32(), pa.int64()),
    (pa.int16(), pa.int8()), (pa.uint16(), pa.uint8()),
    (pa.uint32(), pa.int64()), (pa.uint64(), pa.int64()),
])
def test_external_groups_mixed_key_widths(spill_path, id_type, number_type):
    n = 30_000
    numbers = {
        pa.int8(): [None, -128, -1, 0, 127],
        pa.uint8(): [None, 0, 127, 128, 255],
        pa.int64(): [None, -(2**63), -2**31, -1, 0, 255, 256, 2**31, 2**63 - 1],
    }[number_type]
    labels = [None, "", "é" * 128, "a\x00b"]
    batch = pa.record_batch({"id": pa.array(range(n), id_type),
                             "number": pa.array([numbers[i % len(numbers)] for i in range(n)], number_type),
                             "label": [labels[i % len(labels)] for i in range(n)]})
    data = pa.Table.from_batches([batch, batch])
    with qe.Runtime(cpu_threads=1, spill_directory=spill_path) as rt, qe.Session(rt) as session:
        q = session.from_arrow(data).group_by("id", "number", "label").agg(qe.count_rows().alias("n"))
        result = pa.table(q.stream(memory_limit="4 MiB")).sort_by("id")
        assert result.equals(pa.Table.from_batches([batch]).append_column(pa.field("n", pa.int64(), nullable=False), pa.array([2] * n)))
        assert rt.stats()["total_spilled_bytes"] > 0
        assert rt.stats()["spilled_bytes"] == 0
        assert not list(spill_path.iterdir())


def test_spilled_statistics_and_any_value(spill_path):
    n = 35000
    data = pa.Table.from_batches([
        pa.record_batch({"k": range(n), "v": [10**9+d]*n,
                         "tag": pa.array([b"a\x00b" if d == 2 else None]*n, pa.binary())})
        for d in (1, 2, 3)])
    with qe.Runtime(cpu_threads=4, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        x = qe.col("v")
        aggs = [x.var_pop().alias("p"), x.stddev().alias("s"), qe.col("tag").any_value().alias("tag")]
        grouped = s.from_arrow(data).group_by("k").agg(*aggs)
        result = pa.table(grouped.stream(memory_limit="8 MiB", max_contexts=4)).sort_by("k")
        assert result["k"].to_pylist() == list(range(n))
        assert result["p"].to_pylist() == pytest.approx([2/3]*n)
        assert result["s"].to_pylist() == [1.]*n
        assert result["tag"].to_pylist() == [b"a\x00b"]*n
        assert rt.stats()["spilled_bytes"] == 0 < rt.stats()["total_spilled_bytes"]
        with s.from_arrow(data).group_by("k").agg(*aggs).stream(memory_limit="8 MiB", max_contexts=4) as stream:
            assert next(stream).num_rows and rt.stats()["spilled_bytes"] > 0
            s.cancel()
        assert rt.stats()["spilled_bytes"] == 0
        assert list(spill_path.iterdir()) == []


def test_spilled_composite_string_keys_and_profile(spill_path):
    duckdb = pytest.importorskip("duckdb")

    # Similar prefixes and suffixes, embedded NULs and equal bytes in distinct
    # batches exercise dictionary translation when disk partitions are merged.
    n = 48001
    keys = [None if i % 193 == 0 else f"{i % 5}\0supplier-{i % 7919:09d}" for i in range(n)]
    batch = pa.record_batch({"k": keys, "i": pa.array(range(n), pa.int32())}).slice(1)
    data = pa.Table.from_batches([batch, batch])
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("items", data)
        expected = db.sql("select k, i, count(*) as n from items group by k, i order by i").to_arrow_table()
    with make_runtime(cpu_threads=4, spill_directory=spill_path) as rt, qe.Session(rt) as session:
        grouped = session.from_arrow(data).group_by("k", "i").agg(qe.count_rows().alias("n"))
        result = grouped.collect(memory_limit="8 MiB", max_contexts=4, profile=True)
        actual = pa.table(result).sort_by("i")
        assert actual.equals(expected.cast(actual.schema))
        profile = result.profile
        op, = [op for op in profile.operators if op["name"] == "GroupBy"]
        assert op["spill_bytes_written"] == profile.total_spilled_bytes > 0
        assert op["spill_ns"] > 0 and op["spill_bytes_read"] > 0
        assert any(s["name"] == "GroupBy.Merge" and s["rows"] for s in profile.spans)
        assert profile.peak_working_bytes <= 8 << 20
        del result, actual
        assert rt.stats()["spilled_bytes"] == rt.stats()["working_live_bytes"] == 0
    assert list(spill_path.iterdir()) == []


def test_compact_integer_groups_across_batches_with_sparse_tail():
    keys = [((i * 1031) % 65536) - 32768 for i in range(65536)]
    tail = [None, -(2**63), 2**63 - 1, -1, None]
    batches = [pa.record_batch({"k": pa.array(rows, type=pa.int64()), "v": [v] * len(rows)})
               for rows, v in [(keys, 1), (tail, 3), (keys[::-1], 2)]]
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(pa.Table.from_batches(batches)).group_by("k")
                          .agg(qe.col("v").sum().alias("total")).collect())
    expected = dict.fromkeys(keys, 3)
    expected.update({None: 6, -(2**63): 3, 2**63 - 1: 3, -1: 6})
    assert result.num_rows == len(expected)
    assert dict(zip(result["k"].to_pylist(), result["total"].to_pylist())) == expected


@pytest.mark.parametrize("contexts", [1, 8])
def test_dense_counts_merge_across_many_contexts(contexts):
    import random

    # Wide enough that the merge splits the key range between contexts. Key 7
    # stays under 65,536 in each batch and passes it only once the contexts'
    # counts are added. Key 9 passes it inside a single batch.
    keys = list(range(200_000)) + [7] * 30_000 + [9] * 70_000
    random.Random(4).shuffle(keys)
    batch = pa.record_batch({"k": pa.array(keys, pa.int64()), "v": pa.array([1] * len(keys), pa.int32())})
    table = pa.Table.from_batches([batch] * 6)
    with make_runtime(cpu_threads=contexts) as rt, qe.Session(rt) as session:
        counts = session.from_arrow(table).group_by("k").agg(qe.col("v").count().alias("n"))
        got = pa.table(counts.collect(max_contexts=contexts))
    assert got.num_rows == 200_000
    found = dict(zip(got["k"].to_pylist(), got["n"].to_pylist()))
    assert found[7] == 6 + 180_000 and found[9] == 6 + 420_000
    assert all(n == 6 for k, n in found.items() if k not in (7, 9))
