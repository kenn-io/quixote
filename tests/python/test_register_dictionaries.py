# SPDX-License-Identifier: MIT
"""session.register() keeps Arrow text/binary dictionaries while preserving types, validation, mutation isolation, and DML."""
import gc
import struct
import weakref

import polars as pl
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_registered_table_keeps_shared_dictionary_and_plain_types():
    n = 120_000
    dict_vals = pa.array([f"cat_{i}" for i in range(500)], pa.string())
    chunks = [
        pa.DictionaryArray.from_arrays(pa.array([(r * 13) % 500 for r in range(start, start + 30_000)], pa.int16()), dict_vals)
        for start in range(0, n, 30_000)
    ]
    tbl = pa.table({
        "id": pa.array(range(n), pa.int64()),
        "k": pa.chunked_array(chunks),
        "v": pa.array([r % 17 for r in range(n)], pa.int64()),
    })
    flat = tbl.cast(pa.schema([("id", pa.int64()), ("k", pa.string()), ("v", pa.int64())]))

    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        session.register("t_reg", tbl)
        session.register("t_flat", flat)
        session.register("t_arrow", session.from_arrow(tbl))

        # Exposed SQL/Arrow schema and typeof() stay plain Utf8, identical to before.
        desc_reg = pa.table(session.sql("DESCRIBE t_reg").collect()).to_pydict()
        desc_flat = pa.table(session.sql("DESCRIBE t_flat").collect()).to_pydict()
        assert desc_reg == desc_flat
        assert pa.table(session.sql("SELECT typeof(k) AS t FROM t_reg LIMIT 1").collect())["t"].to_pylist() == ["VARCHAR"]
        out_sample = pa.table(session.sql("SELECT * FROM t_reg LIMIT 5").collect())
        assert out_sample.schema.types == [pa.int64(), pa.string(), pa.int64()]

        for sql in (
            "SELECT k, count(*) AS c, sum(v) AS s FROM {t} GROUP BY k ORDER BY k",
            "SELECT count(*) AS c FROM {t} WHERE k LIKE '%_42'",
            "SELECT k, count(*) AS c FROM {t} WHERE v < 5 GROUP BY k ORDER BY k",
            "SELECT max(octet_length(k)) AS m FROM {t}",
            "SELECT a.k, count(*) AS c FROM {t} a JOIN (SELECT 'cat_7' AS k UNION ALL SELECT 'cat_42') b ON a.k = b.k GROUP BY a.k ORDER BY a.k",
        ):
            got = pa.table(session.sql(sql.format(t="t_reg")).collect())
            want = pa.table(session.sql(sql.format(t="t_flat")).collect())
            assert got.equals(want)
            assert got.schema.types == want.schema.types

        # Profile confirms registered dictionary table uses ArrowScan (keeping dictionaries) rather than flat TableScan.
        prof_res = session.sql("SELECT k, count(*) FROM t_reg GROUP BY k").collect(profile=True)
        op_names = [op["name"] for op in prof_res.profile.operators]
        assert "ArrowScan" in op_names, op_names
        del prof_res, out_sample, got, want, desc_reg, desc_flat

    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_one_dictionary_per_batch():
    batches = [
        pa.record_batch({
            "id": pa.array([0, 1, 2, 3], pa.int64()),
            "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0, None], pa.int8()), pa.array(["alpha", "beta"])),
        }),
        pa.record_batch({
            "id": pa.array([], pa.int64()),
            "k": pa.DictionaryArray.from_arrays(pa.array([], pa.int8()), pa.array(["unused"])),
        }),
        pa.record_batch({
            "id": pa.array([4, 5, 6, 7], pa.int64()),
            "k": pa.DictionaryArray.from_arrays(pa.array([1, 0, 2, 1], pa.int8()), pa.array(["gamma", "alpha", "delta"])),
        }),
        pa.record_batch({
            "id": pa.array([8, 9], pa.int64()),
            "k": pa.DictionaryArray.from_arrays(pa.array([0, 0], pa.int8()), pa.array(["beta"])),
        }),
    ]
    tbl = pa.Table.from_batches(batches)
    flat = tbl.cast(pa.schema([("id", pa.int64()), ("k", pa.string())]))

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", tbl)
        session.register("f", flat)
        for sql in (
            "SELECT k, count(*) AS c FROM {t} GROUP BY k ORDER BY k NULLS LAST",
            "SELECT id, k FROM {t} WHERE k <> 'beta' ORDER BY id",
            "SELECT id, k FROM {t} WHERE k IS NULL ORDER BY id",
            "SELECT * FROM {t} ORDER BY id",
        ):
            assert pa.table(session.sql(sql.format(t="t")).collect()).equals(
                pa.table(session.sql(sql.format(t="f")).collect())
            )
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_dictionaries_of_numbers_become_plain_numbers():
    num_only = pa.table({
        "n": pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 2, 0], pa.int8()), pa.array([10, 20, 30], pa.int64())),
        "f": pa.DictionaryArray.from_arrays(pa.array([1, 0, 1, None, 0], pa.int16()), pa.array([1.5, 2.5], pa.float64())),
    })
    mixed = pa.table({
        "n": pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 2, 0], pa.int8()), pa.array([10, 20, 30], pa.int64())),
        "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0, None, 1], pa.int8()), pa.array(["x", "y"], pa.string())),
    })

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("num_only", num_only)
        session.register("mixed", mixed)

        out_num = pa.table(session.sql("SELECT n, f FROM num_only").collect())
        assert out_num.schema.types == [pa.int64(), pa.float64()]
        assert out_num.to_pydict() == {"n": [10, 20, None, 30, 10], "f": [2.5, 1.5, 2.5, None, 1.5]}
        assert pa.table(session.sql("SELECT sum(n) AS s FROM num_only").collect())["s"].to_pylist() == [70]

        out_mix = pa.table(session.sql("SELECT n, k FROM mixed").collect())
        assert out_mix.schema.types == [pa.int64(), pa.string()]
        assert out_mix.to_pydict() == {"n": [10, 20, None, 30, 10], "k": ["x", "y", "x", None, "y"]}
        assert pa.table(session.sql("SELECT k, sum(n) AS s FROM mixed GROUP BY k ORDER BY k NULLS LAST").collect()).to_pydict() == {
            "k": ["x", "y", None],
            "s": [10, 30, 30],
        }
        del out_num, out_mix
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_dictionary_with_repeated_and_null_entries():
    # Entry 0 and 1 are identical ("dup"); entry 2 is NULL; entry 3 is empty string ""; index 4 is NULL.
    values = pa.array(["dup", "dup", None, "", "tail"], pa.string())
    indices = pa.array([0, 1, 2, 3, None, 1, 0, 4, 2], pa.int8())
    darr = pa.DictionaryArray.from_arrays(indices, values)
    tbl = pa.Table.from_batches([
        pa.record_batch({"id": pa.array(range(9), pa.int64()), "k": darr}),
        pa.record_batch({"id": pa.array(range(9, 18), pa.int64()), "k": darr}),
    ])
    flat = tbl.cast(pa.schema([("id", pa.int64()), ("k", pa.string())]))

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", tbl)
        session.register("f", flat)
        for sql in (
            "SELECT k, count(*) AS c FROM {t} GROUP BY k ORDER BY k NULLS LAST",
            "SELECT DISTINCT k FROM {t} ORDER BY k NULLS LAST",
            "SELECT id, k FROM {t} WHERE k = 'dup' ORDER BY id",
            "SELECT id, k FROM {t} WHERE k IS NULL ORDER BY id",
            "SELECT id, k FROM {t} WHERE k IS NOT NULL AND k <> '' ORDER BY id",
            "SELECT id, octet_length(k) AS l FROM {t} ORDER BY id",
        ):
            assert pa.table(session.sql(sql.format(t="t")).collect()).equals(
                pa.table(session.sql(sql.format(t="f")).collect())
            )
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_register_isolates_caller_mutations_and_supports_batch_and_reader():
    # Polars DataFrame mutation after register() must not alter the registered table.
    df = pl.DataFrame({
        "v": [1, 2, 3, 4],
        "k": pl.Series(["a", "b", "a", None]).cast(pl.Categorical),
    })
    batch = pa.record_batch({
        "v": pa.array([10, 20, 30], pa.int64()),
        "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], pa.int8()), pa.array(["p", "q"], pa.large_string())),
    })
    reader = pa.Table.from_batches([batch, batch]).to_reader()

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("from_pl", df)
        df[0, "v"] = 999
        df[0, "k"] = "mutated_cat"
        assert pa.table(session.sql("SELECT v, k FROM from_pl ORDER BY v").collect()).to_pydict() == {
            "v": [1, 2, 3, 4],
            "k": ["a", "b", "a", None],
        }

        # Single RecordBatch keeps dictionaries and one-shot RecordBatchReader still registers through the engine.
        session.register("from_batch", batch)
        session.register("from_reader", reader)
        prof_b = session.sql("SELECT k, sum(v) AS s FROM from_batch GROUP BY k").collect(profile=True)
        assert "ArrowScan" in [op["name"] for op in prof_b.profile.operators]
        del prof_b
        for _ in range(2):
            out_b = pa.table(session.sql("SELECT k, sum(v) AS s FROM from_batch GROUP BY k ORDER BY k").collect())
            assert out_b.schema.types == [pa.large_string(), pa.int64()]
            assert out_b.to_pydict() == {"k": ["p", "q"], "s": [40, 20]}
            out_r = pa.table(session.sql("SELECT k, sum(v) AS s FROM from_reader GROUP BY k ORDER BY k").collect())
            assert out_r.to_pydict() == {"k": ["p", "q"], "s": [80, 40]}
            del out_b, out_r
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_register_validates_upfront_and_preserves_existing_table_on_error():
    good = pa.table({
        "id": pa.array([1, 2, 3], pa.int64()),
        "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], pa.int8()), pa.array(["a", "b"])),
    })
    bad_idx = pa.table({
        "id": pa.array([1, 2, 3], pa.int64()),
        "k": pa.DictionaryArray.from_arrays(pa.array([0, 9, 1], pa.int8()), pa.array(["a", "b"]), safe=False),
    })
    falling = pa.py_buffer(struct.pack("=4i", 0, 3, 2, 4))
    bad_dict_vals = pa.Array.from_buffers(pa.string(), 3, [None, falling, pa.py_buffer(b"abcd")])
    bad_dict_offsets = pa.table({
        "id": pa.array([1, 2, 3], pa.int64()),
        "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 2], pa.int8()), bad_dict_vals),
    })
    bad_plain_offsets = pa.table({
        "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], pa.int8()), pa.array(["a", "b"])),
        "bad": bad_dict_vals,
    })

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", good)
        for bad, pattern in (
            (bad_idx, "out of range"),
            (bad_dict_offsets, "out of range"),
            (bad_plain_offsets, "descending"),
        ):
            with pytest.raises(ValueError, match=pattern):
                session.register("t", bad)
            # Previous registration remains intact.
            assert pa.table(session.sql("SELECT id, k FROM t ORDER BY id").collect()).to_pydict() == {
                "id": [1, 2, 3],
                "k": ["a", "b", "a"],
            }
        # Bad primary key fails without consuming a one-shot reader.
        reader = good.to_reader()
        with pytest.raises(ValueError, match="primary key"):
            session.register("t", reader, primary_key="no_such_col")
        assert reader.read_all().num_rows == 3
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_dml_and_lifecycle_on_registered_dictionary_table():
    tbl = pa.table({
        "id": pa.array([1, 2, 3], pa.int64()),
        "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], pa.int8()), pa.array(["a", "b"])),
    })
    alive = weakref.ref(tbl)

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", tbl, primary_key="id")
        session.execute("INSERT INTO t VALUES (4, 'c')")
        assert pa.table(session.sql("SELECT id, k FROM t ORDER BY id").collect()).to_pydict() == {
            "id": [1, 2, 3, 4],
            "k": ["a", "b", "a", "c"],
        }

        session.register("t2", tbl)
        session.execute("UPDATE t2 SET k = 'z' WHERE id = 2")
        assert pa.table(session.sql("SELECT id, k FROM t2 ORDER BY id").collect()).to_pydict() == {
            "id": [1, 2, 3],
            "k": ["a", "z", "a"],
        }

        session.register("t3", tbl)
        session.execute("DELETE FROM t3 WHERE k = 'a'")
        assert pa.table(session.sql("SELECT id, k FROM t3 ORDER BY id").collect()).to_pydict() == {
            "id": [2],
            "k": ["b"],
        }

        session.register("t4", tbl)
        session.execute("DELETE FROM t4")
        assert pa.table(session.sql("SELECT count(*) AS n FROM t4").collect())["n"].to_pylist() == [0]

        session.register("t5", tbl)
        session.unregister("t5")
        del tbl
    gc.collect()
    assert alive() is None
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


class Bytes(bytearray):
    """Memory of the application that a weak reference can watch."""


def test_stored_texts_let_go_of_the_registered_table():
    """A stored table keeps the numbers of a dictionary beside its texts. It must not keep the other columns of the application for that."""
    texts = pa.array([f"name {k}" if k % 7 else None for k in range(40)])
    column = pa.chunked_array([pa.DictionaryArray.from_arrays(pa.array([(r * 13 + c) % 40 for r in range(3000)], pa.int32()), texts) for c in range(3)])
    wide = Bytes(8 * 9000)
    alive = weakref.ref(wide)
    table = pa.table({"d": column, "wide": pa.Array.from_buffers(pa.int64(), 9000, [None, pa.py_buffer(wide)])})
    want = column.cast(pa.string()).to_pylist()
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        session.execute("CREATE TABLE stored AS SELECT d FROM t")
        session.unregister("t")
        del wide, table, column
        gc.collect()
        assert alive() is None
        assert pa.table(session.sql("SELECT d FROM stored").collect())["d"].to_pylist() == want
        counts = pa.table(session.sql("SELECT d, count(*) AS n FROM stored GROUP BY d").collect()).to_pylist()
        assert {row["d"]: row["n"] for row in counts} == {text: want.count(text) for text in set(want)}


def test_registered_dictionary_table_with_unread_column():
    union = pa.UnionArray.from_sparse(pa.array([0, 1, 0], pa.int8()), [pa.array([1, 2, 3]), pa.array(["x", "y", "z"])])
    tbl = pa.table({
        "k": pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], pa.int8()), pa.array(["a", "b"])),
        "bad_type": union,
        "v": pa.array([10, 20, 30], pa.int64()),
    })
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", tbl)
        assert pa.table(session.sql("SELECT k, sum(v) AS s FROM t GROUP BY k ORDER BY k").collect()).to_pydict() == {
            "k": ["a", "b"],
            "s": [40, 20],
        }
        with pytest.raises(NotImplementedError, match="bad_type"):
            session.sql("SELECT * FROM t").collect()
        with pytest.raises(NotImplementedError, match="bad_type"):
            session.execute("DELETE FROM t")
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_large_repeated_dictionary_splits_bytes_and_computes_char_lengths():
    # 40,000 rows referencing one 64 KiB dictionary string (2.56 GiB expanded, > INT32_MAX).
    # Unfiltered streaming, length()/octet_length(), multi-column predicates, and GROUP BY must all
    # work under a tight memory limit without overflowing 32-bit offsets.
    n = 40_000
    big_str = "x" * 65_536
    tbl = pa.table({
        "d": pa.DictionaryArray.from_arrays(
            pa.array([0] * n, type=pa.int32()),
            pa.array([big_str], type=pa.string()),
        ),
    })

    with make_runtime(cpu_threads=2, memory_limit=64 << 20) as runtime:
        with qe.Session(runtime, query_memory_limit=8 << 20) as session:
            session.register("t", tbl)

            # Streaming from_arrow and registered table splits into <= 256 KiB decoded slices.
            for query in (session.from_arrow(tbl).select("d"), session.sql("SELECT d FROM t")):
                with query.stream() as stream:
                    rows = 0
                    batches = 0
                    max_batch_rows = 0
                    for batch in stream:
                        b = pa.record_batch(batch)
                        assert b.schema.types == [pa.string()]
                        assert b.num_rows > 0
                        max_batch_rows = max(max_batch_rows, b.num_rows)
                        rows += b.num_rows
                        batches += 1
                        del b, batch
                assert rows == n
                assert batches >= n // 8
                assert max_batch_rows <= 8

            # length(d) and octet_length(d) evaluate per dictionary entry without decoding 2.56 GiB.
            session.register("fa", session.from_arrow(tbl))
            assert pa.table(session.sql("SELECT sum(length(d)) AS s FROM t").collect())["s"].to_pylist() == [n * 65_536]
            assert pa.table(session.sql("SELECT sum(octet_length(d)) AS s FROM t").collect())["s"].to_pylist() == [n * 65_536]
            assert pa.table(session.sql("SELECT sum(length(d)) AS s FROM fa").collect())["s"].to_pylist() == [n * 65_536]

            # Multi-column predicate across two distinct dictionary columns (hits filter_decode_ rather than
            # single-column entry filters) decodes in byte-bounded slices with both matches and mismatches.
            pair_tbl = pa.table({
                "d": pa.DictionaryArray.from_arrays(
                    pa.array([i & 1 for i in range(n)], type=pa.int32()),
                    pa.array([big_str, "y" * 65_536], type=pa.string()),
                ),
                "e": pa.DictionaryArray.from_arrays(
                    pa.array([i & 1 for i in range(n)], type=pa.int32()),
                    pa.array([big_str, "z" * 65_536], type=pa.string()),
                ),
            })
            session.register("pair_t", pair_tbl)
            assert pa.table(session.sql("SELECT count(*) AS n FROM pair_t WHERE d = e").collect())["n"].to_pylist() == [n // 2]
            session.unregister("pair_t")
            del pair_tbl

            # GROUP BY keeps dictionary codes without decoding.
            grouped = pa.table(session.sql("SELECT d, count(*) AS c FROM t GROUP BY d").collect())
            assert grouped["c"].to_pylist() == [n]
            assert len(grouped["d"][0].as_py()) == 65_536
            del grouped
    del tbl
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_insert_into_large_repeated_dictionary_splits_offsets_and_preserves_on_limit():
    # 256 rows referencing one 16 KiB string = 4 MiB decoded (~17 KiB in Arrow).
    # Newly decoded text buffers must be charged to the query budget so tight limits raise
    # ResourceLimitError on both collect() and a single-row INSERT, leaving the table unchanged.
    n = 256
    big_str = "x" * (16 * 1024)
    tbl = pa.table({
        "k": pa.DictionaryArray.from_arrays(pa.array([0] * n, pa.int16()), pa.array([big_str], pa.string())),
    })

    with make_runtime(cpu_threads=1, memory_limit=16 << 20) as runtime:
        with qe.Session(runtime, query_memory_limit=1 << 20) as session:
            with pytest.raises(qe.ResourceLimitError):
                session.from_arrow(tbl).select("k").collect()

            session.register("t", tbl)
            with pytest.raises(qe.ResourceLimitError):
                session.execute("INSERT INTO t VALUES ('tiny')")
            assert pa.table(session.sql("SELECT count(*) AS n, sum(length(k)) AS s FROM t").collect()).to_pydict() == {
                "n": [n],
                "s": [n * 16 * 1024],
            }
            session.unregister("t")
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0

    # With enough budget, INSERT materializes through the byte-split scan and preserves exact totals.
    with make_runtime(cpu_threads=2, memory_limit=64 << 20) as runtime:
        with qe.Session(runtime, query_memory_limit=16 << 20) as session:
            session.register("t", tbl)
            session.execute("INSERT INTO t VALUES ('tiny')")
            assert pa.table(session.sql("SELECT count(*) AS n, sum(length(k)) AS s FROM t").collect()).to_pydict() == {
                "n": [n + 1],
                "s": [n * 16 * 1024 + 4],
            }
            session.unregister("t")
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0

    # 40,000 x 64 KiB (2.56 GiB expanded) under a 16 MiB limit fails with ResourceLimitError,
    # never ValueError("byte offsets overflow"), and keeps the registered table intact.
    big_n = 40_000
    big_tbl = pa.table({
        "k": pa.DictionaryArray.from_arrays(pa.array([0] * big_n, pa.int32()), pa.array(["x" * 65_536], pa.string())),
    })
    with make_runtime(cpu_threads=2, memory_limit=64 << 20) as runtime:
        with qe.Session(runtime, query_memory_limit=16 << 20) as session:
            session.register("big", big_tbl)
            with pytest.raises(qe.ResourceLimitError):
                session.execute("INSERT INTO big VALUES ('tiny')")
            assert pa.table(session.sql("SELECT count(*) AS n, sum(length(k)) AS s FROM big").collect()).to_pydict() == {
                "n": [big_n],
                "s": [big_n * 65_536],
            }
            session.unregister("big")
    del tbl, big_tbl
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_dictionary_char_lengths_multibyte_utf8_nulls_and_types():
    vals = ["ascii", "café", "日本語", "🚀🎉", "", None, "café"]
    for val_type in (pa.string(), pa.large_string()):
        dict_arr = pa.array(vals, type=val_type)
        idx1 = pa.array([0, 1, 2, 3, 4, 5, None, 6, 2, 1], type=pa.int8())
        idx2 = pa.array([3, None, 0, 5, 1, 4, 2, 6, 3, 0], type=pa.int8())
        shared = pa.Table.from_batches([
            pa.record_batch({"id": pa.array(range(10), pa.int64()), "k": pa.DictionaryArray.from_arrays(idx1, dict_arr)}),
            pa.record_batch({"id": pa.array(range(10, 20), pa.int64()), "k": pa.DictionaryArray.from_arrays(idx2, dict_arr)}),
        ])
        single = pa.Table.from_batches([
            pa.record_batch({"id": pa.array(range(10), pa.int64()), "k": pa.DictionaryArray.from_arrays(idx1, dict_arr)}),
        ])
        for name, tbl in (("shared", shared), ("single", single)):
            flat = tbl.cast(pa.schema([("id", pa.int64()), ("k", val_type)]))
            with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
                session.register("d", tbl)
                session.register("f", flat)
                for sql in (
                    "SELECT id, length(k) AS cl FROM {t} ORDER BY id",
                    "SELECT sum(length(k)) AS sl, count(length(k)) AS cnt FROM {t}",
                    "SELECT id, length(k) AS cl FROM {t} WHERE id % 2 = 0 ORDER BY id",
                    "SELECT id, length(k) AS cl FROM {t} WHERE k LIKE '%é%' ORDER BY id",
                    "SELECT sum(length(k)) AS sl, sum(octet_length(k)) AS sb FROM {t}",
                ):
                    got = pa.table(session.sql(sql.format(t="d")).collect())
                    want = pa.table(session.sql(sql.format(t="f")).collect())
                    assert got.equals(want), f"{val_type} {name} {sql}: {got} != {want}"
                    del got, want
            assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_dictionary_count_null_and_extremes_variants():
    base_words = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"]
    null_words = [None if i % 3 == 0 else w for i, w in enumerate(base_words)]

    def make_cases():
        cases = []
        for idx_type in (pa.int8(), pa.int16(), pa.int32()):
            for val_type in (pa.string(), pa.large_string()):
                d_plain = pa.array(base_words, type=val_type)
                d_null = pa.array(null_words, type=val_type)
                ids = list(range(60))
                idx_plain = pa.array([i % len(base_words) for i in ids], type=idx_type)
                idx_null = pa.array([None if i % 5 == 0 else i % len(base_words) for i in ids], type=idx_type)
                cases.append((f"plain_{idx_type}_{val_type}", pa.DictionaryArray.from_arrays(idx_plain, d_plain)))
                cases.append((f"idx_null_{idx_type}_{val_type}", pa.DictionaryArray.from_arrays(idx_null, d_plain)))
                cases.append((f"dict_null_{idx_type}_{val_type}", pa.DictionaryArray.from_arrays(idx_plain, d_null)))
                cases.append((f"both_null_{idx_type}_{val_type}", pa.DictionaryArray.from_arrays(idx_null, d_null)))
        # Sliced indices + sliced dictionary.
        d_sliced = pa.array(["pre0", "pre1"] + null_words, type=pa.string()).slice(2)
        idx_sliced = pa.array([None if i % 4 == 0 else i % len(null_words) for i in range(80)], type=pa.int32())
        cases.append(("sliced", pa.DictionaryArray.from_arrays(idx_sliced, d_sliced).slice(7, 60)))
        # Empty dictionary (all NULLs).
        cases.append(("empty_dict", pa.DictionaryArray.from_arrays(pa.array([None] * 60, pa.int32()), pa.array([], pa.string()))))
        return cases

    queries = [
        "SELECT count(k) AS n FROM {t}",
        "SELECT count(*) FILTER (WHERE k IS NULL) AS n FROM {t}",
        "SELECT count(*) FILTER (WHERE k IS NOT NULL) AS n FROM {t}",
        "SELECT count(*) AS n FROM {t} WHERE k IS NULL",
        "SELECT count(*) AS n FROM {t} WHERE k IS NOT NULL",
        "SELECT id, k IS NULL AS z, k IS NOT NULL AS nz FROM {t} ORDER BY id",
        "SELECT min(k) AS lo, max(k) AS hi FROM {t}",
        "SELECT min(k) AS lo FROM {t}",
        "SELECT max(k) AS hi FROM {t}",
        "SELECT sum(CASE WHEN k = 'gamma' THEN 1 ELSE 0 END) AS n FROM {t}",
        "SELECT first(k ORDER BY id) AS f FROM {t}",
        "SELECT g, count(k) AS c, min(k) AS lo, max(k) AS hi FROM {t} GROUP BY g ORDER BY g",
        "SELECT count(k) AS c FROM {t} WHERE id % 2 = 0",
    ]

    with make_runtime(cpu_threads=2) as runtime:
        for name, arr in make_cases():
            n = len(arr)
            tbl = pa.table({
                "id": pa.array(range(n), pa.int64()),
                "g": pa.array([i % 4 for i in range(n)], pa.int64()),
                "k": arr,
            })
            flat = tbl.cast(pa.schema([("id", pa.int64()), ("g", pa.int64()), ("k", arr.type.value_type)]))
            with qe.Session(runtime) as session:
                session.register("reg", tbl)
                session.register("fa", session.from_arrow(tbl))
                session.register("flat", flat)
                for sql in queries:
                    want = pa.table(session.sql(sql.format(t="flat")).collect())
                    for src in ("reg", "fa"):
                        got = pa.table(session.sql(sql.format(t=src)).collect())
                        assert got.equals(want), f"{name} {src} {sql}: {got} != {want}"
                        del got
                    del want
                # any_value returns None iff all rows are NULL, otherwise one of the non-null values.
                non_null = {v for v in flat["k"].to_pylist() if v is not None}
                for src in ("reg", "fa"):
                    got_av = pa.table(session.sql(f"SELECT any_value(k) AS v FROM {src}").collect())["v"].to_pylist()[0]
                    if non_null:
                        assert got_av in non_null, f"{name} {src} any_value={got_av}"
                    else:
                        assert got_av is None, f"{name} {src} any_value={got_av}"
        # Multi-batch table mixing an empty dictionary batch and a non-empty dictionary batch.
        b1 = pa.record_batch({
            "id": pa.array(range(10), pa.int64()),
            "g": pa.array([i % 2 for i in range(10)], pa.int64()),
            "k": pa.DictionaryArray.from_arrays(pa.array([None] * 10, pa.int32()), pa.array([], pa.string())),
        })
        b2 = pa.record_batch({
            "id": pa.array(range(10, 20), pa.int64()),
            "g": pa.array([i % 2 for i in range(10, 20)], pa.int64()),
            "k": pa.DictionaryArray.from_arrays(
                pa.array([0, 1, None, 2, 0, 1, 2, 0, None, 1], pa.int32()),
                pa.array(["zebra", None, "apple"], pa.string()),
            ),
        })
        mixed = pa.Table.from_batches([b1, b2])
        flat_mixed = mixed.cast(pa.schema([("id", pa.int64()), ("g", pa.int64()), ("k", pa.string())]))
        with qe.Session(runtime) as session:
            session.register("reg", mixed)
            session.register("fa", session.from_arrow(mixed))
            session.register("flat", flat_mixed)
            for sql in queries:
                want = pa.table(session.sql(sql.format(t="flat")).collect())
                for src in ("reg", "fa"):
                    got = pa.table(session.sql(sql.format(t=src)).collect())
                    assert got.equals(want), f"mixed {src} {sql}: {got} != {want}"
                    del got
                del want
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_many_shared_dictionaries_tight_memory_and_limit():
    # 2,000 dictionaries x 1,024 4-byte entries, each shared by two 600-row batches.
    # Lazy description and borrowed dictionary buffers keep LIMIT 1 and equality filters under 2 MiB.
    indices = pa.array([i % 1024 for i in range(600)], type=pa.int32())
    ones = [
        pa.DictionaryArray.from_arrays(indices, pa.array([f"{i:04d}" for i in range(1024)], type=pa.string()))
        for _ in range(2000)
    ]
    paired = pa.table({"k": pa.chunked_array([a for x in ones for a in (x, x)])})
    interleaved = pa.table({"k": pa.chunked_array(ones + ones)})
    lim = 2 << 20

    with make_runtime(cpu_threads=4, memory_limit=64 << 20) as runtime:
        with qe.Session(runtime, query_memory_limit=lim) as session:
            session.register("t_pair", paired)
            session.register("t_inter", interleaved)
            for name in ("t_pair", "t_inter"):
                assert pa.table(session.sql(f"SELECT k FROM {name} LIMIT 1").collect())["k"].to_pylist() == ["0000"]
                assert pa.table(session.sql(f"SELECT length(k) AS n FROM {name} LIMIT 1").collect())["n"].to_pylist() == [4]
                assert pa.table(
                    session.sql(f"SELECT count(*) AS c FROM {name} WHERE k = '0001'").collect()
                )["c"].to_pylist() == [4000]
            session.unregister("t_pair")
            session.unregister("t_inter")
    del ones, paired, interleaved
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0
