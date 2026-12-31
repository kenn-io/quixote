import random
import pyarrow as pa
import pytest
import quixote as qx


def _run_sorted(sess, sql):
    tbl = sess.sql(sql).collect().to_arrow()
    rows = [tuple(row[c] for c in tbl.column_names) for row in tbl.to_pylist()]
    return sorted(rows, key=lambda r: tuple((x is not None, x) for x in r))


def _make_shared_chunks(arr, chunk_size):
    return pa.chunked_array([arr.slice(i, min(len(arr) - i, chunk_size)) for i in range(0, len(arr), chunk_size)])


def test_dict_probe_all_join_types_and_key_emission():
    # Dictionary with duplicate entries ("dup" at codes 0 and 3), empty string, and NULL entry (code 4).
    dict_vals = pa.array(["dup", "only_left", "match_multi", "dup", None, "zero"], type=pa.string())
    n = 12_000  # Exceeds DictProbeCache activation threshold (2048) to exercise both direct & cached paths.
    indices = [None if i % 17 == 0 else (i % 6) for i in range(n)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(indices, type=pa.int32()), dict_vals)
    vals = pa.array([i % 31 for i in range(n)], type=pa.int64())

    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 2000), "v": vals})
    left_flat = pa.table({"k": dict_arr.cast(pa.string()), "v": vals})

    # Right side has duplicate key "match_multi", a key matching both duplicate codes ("dup"),
    # a key only on right ("only_right"), empty string, and NULL.
    right = pa.table({
        "k": pa.array(["dup", "match_multi", "match_multi", "only_right", None, ""], type=pa.string()),
        "w": pa.array([10, 20, 30, 40, 50, 60], type=pa.int64()),
    })

    rt = qx.Runtime(cpu_threads=4, io_threads=2, memory_limit=512 << 20)
    sess = qx.Session(rt, query_memory_limit=256 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("lf", sess.from_arrow(left_flat))
    sess.register("r", sess.from_arrow(right))

    queries = [
        # Key omitted from output
        "SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM {L} l INNER JOIN r ON l.k = r.k",
        "SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM {L} l LEFT JOIN r ON l.k = r.k",
        "SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM {L} l RIGHT JOIN r ON l.k = r.k",
        "SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM {L} l FULL OUTER JOIN r ON l.k = r.k",
        "SELECT COUNT(*), SUM(l.v) FROM {L} l WHERE l.k IN (SELECT k FROM r)",
        "SELECT COUNT(*), SUM(l.v) FROM {L} l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        # Key emitted in output (verifies selective materialization and canonical output)
        "SELECT l.k, COUNT(*), SUM(r.w) FROM {L} l INNER JOIN r ON l.k = r.k GROUP BY l.k",
        "SELECT l.k, r.k AS rk, COUNT(*), SUM(l.v) FROM {L} l LEFT JOIN r ON l.k = r.k GROUP BY l.k, r.k",
        "SELECT l.k, r.k AS rk, COUNT(*) FROM {L} l FULL OUTER JOIN r ON l.k = r.k GROUP BY l.k, r.k",
        "SELECT l.k, COUNT(*) FROM {L} l WHERE l.k IN (SELECT k FROM r) GROUP BY l.k",
        "SELECT l.k, COUNT(*) FROM {L} l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k) GROUP BY l.k",
        # Residual join filter (both non-key and key-referencing)
        "SELECT l.k, COUNT(*), SUM(r.w) FROM {L} l INNER JOIN r ON l.k = r.k AND l.v < r.w GROUP BY l.k",
        "SELECT l.k, COUNT(*) FROM {L} l INNER JOIN r ON l.k = r.k AND l.k <> 'dup' GROUP BY l.k",
        # Pre-join probe filters (non-key, dict-friendly, and flat-text)
        "SELECT l.k, COUNT(*), SUM(r.w) FROM {L} l INNER JOIN r ON l.k = r.k WHERE l.v % 3 = 0 GROUP BY l.k",
        "SELECT l.k, COUNT(*), SUM(r.w) FROM {L} l INNER JOIN r ON l.k = r.k WHERE l.k <> 'only_left' GROUP BY l.k",
        "SELECT l.k, COUNT(*), SUM(r.w) FROM {L} l INNER JOIN r ON l.k = r.k WHERE UPPER(l.k) = 'DUP' GROUP BY l.k",
    ]

    for tmpl in queries:
        got = _run_sorted(sess, tmpl.format(L="ld"))
        exp = _run_sorted(sess, tmpl.format(L="lf"))
        assert got == exp, f"Mismatch for {tmpl}: {got} != {exp}"


@pytest.mark.parametrize("index_type", [pa.int8(), pa.int16(), pa.int32()])
@pytest.mark.parametrize("val_type", [pa.string(), pa.large_string(), pa.binary(), pa.large_binary()])
def test_dict_probe_types_and_index_widths(index_type, val_type):
    is_bin = pa.types.is_binary(val_type) or pa.types.is_large_binary(val_type)
    raw_dict = [b"a\x00b", b"hit", b"miss", b""] if is_bin else ["alpha", "hit", "miss", ""]
    right_vals = [b"a\x00b", b"hit"] if is_bin else ["alpha", "hit"]
    dict_arr = pa.DictionaryArray.from_arrays(
        pa.array([None if i % 11 == 0 else (i % 4) for i in range(6000)], type=index_type),
        pa.array(raw_dict, type=val_type),
    )
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 1500), "v": pa.array(range(6000), type=pa.int64())})
    left_flat = pa.table({"k": dict_arr.cast(val_type), "v": pa.array(range(6000), type=pa.int64())})
    right = pa.table({"k": pa.array(right_vals, type=val_type), "w": pa.array([3, 7], type=pa.int64())})

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=256 << 20)
    sess = qx.Session(rt, query_memory_limit=128 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("lf", sess.from_arrow(left_flat))
    sess.register("r", sess.from_arrow(right))

    for sql in [
        "SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM {L} l JOIN r ON l.k = r.k",
        "SELECT l.k, COUNT(*), SUM(r.w) FROM {L} l LEFT JOIN r ON l.k = r.k GROUP BY l.k",
        "SELECT COUNT(*) FROM {L} l WHERE l.k IN (SELECT k FROM r)",
    ]:
        assert _run_sorted(sess, sql.format(L="ld")) == _run_sorted(sess, sql.format(L="lf"))


def test_dict_probe_sliced_and_varying_chunk_dictionaries():
    # Chunks share the same backing dictionary buffer via different slices (same code -> different strings),
    # plus chunks with completely distinct dictionaries to exercise ABA-free cache lookup.
    base_dict = pa.array(["zero", "one", "two", "three", "four", "five"], type=pa.string())
    c0 = pa.DictionaryArray.from_arrays(pa.array([i % 3 for i in range(4000)], type=pa.int32()), base_dict.slice(0, 3))
    c1 = pa.DictionaryArray.from_arrays(pa.array([i % 3 for i in range(4000)], type=pa.int32()), base_dict.slice(2, 3))
    c2 = pa.DictionaryArray.from_arrays(
        pa.array([i % 3 for i in range(4000)], type=pa.int32()),
        pa.array(["five", "zero", "extra"], type=pa.string()),
    )
    batches = [
        pa.record_batch([c0, pa.array(range(0, 4000), type=pa.int64())], names=["k", "v"]),
        pa.record_batch([c1, pa.array(range(4000, 8000), type=pa.int64())], names=["k", "v"]),
        pa.record_batch([c2, pa.array(range(8000, 12000), type=pa.int64())], names=["k", "v"]),
    ]
    left_dict = pa.Table.from_batches(batches)
    left_flat = pa.table({
        "k": pa.concat_arrays([c0.cast(pa.string()), c1.cast(pa.string()), c2.cast(pa.string())]),
        "v": pa.array(range(12000), type=pa.int64()),
    })
    right = pa.table({
        "k": pa.array(["zero", "two", "four", "five"], type=pa.string()),
        "w": pa.array([1, 2, 4, 5], type=pa.int64()),
    })

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=256 << 20)
    sess = qx.Session(rt, query_memory_limit=128 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("lf", sess.from_arrow(left_flat))
    sess.register("r", sess.from_arrow(right))

    for sql in [
        "SELECT l.k, COUNT(*), SUM(l.v), SUM(r.w) FROM {L} l JOIN r ON l.k = r.k GROUP BY l.k",
        "SELECT COUNT(*), SUM(l.v) FROM {L} l WHERE l.k IN (SELECT k FROM r)",
        "SELECT l.k, COUNT(*) FROM {L} l LEFT JOIN r ON l.k = r.k GROUP BY l.k",
    ]:
        assert _run_sorted(sess, sql.format(L="ld")) == _run_sorted(sess, sql.format(L="lf"))


def test_dict_probe_empty_build_and_large_dict_cache_bitset():
    # Small fixture for empty build table parity across join types.
    small_dict = pa.array([f"e_{i}" for i in range(64)], type=pa.string())
    small_arr = pa.DictionaryArray.from_arrays(pa.array([i % 64 for i in range(1000)], type=pa.int32()), small_dict)
    small_left_d = pa.table({"k": _make_shared_chunks(small_arr, 250), "v": pa.array(range(1000), type=pa.int64())})
    small_left_f = pa.table({"k": small_arr.cast(pa.string()), "v": pa.array(range(1000), type=pa.int64())})
    right_empty = pa.table({"k": pa.array([], type=pa.string()), "w": pa.array([], type=pa.int64())})

    # Exercises bitset + heads path (>= 65536 dictionary entries).
    rng = random.Random(42)
    num_entries = 70_000
    dict_vals = pa.array([f"entry_{i:06d}" for i in range(num_entries)], type=pa.string())
    n = 160_000
    codes = [rng.randrange(num_entries) if i % 23 != 0 else None for i in range(n)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 20_000), "v": pa.array(range(n), type=pa.int64())})
    left_flat = pa.table({"k": dict_arr.cast(pa.string()), "v": pa.array(range(n), type=pa.int64())})
    right_some = pa.table({
        "k": pa.array([f"entry_{i:06d}" for i in range(0, num_entries, 500)], type=pa.string()),
        "w": pa.array(range(num_entries // 500), type=pa.int64()),
    })

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=512 << 20)
    sess = qx.Session(rt, query_memory_limit=256 << 20)
    sess.register("sd", sess.from_arrow(small_left_d))
    sess.register("sf", sess.from_arrow(small_left_f))
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("lf", sess.from_arrow(left_flat))
    sess.register("r_some", sess.from_arrow(right_some))
    sess.register("r_empty", sess.from_arrow(right_empty))

    for ld_name, lf_name, rname in (("sd", "sf", "r_empty"), ("ld", "lf", "r_some")):
        for sql in [
            f"SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM {{L}} l JOIN {rname} r ON l.k = r.k",
            f"SELECT COUNT(*), SUM(l.v), SUM(r.w) FROM {{L}} l LEFT JOIN {rname} r ON l.k = r.k",
            f"SELECT COUNT(*), SUM(l.v) FROM {{L}} l WHERE l.k IN (SELECT k FROM {rname})",
            f"SELECT COUNT(*), SUM(l.v) FROM {{L}} l WHERE NOT EXISTS (SELECT 1 FROM {rname} r WHERE r.k = l.k)",
            f"SELECT l.k, r.w FROM {{L}} l JOIN {rname} r ON l.k = r.k ORDER BY r.w, l.v LIMIT 10",
        ]:
            assert _run_sorted(sess, sql.format(L=ld_name)) == _run_sorted(sess, sql.format(L=lf_name))


def test_dict_probe_spill_to_disk(tmp_path):
    # Force GraceJoin spill with the dictionary column explicitly on the probe (left) side via Query.join,
    # so probe dictionary strings are materialized and written to disk under a tight 2 MiB limit.
    rng = random.Random(123)
    num_keys = 16_000
    keys = [f"spill_key_{i:05d}_" + ("x" * 200) for i in range(num_keys)]
    dict_vals = pa.array(keys, type=pa.string())
    n = 32_000
    codes = [rng.randrange(num_keys) for _ in range(n)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 4000), "v": pa.array(range(n), type=pa.int64())})
    left_flat = pa.table({"k": dict_arr.cast(pa.string()), "v": pa.array(range(n), type=pa.int64())})
    right = pa.table({
        "k": pa.array(keys, type=pa.string()),
        "w": pa.array(range(num_keys), type=pa.int64()),
    })

    rt_ref = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=256 << 20)
    sess_ref = qx.Session(rt_ref, query_memory_limit=128 << 20)
    exp_tbl = sess_ref.from_arrow(left_flat).join(sess_ref.from_arrow(right), on="k", how="left").collect().to_arrow()
    exp = (len(exp_tbl), sum(exp_tbl["v"].to_pylist()), sum(x for x in exp_tbl["w"].to_pylist() if x is not None))

    spill_dir = (tmp_path / "spill").resolve()
    spill_dir.mkdir()
    rt_spill = qx.Runtime(cpu_threads=2, io_threads=2, memory_limit=64 << 20,
                          spill_directory=str(spill_dir), max_spill_bytes=256 << 20)
    sess_spill = qx.Session(rt_spill, query_memory_limit=2 << 20)
    st = sess_spill.from_arrow(left_dict).join(sess_spill.from_arrow(right), on="k", how="left").stream(profile=True)
    got_tbl = pa.Table.from_batches([pa.record_batch(b) for b in st])
    got = (len(got_tbl), sum(got_tbl["v"].to_pylist()), sum(x for x in got_tbl["w"].to_pylist() if x is not None))
    assert got == exp
    assert any(op["spill_bytes_written"] > 0 for op in st.profile.operators if op["name"] == "HashJoin")


def test_dict_probe_avoids_32bit_offset_overflow():
    # 32 KiB string repeated 70,000 times (~2.24 GiB flattened, exceeding 32-bit UTF-8 offsets).
    # Keeping the probe key dictionary-encoded lets the join succeed without flattening all rows.
    big_miss = "m" * 32_768
    big_hit = "h" * 32_768
    dict_vals = pa.array([big_miss, big_hit], type=pa.string())
    n = 70_000
    codes = [1 if i in (5, 50_000) else 0 for i in range(n)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 10_000), "v": pa.array(range(n), type=pa.int64())})
    right = pa.table({"k": pa.array([big_hit], type=pa.string()), "w": pa.array([99], type=pa.int64())})

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=256 << 20)
    sess = qx.Session(rt, query_memory_limit=128 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("r", sess.from_arrow(right))

    res = sess.sql("SELECT COUNT(*) AS n, SUM(l.v) AS sv, SUM(r.w) AS sw FROM ld l JOIN r ON l.k = r.k").collect().to_arrow().to_pylist()
    assert res == [{"n": 2, "sv": 50_005, "sw": 198}]
    # Selective emission of the matching 2 strings also succeeds without overflowing 32-bit offsets.
    emitted = sess.sql("SELECT l.v, OCTET_LENGTH(l.k) AS len, r.w FROM ld l JOIN r ON l.k = r.k ORDER BY l.v").collect().to_arrow().to_pylist()
    assert emitted == [{"v": 5, "len": 32_768, "w": 99}, {"v": 50_000, "len": 32_768, "w": 99}]


def test_dict_probe_fit_pairs_splits_oversized_matches():
    # Duplicate build matches on long dictionary-coded probe strings exceed p.share and force FitPairs splitting.
    big = "a" * 16_384
    other = "b" * 16_384
    dict_vals = pa.array([big, other], type=pa.string())
    n = 256
    codes = [0 if i % 2 == 0 else 1 for i in range(n)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 128), "v": pa.array(range(n), type=pa.int64())})
    # 8 duplicate build rows per key => 128 * 8 = 1024 matched pairs * 16 KiB = 16 MiB > 2 MiB query limit.
    right = pa.table({
        "k": pa.array([big] * 8, type=pa.string()),
        "w": pa.array(range(8), type=pa.int64()),
    })

    rt = qx.Runtime(cpu_threads=2, io_threads=1, memory_limit=64 << 20)
    sess = qx.Session(rt, query_memory_limit=2 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("r", sess.from_arrow(right))

    # Stream output while projecting l.k so FitPairs must measure dictionary string lengths and split batches.
    st = sess.sql("SELECT l.v, l.k, r.w FROM ld l JOIN r ON l.k = r.k").stream()
    total_rows = 0
    total_v = 0
    total_w = 0
    for batch in st:
        rb = pa.record_batch(batch)
        total_rows += rb.num_rows
        total_v += sum(rb.column("v").to_pylist())
        total_w += sum(rb.column("w").to_pylist())
        assert all(len(s) == 16_384 for s in rb.column("k").to_pylist())
    assert total_rows == 128 * 8
    assert total_v == sum(range(0, n, 2)) * 8
    assert total_w == sum(range(8)) * 128


def test_dict_probe_range_filter_uses_key_expression():
    # Enough duplicate build keys to activate RangeSearch with a join filter referencing the probe key text.
    keys = ["a", "bb", "ccc", "dddd", "eeeee"]
    dict_vals = pa.array(keys, type=pa.string())
    n = 4_000
    codes = [i % len(keys) for i in range(n)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 1000), "v": pa.array(range(n), type=pa.int64())})
    left_flat = pa.table({"k": dict_arr.cast(pa.string()), "v": pa.array(range(n), type=pa.int64())})
    # 120 duplicate build rows per key so RangeSearch activates on r.w.
    r_k = [keys[i % len(keys)] for i in range(600)]
    r_w = [(i % 7) for i in range(600)]
    right = pa.table({"k": pa.array(r_k, type=pa.string()), "w": pa.array(r_w, type=pa.int64())})

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=128 << 20)
    sess = qx.Session(rt, query_memory_limit=64 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("lf", sess.from_arrow(left_flat))
    sess.register("r", sess.from_arrow(right))

    sql = "SELECT COUNT(*) AS n, SUM(l.v) AS sv, SUM(r.w) AS sw FROM {L} l JOIN r ON l.k = r.k AND LENGTH(l.k) < r.w"
    got = sess.sql(sql.format(L="ld")).collect().to_arrow().to_pylist()
    exp = sess.sql(sql.format(L="lf")).collect().to_arrow().to_pylist()
    assert got == exp
    assert got[0]["n"] > 0


def test_dict_probe_spill_and_semi_slice_long_strings(tmp_path):
    # Repeated 16 KiB dictionary strings whose expanded batch (2,048 * 16 KiB = 32 MiB) exceeds the 2 MiB budget.
    big = "s" * 16_384
    dict_vals = pa.array([big], type=pa.string())
    n = 2_048
    dict_arr = pa.DictionaryArray.from_arrays(pa.array([0] * n, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, n), "v": pa.array(range(n), type=pa.int64())})
    right_small = pa.table({"k": pa.array([big], type=pa.string()), "w": pa.array([1], type=pa.int64())})

    # 1. Whole-batch SEMI join emitting l.k must slice expanded output to fit the 2 MiB budget.
    rt = qx.Runtime(cpu_threads=2, io_threads=1, memory_limit=64 << 20)
    sess = qx.Session(rt, query_memory_limit=2 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("rs", sess.from_arrow(right_small))
    st = sess.sql("SELECT l.v, l.k FROM ld l WHERE EXISTS (SELECT 1 FROM rs r WHERE r.k = l.k)").stream()
    rows = 0
    for batch in st:
        rb = pa.record_batch(batch)
        rows += rb.num_rows
        assert all(len(s) == 16_384 for s in rb.column("k").to_pylist())
    assert rows == n

    # 2. Spilling join (GraceJoin::WriteInput) with dictionary explicitly on the probe (left) side via Query.join,
    # so GraceJoin must slice before expanding the repeated 16 KiB dictionary strings to disk.
    spill_dir = (tmp_path / "spill_long").resolve()
    spill_dir.mkdir()
    r_keys = [big] + [f"pad_{i:05d}_" + ("p" * 200) for i in range(12_000)]
    right_big = pa.table({"k": pa.array(r_keys, type=pa.string()), "w": pa.array(range(len(r_keys)), type=pa.int64())})
    rt_spill = qx.Runtime(cpu_threads=2, io_threads=2, memory_limit=64 << 20,
                          spill_directory=str(spill_dir), max_spill_bytes=256 << 20)
    sess_spill = qx.Session(rt_spill, query_memory_limit=2 << 20)
    st_spill = sess_spill.from_arrow(left_dict).join(sess_spill.from_arrow(right_big), on="k", how="inner").stream(profile=True)
    got_rows = 0
    got_sv = 0
    for batch in st_spill:
        rb = pa.record_batch(batch)
        got_rows += rb.num_rows
        got_sv += sum(rb.column("v").to_pylist())
        assert all(len(s) == 16_384 for s in rb.column("k").to_pylist())
    assert got_rows == n
    assert got_sv == sum(range(n))
    assert any(op["spill_bytes_written"] > 0 for op in st_spill.profile.operators if op["name"] == "HashJoin")


def test_dict_probe_null_dictionary_entry_never_matches_empty():
    # A NULL entry inside the dictionary values array must never match "" on the build side,
    # even after DictProbeCache activates (> 2,048 probe rows).
    dict_vals = pa.array([None, "", "hit"], type=pa.string())
    n = 6_000
    codes = [i % 3 for i in range(n)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 1500), "v": pa.array(range(n), type=pa.int64())})
    left_flat = pa.table({"k": dict_arr.cast(pa.string()), "v": pa.array(range(n), type=pa.int64())})
    right = pa.table({"k": pa.array(["", "hit"], type=pa.string()), "w": pa.array([10, 20], type=pa.int64())})

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=128 << 20)
    sess = qx.Session(rt, query_memory_limit=64 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("lf", sess.from_arrow(left_flat))
    sess.register("r", sess.from_arrow(right))

    for sql in [
        "SELECT COUNT(*) AS n, SUM(l.v) AS sv, SUM(r.w) AS sw FROM {L} l JOIN r ON l.k = r.k",
        "SELECT COUNT(*) AS n, SUM(l.v) AS sv FROM {L} l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        "SELECT COUNT(*) AS n, SUM(l.v) AS sv FROM {L} l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
    ]:
        got = sess.sql(sql.format(L="ld")).collect().to_arrow().to_pylist()
        exp = sess.sql(sql.format(L="lf")).collect().to_arrow().to_pylist()
        assert got == exp


def test_dict_probe_selective_large_dict_partners_and_right_semi():
    # >= 65,536 dictionary entries activates the combined bits + heads DictProbeCache path.
    # Row 0 of every chunk is a miss so MarkPartners (RIGHT SEMI / RIGHT ANTI) and ExpandInner (INNER)
    # both exercise partners-bitset skipping and groups[0] == missing initialization.
    n_dict = 70_000
    dict_vals = pa.array([f"k_{i:06d}" for i in range(n_dict)], type=pa.string())
    # 140,000 probe rows (2 * n_dict) across chunks so DictProbeCache activates after the first chunk.
    # Only code 42 matches the build side (very selective: ~0.1% hit rate, row 0 of every chunk misses).
    n_probe = 140_000
    codes = [42 if (i % 1000 == 77) else (i % n_dict if (i % n_dict) != 42 else 0) for i in range(n_probe)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 10_000), "v": pa.array(range(n_probe), type=pa.int64())})
    left_flat = pa.table({"k": dict_arr.cast(pa.string()), "v": pa.array(range(n_probe), type=pa.int64())})
    right = pa.table({
        "k": pa.array(["k_000042", "k_never_matched_a", "k_never_matched_b"], type=pa.string()),
        "w": pa.array([10, 20, 30], type=pa.int64()),
    })

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=256 << 20)
    sess = qx.Session(rt, query_memory_limit=128 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("lf", sess.from_arrow(left_flat))
    sess.register("r", sess.from_arrow(right))

    for sql in [
        "SELECT COUNT(*) AS n, SUM(l.v) AS sv, SUM(r.w) AS sw FROM {L} l JOIN r ON l.k = r.k",
        "SELECT COUNT(*) AS n, COUNT(r.w) AS nw, SUM(l.v) AS sv, SUM(r.w) AS sw FROM {L} l LEFT JOIN r ON l.k = r.k",
        "SELECT COUNT(*) AS n, COUNT(r.w) AS nw, SUM(l.v) AS sv, SUM(r.w) AS sw FROM {L} l FULL OUTER JOIN r ON l.k = r.k",
        "SELECT l.v, r.w FROM {L} l LEFT JOIN r ON l.k = r.k WHERE l.v BETWEEN 110000 AND 112000 ORDER BY l.v, r.w",
        "SELECT l.v, r.w FROM {L} l FULL OUTER JOIN r ON l.k = r.k WHERE l.v IS NULL OR l.v BETWEEN 110000 AND 112000 ORDER BY l.v, r.w",
        "SELECT COUNT(*) AS n, SUM(r.w) AS sw FROM r WHERE EXISTS (SELECT 1 FROM {L} l WHERE l.k = r.k)",
        "SELECT COUNT(*) AS n, SUM(r.w) AS sw FROM r WHERE NOT EXISTS (SELECT 1 FROM {L} l WHERE l.k = r.k)",
        "SELECT COUNT(*) AS n, SUM(l.v) AS sv FROM {L} l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        "SELECT COUNT(*) AS n, SUM(l.v) AS sv FROM {L} l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
    ]:
        got = sess.sql(sql.format(L="ld")).collect().to_arrow().to_pylist()
        exp = sess.sql(sql.format(L="lf")).collect().to_arrow().to_pylist()
        assert got == exp


def test_dict_probe_large_dict_cache_respects_tight_limit_with_downstream_group_by():
    # With a tight query memory limit, DictProbeCache stays within 1/16 of free memory (and yields
    # via AddSpare) so a downstream GROUP BY / ORDER BY still succeeds with exact results.
    n_dict = 70_000
    dict_vals = pa.array([f"key_{i:06d}" for i in range(n_dict)], type=pa.string())
    n_probe = 180_000
    codes = [i % n_dict for i in range(n_probe)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 15_000), "v": pa.array([i % 17 for i in range(n_probe)], type=pa.int64())})
    left_flat = pa.table({"k": dict_arr.cast(pa.string()), "v": pa.array([i % 17 for i in range(n_probe)], type=pa.int64())})
    right = pa.table({
        "k": pa.array([f"key_{i:06d}" for i in range(0, n_dict, 50)], type=pa.string()),
        "w": pa.array([i % 11 for i in range(n_dict // 50)], type=pa.int64()),
    })

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=128 << 20)
    # 8 MiB limit gives free/16 ≈ 450 KiB >= 289 KiB cache so DictProbeCache activates while
    # the downstream GROUP BY still finishes cleanly under the budget.
    sess_tight = qx.Session(rt, query_memory_limit=8 << 20)
    sess_ref = qx.Session(rt, query_memory_limit=64 << 20)
    sess_tight.register("ld", sess_tight.from_arrow(left_dict))
    sess_tight.register("r", sess_tight.from_arrow(right))
    sess_ref.register("lf", sess_ref.from_arrow(left_flat))
    sess_ref.register("r", sess_ref.from_arrow(right))

    sql = "SELECT r.w, COUNT(*) AS n, SUM(l.v) AS sv FROM {L} l LEFT JOIN r ON l.k = r.k GROUP BY r.w ORDER BY r.w"
    got = sess_tight.sql(sql.format(L="ld")).collect().to_arrow().to_pylist()
    exp = sess_ref.sql(sql.format(L="lf")).collect().to_arrow().to_pylist()
    assert got == exp


def test_dict_probe_right_semi_anti_word_boundary_large_dict():
    # >= 65,536 dictionary entries activates the bits + heads path. Placing hits specifically on
    # lane 63 (and 191, 319, ...) immediately before all-miss 64-row words ensures MarkPartners
    # advances from lane 63 to lane 64 and would read stale group IDs from FillDictBlock if
    # all-zero words of `partners` were left unwritten in `groups`.
    n_dict = 70_000
    dict_vals = pa.array([f"k_{i:06d}" for i in range(n_dict)], type=pa.string())
    n_probe = 200_000
    # Hit ONLY on lanes 63, 191, 319, ... (i % 128 == 63) so word 1, 3, 5, ... (lanes 64..127, ...)
    # are completely empty right after a hit on the last lane of the preceding word.
    codes = [42 if (i % 128 == 63) else (i % n_dict if (i % n_dict) != 42 else 0) for i in range(n_probe)]
    dict_arr = pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), dict_vals)
    # Chunk size 10,240 (a multiple of 1,024) preserves exact 64-row word alignment in every block.
    left_dict = pa.table({"k": _make_shared_chunks(dict_arr, 10_240), "v": pa.array(range(n_probe), type=pa.int64())})
    left_flat = pa.table({"k": dict_arr.cast(pa.string()), "v": pa.array(range(n_probe), type=pa.int64())})
    right = pa.table({
        "k": pa.array(["none0", "none1", "k_000042", "none2", "none3", "none4"], type=pa.string()),
        "w": pa.array([0, 1, 2, 3, 4, 5], type=pa.int64()),
    })

    rt = qx.Runtime(cpu_threads=4, io_threads=1, memory_limit=256 << 20)
    sess = qx.Session(rt, query_memory_limit=128 << 20)
    sess.register("ld", sess.from_arrow(left_dict))
    sess.register("lf", sess.from_arrow(left_flat))
    sess.register("r", sess.from_arrow(right))

    for sql in [
        "SELECT r.w, r.k FROM r WHERE EXISTS (SELECT 1 FROM {L} l WHERE l.k = r.k) ORDER BY r.w",
        "SELECT r.w, r.k FROM r WHERE NOT EXISTS (SELECT 1 FROM {L} l WHERE l.k = r.k) ORDER BY r.w",
    ]:
        exp = sess.sql(sql.format(L="lf")).collect().to_arrow().to_pylist()
        for _ in range(5):
            got = sess.sql(sql.format(L="ld")).collect().to_arrow().to_pylist()
            assert got == exp
