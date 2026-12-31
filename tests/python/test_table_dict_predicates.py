# SPDX-License-Identifier: MIT
"""Dictionary-entry string predicates, byte lengths, and selective hydration on Arrow tables."""

import random

import pyarrow as pa
import pytest
import quixote as qe


def _make_shared_dict_table(idx_type, val_type, rows=12_000, n_dict=6_000, chunks=3, slice_dict=False):
    rng = random.Random(17)
    if idx_type == pa.int8():
        n_dict = min(n_dict, 100)
    raw_entries = []
    for i in range(n_dict):
        if i % 40 == 0:
            raw_entries.append(None)
        elif i % 37 == 1:
            raw_entries.append("")
        elif i % 29 == 2:
            raw_entries.append("https://google.com/search?q=alpha")
        elif i % 23 == 3:
            raw_entries.append(f"HTTPS://YANDEX.RU/path/{i % 15}")
        else:
            raw_entries.append(f"row_item_{i:05d}")
    dict_arr = pa.array(raw_entries, type=val_type)
    if slice_dict:
        dict_arr = dict_arr.slice(3, len(dict_arr) - 3)
    dlen = len(dict_arr)
    dict_chunks = []
    flat_chunks = []
    id_chunks = []
    chunk_rows = rows // chunks
    for c in range(chunks):
        codes = [None if rng.random() < 0.07 else rng.randrange(dlen) for _ in range(chunk_rows)]
        idx = pa.array(codes, type=idx_type)
        da = pa.DictionaryArray.from_arrays(idx, dict_arr)
        dict_chunks.append(da)
        flat_chunks.append(da.cast(val_type))
        id_chunks.append(pa.array(range(c * chunk_rows, (c + 1) * chunk_rows), type=pa.int64()))
    return (
        pa.table({"id": pa.chunked_array(id_chunks), "k": pa.chunked_array(dict_chunks)}),
        pa.table({"id": pa.chunked_array(id_chunks), "k": pa.chunked_array(flat_chunks)}),
    )


@pytest.mark.parametrize("idx_type", [pa.int8(), pa.int16(), pa.int32(), pa.uint32(), pa.int64()])
@pytest.mark.parametrize("val_type", [pa.string(), pa.large_string()])
def test_shared_dictionary_predicates_and_hydration(idx_type, val_type):
    t_dict, t_flat = _make_shared_dict_table(idx_type, val_type, slice_dict=(idx_type == pa.int32()))
    rt = qe.Runtime(cpu_threads=4, memory_limit=256 * 1024 * 1024)
    try:
        with qe.Session(rt) as sess:
            queries = [
                "SELECT COUNT(*) AS n FROM t WHERE k LIKE '%google%'",
                "SELECT COUNT(*) AS n FROM t WHERE k ILIKE '%yandex%'",
                "SELECT COUNT(*) AS n FROM t WHERE REGEXP_MATCHES(k, 'google|YANDEX')",
                "SELECT COUNT(*) AS n FROM t WHERE k = 'https://google.com/search?q=alpha'",
                "SELECT COUNT(*) AS n FROM t WHERE k <> ''",
                "SELECT COUNT(*) AS n FROM t WHERE k IN ('https://google.com/search?q=alpha', '', 'row_item_00005')",
                "SELECT COUNT(*) AS n FROM t WHERE k IS NULL",
                "SELECT COUNT(*) AS n FROM t WHERE k IS NOT NULL",
                "SELECT COUNT(*) AS n FROM t WHERE id < 50 AND k LIKE '%google%'",
                "SELECT COUNT(*) AS n FROM t WHERE id >= 0 AND k LIKE '%google%'",
                "SELECT SUM(OCTET_LENGTH(k)) AS s, COUNT(OCTET_LENGTH(k)) AS c FROM t",
                "SELECT SUM(OCTET_LENGTH(k)) AS s FROM t WHERE k LIKE '%google%'",
                "SELECT MIN(k) AS mn, MAX(k) AS mx, COUNT(*) AS n FROM t WHERE k LIKE '%google%'",
                "SELECT id, k FROM t WHERE id IN (5, 500, 5000) ORDER BY id",
                "SELECT k, COUNT(*) AS n FROM t WHERE k ILIKE '%yandex%' GROUP BY k ORDER BY n DESC, k ASC LIMIT 10",
            ]
            for sql in queries:
                rd = sess.sql(sql, tables={"t": t_dict}).to_arrow().to_pylist()
                rf = sess.sql(sql, tables={"t": t_flat}).to_arrow().to_pylist()
                assert rd == rf, f"Mismatch for {idx_type}/{val_type}: {sql}"
    finally:
        rt.close()


def test_multi_dict_and_oversized_dict_fallback():
    rng = random.Random(99)
    # Multi-dict (non-unified) chunks.
    chunks, flats = [], []
    for c in range(4):
        d = pa.array([f"c{c}_google_{i}" if i % 5 == 0 else f"c{c}_other_{i}" for i in range(1000)], type=pa.string())
        da = pa.DictionaryArray.from_arrays(pa.array([rng.randrange(1000) for _ in range(2000)], type=pa.int32()), d)
        chunks.append(da)
        flats.append(da.cast(pa.string()))
    t_multi = pa.table({"k": pa.chunked_array(chunks)})
    t_multi_flat = pa.table({"k": pa.chunked_array(flats)})

    # Oversized dictionary (dict_rows < entries).
    big_d = pa.array([f"rare_google_{i}" if i % 7 == 0 else f"rare_{i}" for i in range(10_000)], type=pa.string())
    da_over = pa.DictionaryArray.from_arrays(pa.array([rng.randrange(10_000) for _ in range(500)], type=pa.int32()), big_d)
    t_over = pa.table({"k": da_over})
    t_over_flat = pa.table({"k": da_over.cast(pa.string())})

    rt = qe.Runtime(cpu_threads=4, memory_limit=256 * 1024 * 1024)
    try:
        with qe.Session(rt) as sess:
            for td, tf in [(t_multi, t_multi_flat), (t_over, t_over_flat)]:
                for sql in [
                    "SELECT COUNT(*) AS n FROM t WHERE k LIKE '%google%'",
                    "SELECT SUM(OCTET_LENGTH(k)) AS s FROM t",
                    "SELECT MIN(k) AS mn, COUNT(*) AS n FROM t WHERE k LIKE '%google%'",
                ]:
                    assert sess.sql(sql, tables={"t": td}).to_arrow().to_pylist() == \
                           sess.sql(sql, tables={"t": tf}).to_arrow().to_pylist()
    finally:
        rt.close()


def test_binary_dictionary_byte_lengths_and_nulls():
    for val_type in (pa.binary(), pa.large_binary()):
        d = pa.array([b"abc", b"123456", None, b""], type=val_type)
        idx = pa.array([0, 1, 2, 3, None, 1, 0], type=pa.int32())
        da = pa.DictionaryArray.from_arrays(idx, d)
        t_dict = pa.table({"k": da})
        t_flat = pa.table({"k": da.cast(val_type)})
        rt = qe.Runtime(cpu_threads=2, memory_limit=128 * 1024 * 1024)
        try:
            with qe.Session(rt) as sess:
                for sql in [
                    "SELECT SUM(OCTET_LENGTH(k)) AS s, COUNT(OCTET_LENGTH(k)) AS c FROM t",
                    "SELECT COUNT(*) AS n FROM t WHERE k IS NULL",
                    "SELECT COUNT(*) AS n FROM t WHERE OCTET_LENGTH(k) > 3",
                ]:
                    assert sess.sql(sql, tables={"t": t_dict}).to_arrow().to_pylist() == \
                           sess.sql(sql, tables={"t": t_flat}).to_arrow().to_pylist()
        finally:
            rt.close()


def test_shared_dictionary_avoids_32bit_offset_overflow():
    big_a = "a" * 32768
    big_b = "b" * 16380 + "needle" + "b" * 16382
    d = pa.array([big_a, big_b], type=pa.string())
    n = 70_000
    codes = [1 if i % 7000 == 0 else 0 for i in range(n)]  # 10 rows match
    t = pa.table({
        "id": pa.array(range(n), type=pa.int64()),
        "k": pa.DictionaryArray.from_arrays(pa.array(codes, type=pa.int32()), d),
    })
    rt = qe.Runtime(cpu_threads=4, memory_limit=256 * 1024 * 1024)
    try:
        with qe.Session(rt) as sess:
            assert sess.sql("SELECT COUNT(*) AS n FROM t WHERE k LIKE '%needle%'", tables={"t": t}).to_arrow().to_pylist() == [{"n": 10}]
            assert sess.sql("SELECT SUM(OCTET_LENGTH(k)) AS s FROM t", tables={"t": t}).to_arrow().to_pylist() == [{"s": n * 32768}]
            rows = sess.sql("SELECT id, OCTET_LENGTH(k) AS l FROM t WHERE id = 5", tables={"t": t}).to_arrow().to_pylist()
            assert rows == [{"id": 5, "l": 32768}]
            selected = sess.sql("SELECT id, k FROM t WHERE k LIKE '%needle%' ORDER BY id", tables={"t": t}).to_arrow()
            assert selected.num_rows == 10
            assert selected.column("k")[0].as_py() == big_b
    finally:
        rt.close()


def test_long_dictionary_hydration_bounded_memory():
    # Two 32,768-row parts of long dictionary strings (~1,000 B average): decoding a whole part at once
    # would allocate >64 MiB per thread. Slicing decoded survivors to <= 256 KiB (and per-context share)
    # keeps the minimum working memory limit close to that of the plain column for both entry-filtered
    # and non-entry-filtered queries.
    rng = random.Random(2026)
    n_dict = 2_000
    n_rows = 65_536
    entries = [("google " if i % 9 == 0 else "") + ("x" * (i % 2001)) + str(i) for i in range(n_dict)]
    dict_arr = pa.array(entries, type=pa.string())
    d_col = pa.DictionaryArray.from_arrays(pa.array([rng.randrange(n_dict) for _ in range(n_rows)], type=pa.int32()), dict_arr)
    e_col = pa.DictionaryArray.from_arrays(pa.array([rng.randrange(n_dict) for _ in range(n_rows)], type=pa.int32()), dict_arr)
    t_dict = pa.table({
        "d": d_col,
        "e": e_col,
        "i": pa.array(range(n_rows), type=pa.int64()),
        "v": pa.array([rng.randrange(50) for _ in range(n_rows)], type=pa.int64()),
    })
    t_flat = t_dict.set_column(0, "d", d_col.cast(pa.string())).set_column(1, "e", e_col.cast(pa.string()))

    queries = [
        "SELECT COUNT(*) AS n FROM t WHERE d LIKE '%google%'",
        "SELECT i, d FROM t WHERE d NOT LIKE '%y%' ORDER BY i LIMIT 20",
        "SELECT i, d, e, OCTET_LENGTH(d) AS o FROM t WHERE COALESCE(e, 'none') <> 'x1' ORDER BY i LIMIT 20",
        "SELECT MIN(d) AS a, MAX(e) AS b, COUNT(d) AS n FROM t WHERE e NOT LIKE '%1%'",
        "SELECT i, d FROM t WHERE d <> '' ORDER BY i LIMIT 20",
        "SELECT i, d FROM t WHERE v < 5 ORDER BY i LIMIT 20",
    ]

    def least_kib(tbl, sql, rt):
        lo, hi = 16, 1 << 17
        while hi / lo > 1.25:
            mid = (lo * hi) ** 0.5
            ok = True
            with qe.Session(rt, query_memory_limit=int(mid * 1024)) as sess:
                sess.register("t", sess.from_arrow(tbl))
                try:
                    sess.sql(sql).collect()
                except qe.ResourceLimitError:
                    ok = False
            if ok:
                hi = mid
            else:
                lo = mid
        return hi

    rt = qe.Runtime(cpu_threads=4, memory_limit=512 * 1024 * 1024)
    try:
        with qe.Session(rt, query_memory_limit=256 * 1024 * 1024) as ref:
            ref.register("td", ref.from_arrow(t_dict))
            ref.register("tf", ref.from_arrow(t_flat))
            for sql in queries:
                rd = ref.sql(sql.replace("FROM t", "FROM td")).collect(profile=True)
                rf = ref.sql(sql.replace("FROM t", "FROM tf")).collect()
                assert rd.to_arrow().to_pylist() == rf.to_arrow().to_pylist(), f"Mismatch: {sql}"
                assert rd.profile.peak_working_bytes < 16 * 1024 * 1024, f"Peak too high for {sql}: {rd.profile.peak_working_bytes}"

        for sql in queries:
            flat_kib = least_kib(t_flat, sql, rt)
            dict_kib = least_kib(t_dict, sql, rt)
            assert dict_kib <= max(flat_kib * 2.5, 256), (
                f"Dict least memory ({dict_kib:.0f} KiB) exceeded bound vs plain ({flat_kib:.0f} KiB) for: {sql}"
            )
    finally:
        rt.close()


def test_flat_column_byte_lengths_under_tight_limit():
    # A 65,536-row flat text column would allocate 256 KiB+ per 32,768-row batch in DecodeByteLengths
    # if row count were not bounded by per-context share; it must succeed under a 128 KiB limit.
    n = 65_536
    vals = [None if i % 17 == 0 else f"item_{i % 500}" for i in range(n)]
    flat = pa.table({"k": pa.array(vals, type=pa.string()), "v": pa.array([i % 50 for i in range(n)], type=pa.int64())})
    exp_all = sum(len(s) for s in vals if s is not None)
    exp_filt = sum(len(s) for i, s in enumerate(vals) if s is not None and (i % 50) < 25)

    for threads in (1, 4):
        rt = qe.Runtime(cpu_threads=threads, memory_limit=64 * 1024 * 1024)
        try:
            with qe.Session(rt, query_memory_limit=128 * 1024) as sess:
                sess.register("t", sess.from_arrow(flat))
                got_all = sess.sql("SELECT SUM(OCTET_LENGTH(k)) AS s FROM t").collect().to_arrow().to_pylist()
                got_filt = sess.sql("SELECT SUM(OCTET_LENGTH(k)) AS s FROM t WHERE v < 25").collect().to_arrow().to_pylist()
                assert got_all == [{"s": exp_all}]
                assert got_filt == [{"s": exp_filt}]
        finally:
            rt.close()


def test_plain_long_text_beside_dict_and_byte_length_bounded():
    # A plain 2,000-byte text column or nested list beside a dictionary column or OCTET_LENGTH(d)
    # must not blow up memory: byte-length-only filters stay uncompacted (zero-copy plain text),
    # and decoded-dictionary slices bound copied plain/nested bytes via ColumnRangeBytes.
    rng = random.Random(2026)
    n_rows = 40_000
    d_vals = pa.array([f"short_{i}" for i in range(500)], type=pa.string())
    d_col = pa.DictionaryArray.from_arrays(
        pa.array([rng.randrange(500) for _ in range(n_rows)], type=pa.int32()), d_vals
    )
    plain_col = pa.array([f"p{i:06d}_" + ("a" * 2000) for i in range(n_rows)], type=pa.string())
    list_col = pa.array([[f"el_{i % 30}_" + ("b" * 400), "tail"] for i in range(n_rows)], type=pa.list_(pa.string()))
    t_dict = pa.table({
        "i": pa.array(range(n_rows), type=pa.int64()),
        "v": pa.array([i % 50 for i in range(n_rows)], type=pa.int64()),
        "d": d_col,
        "plain": plain_col,
        "lst": list_col,
    })
    t_flat = t_dict.set_column(2, "d", d_col.cast(pa.string()))

    queries = [
        "SELECT MAX(OCTET_LENGTH(d)) AS o, MAX(plain) AS p FROM t WHERE v < 25",
        "SELECT MAX(d) AS md, MAX(plain) AS mp, COUNT(*) AS n FROM t WHERE v < 25",
        "SELECT MAX(d) AS md, MAX(plain) AS mp FROM t WHERE v >= 0",
        "SELECT i, d, lst FROM t WHERE v < 25 ORDER BY i LIMIT 20",
    ]

    rt = qe.Runtime(cpu_threads=4, memory_limit=256 * 1024 * 1024)
    try:
        with qe.Session(rt, query_memory_limit=128 * 1024 * 1024) as ref:
            ref.register("td", ref.from_arrow(t_dict))
            ref.register("tf", ref.from_arrow(t_flat))
            for sql in queries:
                rd = ref.sql(sql.replace("FROM t", "FROM td")).collect(profile=True)
                rf = ref.sql(sql.replace("FROM t", "FROM tf")).collect()
                assert rd.to_arrow().to_pylist() == rf.to_arrow().to_pylist(), f"Mismatch: {sql}"
                assert rd.profile.peak_working_bytes < 16 * 1024 * 1024, (
                    f"Peak too high for {sql}: {rd.profile.peak_working_bytes}"
                )

        # Must also succeed under a tight 4 MiB limit with 4 threads (plain column is ~80 MiB total).
        with qe.Session(rt, query_memory_limit=4 * 1024 * 1024) as tight:
            tight.register("td", tight.from_arrow(t_dict))
            for sql in queries:
                tight.sql(sql.replace("FROM t", "FROM td")).collect()
    finally:
        rt.close()
