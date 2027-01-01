import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe


def _to_map(table):
    t = table.to_arrow()
    keys = t.column(0).to_pylist()
    vals = t.column(1).to_pylist()
    assert len(keys) == len(set(keys))
    return dict(zip(keys, vals))


def test_join_coded_text_duplicates_nulls_and_types():
    rt = qe.Runtime(cpu_threads=4)
    s = qe.Session(rt, query_memory_limit=32 << 20)

    # 265 zones with only 8 distinct borough names plus NULLs, in Utf8, LargeUtf8, Binary, LargeBinary.
    z = pa.table(
        {
            "id": pa.array(list(range(265)), type=pa.int32()),
            "name": pa.array(
                [None if i % 11 == 0 else f"borough_{i % 8}" for i in range(265)],
                type=pa.string(),
            ),
            "lname": pa.array(
                [None if i % 13 == 0 else f"large_{i % 6}" for i in range(265)],
                type=pa.large_string(),
            ),
            "bname": pa.array(
                [None if i % 7 == 0 else f"bin_{i % 5}".encode() for i in range(265)],
                type=pa.binary(),
            ),
            "lbname": pa.array(
                [None if i % 9 == 0 else f"lbin_{i % 4}".encode() for i in range(265)],
                type=pa.large_binary(),
            ),
        }
    )
    f = pa.table(
        {
            "k": pa.array([(i * 37) % 300 for i in range(6000)], type=pa.int32()),
            "v": pa.array([i % 23 for i in range(6000)], type=pa.int64()),
        }
    )
    s.register("z", z)
    s.register("f", f)

    for join_kw in ("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"):
        for col in ("name", "lname", "bname", "lbname"):
            got = _to_map(
                s.sql(f"SELECT z.{col}, sum(f.v) FROM f {join_kw} z ON f.k = z.id GROUP BY 1").collect()
            )
            # Non-trivial CASE expression disables coded text path as an independent oracle.
            ref = _to_map(
                s.sql(
                    f"SELECT CASE WHEN z.{col} IS NULL THEN NULL ELSE z.{col} END, sum(f.v) "
                    f"FROM f {join_kw} z ON f.k = z.id GROUP BY 1"
                ).collect()
            )
            assert got == ref, f"{join_kw} on {col}"

            got_cnt = s.sql(
                f"SELECT count(z.{col}) FROM f {join_kw} z ON f.k = z.id"
            ).collect().to_arrow().column(0).to_pylist()
            ref_cnt = s.sql(
                f"SELECT count(CASE WHEN z.{col} IS NULL THEN NULL ELSE z.{col} END) "
                f"FROM f {join_kw} z ON f.k = z.id"
            ).collect().to_arrow().column(0).to_pylist()
            assert got_cnt == ref_cnt, f"count {join_kw} on {col}"


def _two_dict_tables():
    n_build = 120
    build_dict = pa.array([f"zone_{i % 9}" for i in range(18)], type=pa.string())
    build_indices = pa.array(
        [None if i % 10 == 0 else i % 18 for i in range(n_build)], type=pa.int32()
    )
    build_tbl = pa.table(
        {
            "key_str": pa.array([f"k_{i}" for i in range(n_build)], type=pa.string()).dictionary_encode(),
            "id": pa.array(list(range(n_build)), type=pa.int32()),
            "grp": pa.DictionaryArray.from_arrays(build_indices, build_dict),
        }
    )
    n_probe = 8000
    probe_keys = pa.array([f"k_{i % (n_build + 20)}" for i in range(n_probe)], type=pa.string()).dictionary_encode()
    probe_tbl = pa.table(
        {
            "key_str": probe_keys,
            "k": pa.array([i % (n_build + 20) for i in range(n_probe)], type=pa.int32()),
            "v": pa.array([i % 13 for i in range(n_probe)], type=pa.int64()),
        }
    )
    return probe_tbl, build_tbl


def _check_two_dict_queries(s, p_src, b_src):
    for join_on in ("p.k = b.id", "p.key_str = b.key_str"):
        for join_kw in ("JOIN", "LEFT JOIN"):
            got = _to_map(
                s.sql(
                    f"SELECT b.grp, sum(p.v) FROM {p_src} p {join_kw} {b_src} b "
                    f"ON {join_on} GROUP BY 1"
                ).collect()
            )
            ref = _to_map(
                s.sql(
                    f"SELECT CASE WHEN b.grp IS NULL THEN NULL ELSE b.grp || '' END, sum(p.v) "
                    f"FROM {p_src} p {join_kw} {b_src} b ON {join_on} GROUP BY 1"
                ).collect()
            )
            assert got == ref

            got2 = s.sql(
                f"SELECT p.key_str, b.grp, sum(p.v) FROM {p_src} p {join_kw} {b_src} b "
                f"ON {join_on} GROUP BY 1, 2 ORDER BY 1 NULLS FIRST, 2 NULLS FIRST"
            ).collect().to_arrow().to_pydict()
            ref2 = s.sql(
                f"SELECT p.key_str, CASE WHEN b.grp IS NULL THEN NULL ELSE b.grp || '' END, sum(p.v) "
                f"FROM {p_src} p {join_kw} {b_src} b "
                f"ON {join_on} GROUP BY 1, 2 ORDER BY 1 NULLS FIRST, 2 NULLS FIRST"
            ).collect().to_arrow().to_pydict()
            assert list(got2.values()) == list(ref2.values())


def test_join_two_dictionaries_meet_arrow():
    rt = qe.Runtime(cpu_threads=4)
    s = qe.Session(rt, query_memory_limit=32 << 20)
    probe_tbl, build_tbl = _two_dict_tables()
    s.register("b_arr", build_tbl)
    s.register("p_arr", probe_tbl)
    _check_two_dict_queries(s, "p_arr", "b_arr")


def test_join_two_dictionaries_meet_parquet(tmp_path):
    rt = qe.Runtime(cpu_threads=4)
    s = qe.Session(rt, query_memory_limit=32 << 20)
    probe_tbl, build_tbl = _two_dict_tables()
    build_pq = tmp_path / "build.parquet"
    probe_pq = tmp_path / "probe.parquet"
    # Write plain string columns with use_dictionary=True so Parquet stores RLE_DICTIONARY pages.
    pq.write_table(
        pa.table(
            {
                "key_str": build_tbl["key_str"].cast(pa.string()),
                "id": build_tbl["id"],
                "grp": build_tbl["grp"].cast(pa.string()),
            }
        ),
        build_pq,
        use_dictionary=True,
    )
    pq.write_table(
        pa.table(
            {
                "key_str": probe_tbl["key_str"].cast(pa.string()),
                "k": probe_tbl["k"],
                "v": probe_tbl["v"],
            }
        ),
        probe_pq,
        use_dictionary=True,
    )
    assert "RLE_DICTIONARY" in pq.read_metadata(build_pq).row_group(0).column(2).encodings
    assert "RLE_DICTIONARY" in pq.read_metadata(probe_pq).row_group(0).column(0).encodings
    s.register("b_arr", build_tbl)
    s.register("p_arr", probe_tbl)
    b_pq_sql = f"read_parquet('{build_pq.as_posix()}')"
    p_pq_sql = f"read_parquet('{probe_pq.as_posix()}')"
    for p_src, b_src in ((p_pq_sql, b_pq_sql), ("p_arr", b_pq_sql), (p_pq_sql, "b_arr")):
        _check_two_dict_queries(s, p_src, b_src)


def test_join_small_probe_large_build_and_unsafe_consumers():
    rt = qe.Runtime(cpu_threads=4)
    s = qe.Session(rt, query_memory_limit=32 << 20)

    s.execute(
        "CREATE TABLE z60k AS "
        "SELECT range::INTEGER AS id, "
        "  CASE WHEN range % 19 = 0 THEN NULL ELSE 'val_' || (range % 500) END AS name "
        "FROM range(60000)"
    )
    s.execute("CREATE TABLE f1k AS SELECT (range * 73 % 65000)::INTEGER AS k, range AS v FROM range(1000)")

    got = _to_map(s.sql("SELECT z.name, sum(f.v) FROM f1k f LEFT JOIN z60k z ON f.k = z.id GROUP BY 1").collect())
    ref = _to_map(
        s.sql(
            "SELECT CASE WHEN z.name IS NULL THEN NULL ELSE z.name || '' END, sum(f.v) "
            "FROM f1k f LEFT JOIN z60k z ON f.k = z.id GROUP BY 1"
        ).collect()
    )
    assert got == ref

    # Unsafe / non-aggregate consumers: min/max, lower(), count(distinct), ORDER BY, self-join on text.
    mm = s.sql("SELECT min(z.name), max(z.name), count(DISTINCT z.name) FROM f1k f JOIN z60k z ON f.k = z.id").collect().to_arrow()
    mm_ref = s.sql(
        "SELECT min(z.name || ''), max(z.name || ''), count(DISTINCT z.name || '') FROM f1k f JOIN z60k z ON f.k = z.id"
    ).collect().to_arrow()
    assert list(mm.to_pydict().values()) == list(mm_ref.to_pydict().values())

    lowered = _to_map(s.sql("SELECT lower(z.name), sum(f.v) FROM f1k f LEFT JOIN z60k z ON f.k = z.id GROUP BY 1").collect())
    lowered_ref = _to_map(
        s.sql(
            "SELECT lower(CASE WHEN z.name IS NULL THEN NULL ELSE z.name || '' END), sum(f.v) "
            "FROM f1k f LEFT JOIN z60k z ON f.k = z.id GROUP BY 1"
        ).collect()
    )
    assert lowered == lowered_ref


def test_join_coded_text_spill(tmp_path):
    rt = qe.Runtime(
        cpu_threads=2,
        io_threads=2,
        memory_limit=64 << 20,
        spill_directory=str(tmp_path),
        max_spill_bytes=256 << 20,
    )
    s = qe.Session(rt, query_memory_limit=32 << 20)

    s.execute(
        "CREATE TABLE b AS "
        "SELECT range::INTEGER AS id, "
        "  CASE WHEN range % 7 = 0 THEN NULL ELSE 'cat_' || (range % 9) || '_' || repeat('a', 120) END AS name "
        "FROM range(30000)"
    )
    s.execute(
        "CREATE TABLE p AS "
        "SELECT (range * 17 % 35000)::INTEGER AS k, (range % 11)::BIGINT AS v "
        "FROM range(40000)"
    )
    sql = "SELECT b.name, sum(p.v) FROM p LEFT JOIN b ON p.k = b.id GROUP BY 1"
    expected = _to_map(s.sql(sql).collect())
    st = s.sql(sql).stream(memory_limit=512 * 1024, profile=True)
    got_tbl = pa.Table.from_batches([pa.record_batch(b) for b in st])
    got = dict(zip(got_tbl.column(0).to_pylist(), got_tbl.column(1).to_pylist()))
    assert got == expected
    assert any(op["spill_bytes_written"] > 0 for op in st.profile.operators if op["name"] == "HashJoin")
