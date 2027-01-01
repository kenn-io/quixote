import pyarrow as pa
import pytest

import quixote as qe


def test_pass_through_left_with_empty_batches_and_nested():
    # Explicit 0-row Arrow batches mixed with non-empty batches must pass through cleanly
    # for single-row keyless joins, unique-key INNER joins, and unique-key LEFT/FULL joins.
    schema = pa.schema([
        ("id", pa.int64()),
        ("k", pa.int32()),
        ("txt", pa.string()),
        ("lst", pa.list_(pa.int64())),
    ])
    empty_rb = pa.record_batch([
        pa.array([], type=pa.int64()),
        pa.array([], type=pa.int32()),
        pa.array([], type=pa.string()),
        pa.array([], type=pa.list_(pa.int64())),
    ], schema=schema)
    b1 = pa.record_batch([
        pa.array(list(range(2500)), type=pa.int64()),
        pa.array([i % 10 for i in range(2500)], type=pa.int32()),
        pa.array([f"row_{i}_" + ("x" * (i % 13)) for i in range(2500)], type=pa.string()),
        pa.array([[i, i + 1] for i in range(2500)], type=pa.list_(pa.int64())),
    ], schema=schema)
    b2 = pa.record_batch([
        pa.array(list(range(2500, 5000)), type=pa.int64()),
        pa.array([i % 10 for i in range(2500, 5000)], type=pa.int32()),
        pa.array([f"row_{i}_" + ("y" * (i % 11)) for i in range(2500, 5000)], type=pa.string()),
        pa.array([[i] for i in range(2500, 5000)], type=pa.list_(pa.int64())),
    ], schema=schema)
    left_tbl = pa.Table.from_batches([empty_rb, b1, empty_rb, b2, empty_rb], schema=schema)
    dim_tbl = pa.table({
        "k": pa.array(list(range(10)), type=pa.int32()),
        "dval": pa.array([i * 100 for i in range(10)], type=pa.int64()),
        "dtxt": pa.array([f"d_{i}" for i in range(10)], type=pa.string()),
    })

    for threads in (1, 4):
        with qe.Runtime(cpu_threads=threads) as rt, qe.Session(rt) as sess:
            sess.register("l", sess.from_arrow(left_tbl))
            sess.register("d", sess.from_arrow(dim_tbl))

            r1 = sess.sql("SELECT COUNT(*) AS n, SUM(id) AS s, MIN(v) AS v FROM l, (SELECT 77 AS v) q").collect().to_arrow().to_pylist()
            assert r1 == [{"n": 5000, "s": 5000 * 4999 // 2, "v": 77}]

            r2 = sess.sql("SELECT COUNT(*) AS n, SUM(l.id) AS s, SUM(d.dval) AS ds FROM l JOIN d ON l.k = d.k").collect().to_arrow().to_pylist()
            assert r2 == [{"n": 5000, "s": 5000 * 4999 // 2, "ds": 500 * 4500}]

            r3 = sess.sql(
                "SELECT COUNT(*) AS n, COUNT(d.dtxt) AS m, SUM(l.id) AS s FROM l LEFT JOIN (SELECT * FROM d WHERE k < 5) d ON l.k = d.k"
            ).collect().to_arrow().to_pylist()
            assert r3 == [{"n": 5000, "m": 2500, "s": 5000 * 4999 // 2}]


def test_pass_through_left_skips_dictionary_left_outputs():
    # Joining on a dictionary-encoded text key keeps that column coded out of ArrowScan.
    # Projecting it into the join output must materialize plain strings (HasDictLeftOutput guard),
    # rather than handing coded columns through to MakeSinkBatch / RequireCanonicalBatch.
    n = 12_000
    dvals = pa.array([f"cat_{i}" for i in range(50)], type=pa.string())
    left_dict = pa.table({
        "id": pa.array(list(range(n)), type=pa.int64()),
        "cat": pa.DictionaryArray.from_arrays(pa.array([i % 50 for i in range(n)], type=pa.int32()), dvals),
    })
    left_flat = left_dict.set_column(1, "cat", left_dict["cat"].cast(pa.string()))
    dim = pa.table({
        "cat": pa.array([f"cat_{i}" for i in range(50)], type=pa.string()),
        "w": pa.array([i * 3 for i in range(50)], type=pa.int64()),
    })

    with qe.Runtime(cpu_threads=4) as rt, qe.Session(rt) as sess:
        sess.register("ld", sess.from_arrow(left_dict))
        sess.register("lf", sess.from_arrow(left_flat))
        sess.register("d", sess.from_arrow(dim))
        for sql in [
            "SELECT l.id, l.cat, d.w FROM {L} l JOIN d ON l.cat = d.cat ORDER BY l.id LIMIT 20",
            "SELECT l.id, l.cat, d.w FROM {L} l LEFT JOIN (SELECT * FROM d WHERE w < 75) d ON l.cat = d.cat ORDER BY l.id LIMIT 20",
        ]:
            got = sess.sql(sql.format(L="ld")).collect().to_arrow()
            exp = sess.sql(sql.format(L="lf")).collect().to_arrow()
            assert got.equals(exp), sql
            assert got.schema.types == [pa.int64(), pa.string(), pa.int64()]


def test_pass_through_left_fallback_when_right_strings_exceed_share():
    # A hot key on the build side with a very long string can exceed `share_` for a whole 16,384-row
    # batch even when the average build row is short; ExpandWholeBatch must fall back cleanly to
    # pair slicing and still return exact results under a tight query memory limit.
    n = 16_384
    left = pa.table({
        "id": pa.array(list(range(n)), type=pa.int64()),
        "k": pa.array([0] * n, type=pa.int32()),  # every row hits the 4 KiB string
    })
    # Average build string is tiny (~20 B across 1,000 keys), but key 0 has a 4,096 B string
    # so 16,384 * 4 KiB = 64 MiB exceeds a 4 MiB limit and triggers GatherLeftPassThrough fallback.
    dim = pa.table({
        "k": pa.array(list(range(1000)), type=pa.int32()),
        "big": pa.array(["Z" * 4096] + [f"tiny_{i}" for i in range(1, 1000)], type=pa.string()),
    })
    one_row_big = pa.table({"big": pa.array(["Q" * 4096], type=pa.string())})

    with qe.Runtime(cpu_threads=4, memory_limit=128 << 20) as rt:
        with qe.Session(rt, query_memory_limit=4 << 20) as sess:
            sess.register("l", sess.from_arrow(left))
            sess.register("d", sess.from_arrow(dim))
            sess.register("one", sess.from_arrow(one_row_big))
            for sql, exp_len in [
                ("SELECT COUNT(*) AS n, SUM(OCTET_LENGTH(d.big)) AS sb FROM l JOIN d ON l.k = d.k", n * 4096),
                ("SELECT COUNT(*) AS n, SUM(OCTET_LENGTH(d.big)) AS sb FROM l LEFT JOIN d ON l.k = d.k", n * 4096),
                ("SELECT COUNT(*) AS n, SUM(OCTET_LENGTH(one.big)) AS sb FROM l, one", n * 4096),
            ]:
                got = sess.sql(sql).collect().to_arrow().to_pylist()
                assert got == [{"n": n, "sb": exp_len}], sql


def test_pass_through_left_long_text_bounded_memory():
    # A 2,000-byte plain left text column must not blow up working memory on single-row,
    # unique-key INNER, or unique-key LEFT joins under tight limits across 1 and 4 threads.
    n = 40_000  # ~80 MiB of plain strings
    left = pa.table({
        "id": pa.array(list(range(n)), type=pa.int64()),
        "k": pa.array([i % 50 for i in range(n)], type=pa.int32()),
        "note": pa.array([f"n{i:06d}_" + ("p" * 2000) for i in range(n)], type=pa.string()),
    })
    dim = pa.table({
        "k": pa.array(list(range(50)), type=pa.int32()),
        "w": pa.array([i * 7 for i in range(50)], type=pa.int64()),
    })
    exp_max_note = f"n{n - 1:06d}_" + ("p" * 2000)

    for threads in (1, 4):
        with qe.Runtime(cpu_threads=threads, memory_limit=256 << 20) as rt:
            with qe.Session(rt, query_memory_limit=4 << 20) as sess:
                sess.register("l", sess.from_arrow(left))
                sess.register("d", sess.from_arrow(dim))
                for sql in [
                    "SELECT MAX(note) AS mn, COUNT(*) AS n FROM l, (SELECT 10 AS v) s WHERE id >= s.v",
                    "SELECT MAX(l.note) AS mn, COUNT(*) AS n FROM l JOIN d ON l.k = d.k",
                    "SELECT MAX(l.note) AS mn, COUNT(*) AS n FROM l LEFT JOIN (SELECT * FROM d WHERE k < 25) d ON l.k = d.k",
                ]:
                    res = sess.sql(sql).collect(profile=True)
                    row = res.to_arrow().to_pylist()[0]
                    assert row["mn"] == exp_max_note
                    assert row["n"] == (n - 10 if "id >= s.v" in sql else n)
                    assert res.profile.peak_working_bytes < 4 << 20


def test_pass_through_single_row_nested_tight_limits():
    # A 32,768-row batch crossed with a single-row nested build side must succeed at tight
    # limits (1 MiB for empty list [], 2 MiB for [1], plus multi-element list fallback) on 1 thread.
    n = 32_768
    left = pa.Table.from_batches([pa.record_batch({"i": pa.array(range(n), type=pa.int64())})])
    cases = [
        (pa.array([[]], type=pa.list_(pa.int64())), 1 << 20, []),
        (pa.array([[1]], type=pa.list_(pa.int64())), 2 << 20, [1]),
        (pa.array([[1, 2, 3]], type=pa.list_(pa.int64())), 2 << 20, [1, 2, 3]),
        (pa.array([{"x": 7, "s": "ok"}], type=pa.struct([("x", pa.int64()), ("s", pa.string())])), 2 << 20, {"x": 7, "s": "ok"}),
    ]
    for q_arr, limit, expected in cases:
        right = pa.table({"q": q_arr})
        with qe.Runtime(cpu_threads=1, memory_limit=64 << 20) as rt:
            with qe.Session(rt, query_memory_limit=limit) as sess:
                sess.register("a", sess.from_arrow(left))
                sess.register("b", sess.from_arrow(right))
                with sess.sql("SELECT a.i, b.q FROM a CROSS JOIN b").stream(memory_limit=limit) as stream:
                    rows = 0
                    for batch in stream:
                        arr = batch.to_arrow()
                        rows += arr.num_rows
                        assert arr["q"][0].as_py() == expected
                        assert arr["q"][-1].as_py() == expected
                    assert rows == n
