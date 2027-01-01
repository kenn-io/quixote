# SPDX-License-Identifier: MIT
"""Direct canonical dictionary-code grouping on in-memory Arrow tables."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def _rows_dict(table: pa.Table):
    keys = table.column(0).to_pylist()
    assert len(keys) == len(set(keys)), "duplicate group keys in output"
    counts = table.column(1).to_pylist()
    if table.num_columns == 3:
        sums = table.column(2).to_pylist()
        return {k: (c, s) for k, c, s in zip(keys, counts, sums)}
    return dict(zip(keys, counts))


def _has_phase(result, name: str) -> bool:
    prof = result.profile
    return prof is not None and any(s["name"] == name for s in prof.spans)


def test_unified_table_large_dictionary_grouping_and_distinct():
    # Exceeds the 65,536-entry production threshold with shared chunks.
    n_dict = 70_000
    dict_vals = pa.array([""] + [f"val_{i}" for i in range(1, n_dict)], type=pa.string())
    chunks_k = []
    chunks_v = []
    expected = {}
    for c in range(4):
        idx = [(c * 40_000 + r) % n_dict for r in range(40_000)]
        vals = [1 + (r % 5) for r in range(40_000)]
        chunks_k.append(pa.DictionaryArray.from_arrays(pa.array(idx, type=pa.int32()), dict_vals))
        chunks_v.append(pa.array(vals, type=pa.int64()))
        for code, v in zip(idx, vals):
            k = "" if code == 0 else f"val_{code}"
            prev = expected.get(k)
            expected[k] = (1, v) if prev is None else (prev[0] + 1, prev[1] + v)

    table = pa.table({"k": pa.chunked_array(chunks_k), "v": pa.chunked_array(chunks_v)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        res = session.sql("SELECT k, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY k", tables={"t": table}).collect(profile=True)
        assert _has_phase(res, "GroupBy.DictCanon")
        assert _rows_dict(res.to_arrow()) == expected

        nonempty = session.sql(
            "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM t WHERE k <> '' GROUP BY k", tables={"t": table}
        ).collect(profile=True)
        assert _has_phase(nonempty, "GroupBy.DictCanon")
        assert _rows_dict(nonempty.to_arrow()) == {k: v for k, v in expected.items() if k != ""}

        cd = session.sql("SELECT COUNT(DISTINCT k) FROM t", tables={"t": table}).to_arrow()
        assert cd.column(0).to_pylist() == [n_dict]

        # Always-false and always-true filters.
        empty = session.sql("SELECT k, COUNT(*) FROM t WHERE 1 = 0 GROUP BY k", tables={"t": table}).to_arrow()
        assert empty.num_rows == 0
        always = session.sql("SELECT k, COUNT(*) AS n, SUM(v) AS s FROM t WHERE 1 = 1 GROUP BY k", tables={"t": table}).to_arrow()
        assert _rows_dict(always) == expected
    assert runtime.stats()["working_live_bytes"] == 0


def test_duplicate_dictionary_and_nulls():
    n_dict = 66_000
    dict_vals = pa.array([None if i == 1 else f"d_{i % 1000}" for i in range(n_dict)], type=pa.string())
    chunks_k = []
    chunks_v = []
    expected = {}
    for c in range(2):
        idx = [None if r % 19 == 0 else (c * 50_000 + r) % n_dict for r in range(50_000)]
        vals = [1] * 50_000
        chunks_k.append(pa.DictionaryArray.from_arrays(pa.array(idx, type=pa.int32()), dict_vals))
        chunks_v.append(pa.array(vals, type=pa.int64()))
        for code in idx:
            k = None if (code is None or code == 1) else f"d_{code % 1000}"
            expected[k] = expected.get(k, 0) + 1

    table = pa.table({"k": pa.chunked_array(chunks_k), "v": pa.chunked_array(chunks_v)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        res = session.sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k", tables={"t": table}).collect(profile=True)
        assert _has_phase(res, "GroupBy.DictCanon")
        assert _rows_dict(res.to_arrow()) == expected
    assert runtime.stats()["working_live_bytes"] == 0


def test_multi_dictionary_and_oversized_dictionary_tables():
    n_dict = 66_000
    d1 = pa.array([f"k_{i}" for i in range(n_dict)], type=pa.string())
    d2 = pa.array([f"k_{n_dict - 1 - i}" for i in range(n_dict)], type=pa.string())
    idx = pa.array([i % 500 for i in range(40_000)], type=pa.int32())
    t_multi = pa.table({
        "k": pa.chunked_array([
            pa.DictionaryArray.from_arrays(idx, d1),
            pa.DictionaryArray.from_arrays(idx, d2),
        ])
    })

    big_dict = pa.array([f"u_{i}" for i in range(70_000)], type=pa.string())
    small_idx = pa.array([i % 10 for i in range(200)], type=pa.int32())
    t_small = pa.table({"k": pa.DictionaryArray.from_arrays(small_idx, big_dict)})

    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        res_multi = session.sql("SELECT k, COUNT(*) FROM t GROUP BY k", tables={"t": t_multi}).collect(profile=True)
        assert not _has_phase(res_multi, "GroupBy.DictCanon")
        got_multi = _rows_dict(res_multi.to_arrow())
        assert len(got_multi) == 1000
        assert sum(got_multi.values()) == 80_000

        res_small = session.sql("SELECT k, COUNT(*) FROM t GROUP BY k", tables={"t": t_small}).collect(profile=True)
        assert not _has_phase(res_small, "GroupBy.DictCanon")
        assert _rows_dict(res_small.to_arrow()) == {f"u_{i}": 20 for i in range(10)}
    assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize(
    ("index_type", "n_cats", "n_rows", "expect_canon"),
    [
        (pa.int8(), 100, 1_000, False),
        (pa.int16(), 1_000, 4_000, False),
        (pa.int32(), 70_000, 140_000, True),
    ],
)
def test_shared_dictionary_index_widths(index_type, n_cats, n_rows, expect_canon):
    dict_vals = pa.array([f"cat_{i}" for i in range(n_cats)], type=pa.string())
    chunks_k = []
    chunks_v = []
    expected = {}
    half = n_rows // 2
    for chunk_idx in range(2):
        base = chunk_idx * half
        codes = [None if (base + r) % 29 == 0 else ((base + r) * 37) % n_cats for r in range(half)]
        vals = [1 + ((base + r) % 3) for r in range(half)]
        chunks_k.append(pa.DictionaryArray.from_arrays(pa.array(codes, type=index_type), dict_vals))
        chunks_v.append(pa.array(vals, type=pa.int64()))
        for code, v in zip(codes, vals):
            key = None if code is None else f"cat_{code}"
            prev = expected.get(key)
            expected[key] = (1, v) if prev is None else (prev[0] + 1, prev[1] + v)

    table = pa.table({"k": pa.chunked_array(chunks_k), "v": pa.chunked_array(chunks_v)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        res = session.sql(
            "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY k", tables={"t": table}
        ).collect(profile=True)
        assert _has_phase(res, "GroupBy.DictCanon") is expect_canon
        assert _rows_dict(res.to_arrow()) == expected
    assert runtime.stats()["working_live_bytes"] == 0
