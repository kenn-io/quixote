"""Check both SQL benchmarks on small, independently verified file inputs."""
import hashlib
import json
import os
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytest.importorskip("vortex")
pytestmark = pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_VORTEX"), reason="requires Vortex")


def _write(root, filename, table):
    path = root / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return {"file": filename, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "rows": len(table)}


def test_string_queries_match_parquet(tmp_path):
    import quixote as qe
    import vortex as vx
    from benchmarks.clickbench.spec import query_sql
    from benchmarks.tpch.harness import load_tpch_sql_queries

    tables = {
        "hits": pa.table({
            "URL": ["google", "a.google.com/long", "google/path", None, "", "other", "long/path/to/google"],
            "Title": ["Google", "Google", "Google", "Google", "Google", None, "Google"],
            "SearchPhrase": ["a", "a", "a", "b", "", "b", "b"],
            "CounterID": [1, 1, 1, 2, 2, 2, 2], "UserID": [1, 2, 1, 3, 4, 5, 6],
            "EventTime": [5, 4, 3, 2, 1, 6, 7],
        }),
        "customer": pa.table({"c_custkey": [1, 2, 3]}),
        "orders": pa.table({
            "o_orderkey": [1, 2, 3, 4], "o_custkey": [1, 1, 2, 2],
            "o_comment": ["special requests", "requests then special", None, "specialrequests"],
        }),
    }
    queries = [query_sql(n) for n in (20, 21, 22, 23)]
    # Lower Q27's group threshold so the small fixture produces output.
    queries.extend([query_sql(27).replace("100000", "1"), load_tpch_sql_queries()[13]])
    with qe.Runtime(cpu_threads=2, io_threads=1, memory_limit="256 MiB") as runtime:
        with qe.Session(runtime) as parquet, qe.Session(runtime) as vortex:
            for name, table in tables.items():
                source, target = tmp_path / f"{name}.parquet", tmp_path / f"{name}.vortex"
                pq.write_table(table, source)
                vx.io.write(vx.array(table), str(target))
                parquet.register(name, source)
                vortex.register(name, target)
            for sql in queries:
                expected = pa.table(parquet.sql(sql).collect())
                assert expected.num_rows and pa.table(vortex.sql(sql).collect()).equals(expected), sql


def test_clickbench_uses_all_converted_partitions_and_rejects_changes(tmp_path):
    from benchmarks import prepare_vortex
    from benchmarks.clickbench.bench_quixote import run_benchmark

    parts = [_write(tmp_path, f"tables/hits/hits_{i}.parquet", pa.table({"WatchID": list(range(i))}))
             for i in (1, 2)]
    golden = _write(tmp_path, "golden/q00.parquet", pa.table({"count_star()": [3]}))
    manifest = {"tables": {"hits": {"files": parts}}, "queries": {"Q00": golden},
                "dataset": "tiny", "partitions": 2, "rows": 3}
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    prepare_vortex.convert(tmp_path)
    extra = tmp_path / "tables/hits/unlisted.parquet"
    extra.write_bytes((tmp_path / parts[0]["file"]).read_bytes())
    with pytest.raises(ValueError, match="Parquet files differ"):
        prepare_vortex.verify(tmp_path, check_parquet=True)
    extra.unlink()
    # A directory containing a Parquet file would select the wrong reader.
    (tmp_path / "vortex/hits/stray.parquet").write_bytes(b"not a Vortex file")
    # Vortex must work independently of the original Parquet files.
    (tmp_path / "tables").rename(tmp_path / "original")
    result = run_benchmark(tmp_path, query_ids=[0], threads=2, runs=1, file_format="vortex")
    assert result["engine"] == "quixote-sql-vortex"
    assert result["summary"]["passed"] == 1
    (tmp_path / "vortex/hits/hits_1.vortex").write_bytes(b"damaged")
    with pytest.raises(ValueError, match="hits_1"):
        prepare_vortex.verify(tmp_path)


def test_clickbench_supports_single_file_vortex_layout(tmp_path):
    from benchmarks import prepare_vortex
    from benchmarks.clickbench.bench_quixote import run_benchmark

    single = _write(tmp_path, "tables/hits.parquet", pa.table({"WatchID": [1, 2, 3]}))
    golden = _write(tmp_path, "golden/q00.parquet", pa.table({"count_star()": [3]}))
    manifest = {"tables": {"hits": {"files": [single]}}, "queries": {"Q00": golden},
                "dataset": "tiny", "partitions": 1, "rows": 3}
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    prepare_vortex.convert(tmp_path)
    assert (tmp_path / "vortex/hits.vortex").is_file()
    (tmp_path / "tables").rename(tmp_path / "original")
    result = run_benchmark(tmp_path, query_ids=[0], threads=2, runs=1, file_format="vortex")
    assert result["engine"] == "quixote-sql-vortex"
    assert result["summary"]["passed"] == 1


def test_tpch_uses_converted_table_and_checks_its_source(tmp_path):
    from decimal import Decimal
    from benchmarks import prepare_vortex
    from benchmarks.tpch.eval import run_eval

    source = pq.read_table(Path(__file__).parents[1] / "fixtures/tpch_q6.parquet")
    lineitem = _write(tmp_path, "tables/lineitem.parquet", source)
    revenue = pa.table({"revenue": pa.array([Decimal("19.0000")], pa.decimal128(38, 4))})
    golden = _write(tmp_path, "golden/q06.parquet", revenue)
    manifest = {"scale": "tiny", "tables": {"lineitem": lineitem}, "queries": {"Q06": golden}}
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    prepare_vortex.convert(tmp_path)
    with pytest.raises(ValueError, match="SQL"):
        run_eval(tmp_path, file_format="vortex", query_ids=[6])
    # With the source file offline, a fallback to the Parquet reader would fail.
    (tmp_path / lineitem["file"]).unlink()
    report = run_eval(tmp_path, frontend="sql", file_format="vortex", query_ids=[6], threads=2,
                      skip_hash_check=True)
    assert report["queries"][0]["status"] == "pass", report["queries"]
    lineitem["sha256"] = "0" * 64
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="different Parquet"):
        prepare_vortex.verify(tmp_path)
