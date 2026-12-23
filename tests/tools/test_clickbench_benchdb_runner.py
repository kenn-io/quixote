"""Tests for the three-phase BenchDB ClickBench runner."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import sys
import threading
import types

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.clickbench import benchdb_runner


def test_prepare_download_sends_explicit_user_agent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")
    from benchmarks.clickbench import prepare

    seen_ua: list[str] = []
    truncate_first = [True]

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

        def do_GET(self) -> None:  # noqa: N802
            ua = self.headers.get("User-Agent", "")
            seen_ua.append(ua)
            if "Python-urllib" in ua or not ua:
                self.send_response(403)
                self.end_headers()
                return
            payload = f"ok:{self.path}".encode()
            if truncate_first[0]:
                truncate_first[0] = False
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload) + 50))
                self.end_headers()
                self.wfile.write(payload)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        raw_dir = tmp_path / "raw"
        raw_dir.mkdir()
        # Pre-populate partitions 1..99 so only partition 0 hits the fake server.
        for i in range(1, 100):
            (raw_dir / f"hits_{i}.parquet").write_bytes(b"cached")
        monkeypatch.setattr(prepare, "PARTITIONED_URL", f"http://127.0.0.1:{server.server_port}/hits_{{i}}.parquet")

        # Truncated response (fewer bytes than Content-Length) must fail and leave no corrupt destination file.
        with pytest.raises(OSError, match="incomplete download"):
            prepare._download_raw_partitioned(raw_dir, workers=2)
        assert not (raw_dir / "hits_0.parquet").exists()

        # Retrying after the truncated response succeeds cleanly.
        files = prepare._download_raw_partitioned(raw_dir, workers=2)
        assert len(files) == 100
        assert (raw_dir / "hits_0.parquet").read_bytes() == b"ok:/hits_0.parquet"
        assert seen_ua == ["quixote-clickbench/1.0", "quixote-clickbench/1.0"]
    finally:
        server.shutdown()
        server.server_close()


def test_corpus_phase_and_sha256_verification_rejects_tampering_and_stray_files(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")

    corpus_dir = tmp_path / "corpus"
    benchdb_runner.main([
        "corpus",
        "--output", str(corpus_dir),
        "--synthetic-rows", "200",
        "--partitions", "2",
        "--threads", "2",
    ])
    manifest = json.loads((corpus_dir / "manifest.json").read_text(encoding="utf-8"))
    hits_glob = benchdb_runner._verify_clickbench_corpus(corpus_dir, manifest)
    assert hits_glob.endswith("tables/hits/*.parquet")

    # Tampering with a partition breaks SHA-256 verification.
    part0 = corpus_dir / "tables" / "hits" / "hits_00.parquet"
    orig_part = part0.read_bytes()
    part0.write_bytes(orig_part + b"tampered")
    with pytest.raises(ValueError, match="partition hits_00.parquet sha256 mismatch"):
        benchdb_runner._verify_clickbench_corpus(corpus_dir, manifest)
    part0.write_bytes(orig_part)

    # Extra unverified parquet file under tables/hits is rejected.
    stray = corpus_dir / "tables" / "hits" / "hits_99.parquet"
    stray.write_bytes(b"extra")
    with pytest.raises(ValueError, match="unexpected unverified parquet files"):
        benchdb_runner._verify_clickbench_corpus(corpus_dir, manifest)
    stray.unlink()

    # Unlisted symlink pointing to a listed partition is also rejected so the scan cannot double-read it.
    alias = corpus_dir / "tables" / "hits" / "hits_alias.parquet"
    alias.symlink_to(part0)
    with pytest.raises(ValueError, match="unexpected unverified parquet files"):
        benchdb_runner._verify_clickbench_corpus(corpus_dir, manifest)
    alias.unlink()

    # Tampering with a golden file breaks verification.
    q00 = corpus_dir / "golden" / "q00.parquet"
    orig_q00 = q00.read_bytes()
    q00.write_bytes(orig_q00 + b"tampered")
    with pytest.raises(ValueError, match="golden Q00 sha256 mismatch"):
        benchdb_runner._verify_clickbench_corpus(corpus_dir, manifest)
    q00.write_bytes(orig_q00)

    # Tampering with a tie-group reference file (Q24) breaks verification.
    ref_rel = manifest["queries"]["Q24"]["reference"]
    ref_file = corpus_dir / ref_rel
    orig_ref = ref_file.read_bytes()
    ref_file.write_bytes(orig_ref + b"tampered")
    with pytest.raises(ValueError, match="reference Q24 sha256 mismatch"):
        benchdb_runner._verify_clickbench_corpus(corpus_dir, manifest)
    ref_file.write_bytes(orig_ref)


def test_execute_sql_query_allows_completed_spill_and_rejects_leaks_and_non_parquet(tmp_path: Path) -> None:
    runtime_kwargs: list[dict] = []

    def _make_fake_qe(plan: str, stats: dict[str, int]):
        class _FakeQuery:
            def collect(self):
                return {"ok": True}

            def explain(self) -> str:
                return plan

        class _FakeSession:
            def __init__(self, runtime, *, query_memory_limit: str) -> None:
                pass

            def __enter__(self):
                return self

            def __exit__(self, *_exc) -> None:
                pass

            def register(self, name: str, path: str) -> None:
                assert name == "hits"

            def sql(self, text: str) -> _FakeQuery:
                return _FakeQuery()

        class _FakeRuntime:
            def __init__(self, **kwargs) -> None:
                runtime_kwargs.append(kwargs)

            def __enter__(self):
                return self

            def __exit__(self, *_exc) -> None:
                pass

            def stats(self) -> dict[str, int]:
                return stats

        return types.SimpleNamespace(Runtime=_FakeRuntime, Session=_FakeSession)

    fake_pa = types.SimpleNamespace(table=lambda result: result)

    # Completed transient spill (spilled_bytes == 0, total_spilled_bytes > 0) is allowed.
    qe_ok = _make_fake_qe(
        "parquet -> hits/*.parquet",
        {"spilled_bytes": 0, "total_spilled_bytes": 8192, "active_reserved_bytes": 0, "working_live_bytes": 0},
    )
    table, wall_s = benchdb_runner._execute_sql_query(
        qe_ok, fake_pa, "/corpus/tables/hits/*.parquet", "SELECT count(*) FROM hits",
        cpu_threads=4, io_threads=2, memory_limit="48 GiB", query_memory_limit="16 GiB",
        spill_dir=tmp_path, max_spill_bytes="64 GiB",
    )
    assert table == {"ok": True} and wall_s >= 0.0
    assert runtime_kwargs[-1]["spill_directory"] == tmp_path
    assert runtime_kwargs[-1]["max_spill_bytes"] == "64 GiB"

    # Live spill files after collect fail.
    qe_live_spill = _make_fake_qe(
        "parquet -> hits/*.parquet",
        {"spilled_bytes": 4096, "total_spilled_bytes": 4096, "active_reserved_bytes": 0, "working_live_bytes": 0},
    )
    with pytest.raises(RuntimeError, match="live spill files"):
        benchdb_runner._execute_sql_query(
            qe_live_spill, fake_pa, "/corpus/tables/hits/*.parquet", "SELECT count(*) FROM hits",
            cpu_threads=4, io_threads=2, memory_limit="48 GiB", query_memory_limit="16 GiB",
            spill_dir=tmp_path, max_spill_bytes="64 GiB",
        )

    # Non-Parquet plan fails anti-cheat check.
    qe_cheat = _make_fake_qe(
        "table -> memory",
        {"spilled_bytes": 0, "total_spilled_bytes": 0, "active_reserved_bytes": 0, "working_live_bytes": 0},
    )
    with pytest.raises(PermissionError, match="non-Parquet source"):
        benchdb_runner._execute_sql_query(
            qe_cheat, fake_pa, "/corpus/tables/hits/*.parquet", "SELECT 1",
            cpu_threads=4, io_threads=2, memory_limit="48 GiB", query_memory_limit="16 GiB",
            spill_dir=tmp_path, max_spill_bytes="64 GiB",
        )


def test_run_phase_writes_benchdb_records_with_verified_synthetic_corpus(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")
    qe = pytest.importorskip("quixote")
    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")

    corpus_dir = tmp_path / "corpus"
    results_dir = tmp_path / "results"
    scratch_dir = tmp_path / "scratch"
    benchdb_runner.main([
        "corpus",
        "--output", str(corpus_dir),
        "--synthetic-rows", "200",
        "--partitions", "2",
        "--threads", "2",
    ])
    events: list[str] = []

    class _CountingRuntime:
        def __init__(self, **kwargs) -> None:
            events.append("runtime_init")
            self._inner = qe.Runtime(**kwargs)

        def __enter__(self):
            events.append("runtime_enter")
            return self._inner.__enter__()

        def __exit__(self, *exc):
            events.append("runtime_exit")
            return self._inner.__exit__(*exc)

    class _CountingSession:
        def __init__(self, runtime, **kwargs) -> None:
            events.append("session_init")
            self._inner = qe.Session(runtime, **kwargs)

        def __enter__(self):
            self._session = self._inner.__enter__()
            return self

        def __exit__(self, *exc):
            return self._inner.__exit__(*exc)

        def register(self, name, source):
            events.append("session_register")
            return self._session.register(name, source)

        def sql(self, statement):
            return self._session.sql(statement)

    wrapped_qe = types.SimpleNamespace(Runtime=_CountingRuntime, Session=_CountingSession)
    monkeypatch.setattr(benchdb_runner, "_import_staged_quixote", lambda _path: wrapped_qe)
    benchdb_runner.main([
        "run",
        "--build-out", str(tmp_path / "build"),
        "--corpus-dir", str(corpus_dir),
        "--results-dir", str(results_dir),
        "--scratch-dir", str(scratch_dir),
        "--queries", "0,1,24",
        "--iterations", "2",
        "--threads", "2",
        "--io-threads", "2",
        "--memory-limit", "2 GiB",
        "--query-memory-limit", "1 GiB",
    ])
    assert events == ["runtime_init", "runtime_enter", "session_init", "session_register", "runtime_exit"]

    # Partial query runs omit clickbench-total so subset sums cannot masquerade as a full 43-query total.
    records = json.loads((results_dir / "clickbench.json").read_text(encoding="utf-8"))
    assert [r["tags"]["name"] for r in records] == [
        "clickbench-q00",
        "clickbench-q01",
        "clickbench-q24",
    ]
    for rec in records:
        assert rec["stats"]["unit"] == "s"
        assert rec["stats"]["iterations"] == 2
        assert len(rec["stats"]["data"]) == 2
        assert all(isinstance(v, float) and v > 0 for v in rec["stats"]["data"])

    # Full 43-query runs emit clickbench-q00..q42 plus clickbench-total equal to their per-iteration sum.
    events.clear()
    full_results_dir = tmp_path / "results-full"
    benchdb_runner.main([
        "run",
        "--build-out", str(tmp_path / "build"),
        "--corpus-dir", str(corpus_dir),
        "--results-dir", str(full_results_dir),
        "--scratch-dir", str(scratch_dir),
        "--iterations", "1",
        "--threads", "2",
        "--io-threads", "2",
        "--memory-limit", "2 GiB",
        "--query-memory-limit", "1 GiB",
    ])
    assert events == ["runtime_init", "runtime_enter", "session_init", "session_register", "runtime_exit"]
    full_records = json.loads((full_results_dir / "clickbench.json").read_text(encoding="utf-8"))
    assert [r["tags"]["name"] for r in full_records] == [
        *[f"clickbench-q{qid:02d}" for qid in range(43)],
        "clickbench-total",
    ]
    expected_total = sum(r["stats"]["data"][0] for r in full_records[:43])
    assert full_records[43]["stats"]["data"] == [pytest.approx(expected_total)]
