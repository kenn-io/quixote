"""Tests for the three-phase BenchDB TPC-H runner."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import sys
import types

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch import benchdb_runner
from benchmarks.tpch.audited import make_audited_context


def test_parse_scale_specs_and_cpu_list() -> None:
    assert benchdb_runner._parse_scale_specs("sf1:1,sf10:10,sf100:100") == [
        ("sf1", "1"),
        ("sf10", "10"),
        ("sf100", "100"),
    ]
    assert benchdb_runner._parse_scale_specs("sf1:0.01,sf10:0.01") == [
        ("sf1", "0.01"),
        ("sf10", "0.01"),
    ]
    with pytest.raises(ValueError, match="duplicate"):
        benchdb_runner._parse_scale_specs("sf1:1,sf1:10")
    with pytest.raises(ValueError, match="positive"):
        benchdb_runner._parse_scale_specs("sf1:0")

    assert benchdb_runner._parse_cpu_list("0-3,8,10-11") == [0, 1, 2, 3, 8, 10, 11]
    with pytest.raises(ValueError, match="invalid CPU range"):
        benchdb_runner._parse_cpu_list("4-2")


def test_corpus_phase_generates_deterministic_parquet_and_goldens_and_verifies_digests(
    tmp_path: Path,
) -> None:
    first = tmp_path / "corpus-1"
    second = tmp_path / "corpus-2"
    benchdb_runner.main(["corpus", "--output", str(first), "--scales", "sf1:0.01"])
    benchdb_runner.main(["corpus", "--output", str(second), "--scales", "sf1:0.01"])

    slot_dir = first / "sf1"
    d1 = json.loads((slot_dir / "dataset.json").read_text(encoding="utf-8"))
    d2 = json.loads((second / "sf1" / "dataset.json").read_text(encoding="utf-8"))
    assert d1["scale"] == "0.01"
    assert set(d1["tables"]) == set(benchdb_runner.TPCH_TABLES)
    assert len(d1["queries"]) == 22
    assert d1 == d2

    benchdb_runner._verify_scale_corpus(slot_dir, d1)

    # Altering a table file breaks SHA-256 verification before warmup.
    nation_path = slot_dir / "tables" / "nation.parquet"
    original_nation = nation_path.read_bytes()
    nation_path.write_bytes(original_nation + b"tampered")
    with pytest.raises(ValueError, match="table nation sha256 mismatch"):
        benchdb_runner._verify_scale_corpus(slot_dir, d1)
    nation_path.write_bytes(original_nation)

    # Altering a golden output file also breaks SHA-256 verification.
    q01_path = slot_dir / "golden" / "q01.parquet"
    q01_path.write_bytes(q01_path.read_bytes() + b"tampered")
    with pytest.raises(ValueError, match="golden Q01 sha256 mismatch"):
        benchdb_runner._verify_scale_corpus(slot_dir, d1)


def test_import_staged_quixote_bypasses_editable_finder_and_cached_modules(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    staged_python = tmp_path / "staged" / "python"
    staged_pkg = staged_python / "quixote"
    staged_pkg.mkdir(parents=True)
    (staged_pkg / "__init__.py").write_text("MARKER = 'staged'\n", encoding="utf-8")
    (staged_pkg / "_native.py").write_text("NATIVE_MARKER = 'staged-native'\n", encoding="utf-8")

    host_pkg = tmp_path / "host-editable" / "quixote"
    host_pkg.mkdir(parents=True)
    (host_pkg / "__init__.py").write_text("MARKER = 'host'\n", encoding="utf-8")
    (host_pkg / "_native.py").write_text("NATIVE_MARKER = 'host-native'\n", encoding="utf-8")

    class _EditableFinder:
        def find_spec(self, fullname, path, target=None):
            if fullname == "quixote":
                return importlib.util.spec_from_file_location(
                    fullname,
                    host_pkg / "__init__.py",
                    submodule_search_locations=[str(host_pkg)],
                )
            if fullname == "quixote._native":
                return importlib.util.spec_from_file_location(fullname, host_pkg / "_native.py")
            return None

    stale = types.ModuleType("quixote")
    stale.__file__ = str(host_pkg / "__init__.py")
    saved_quixote_modules = {
        name: mod
        for name, mod in sys.modules.items()
        if name == "quixote" or name.startswith("quixote.")
    }
    monkeypatch.setattr(sys, "meta_path", [_EditableFinder(), *sys.meta_path])
    monkeypatch.setattr(sys, "path", list(sys.path))
    sys.modules["quixote"] = stale
    try:
        loaded = benchdb_runner._import_staged_quixote(staged_python)
        assert loaded.MARKER == "staged"
        assert Path(loaded.__file__).resolve().is_relative_to(staged_pkg.resolve())
        assert Path(sys.modules["quixote._native"].__file__).resolve().is_relative_to(
            staged_pkg.resolve()
        )
    finally:
        for name in [n for n in sys.modules if n == "quixote" or n.startswith("quixote.")]:
            del sys.modules[name]
        sys.modules.update(saved_quixote_modules)


def test_audited_context_rejects_unverified_scans_and_from_arrow(tmp_path: Path) -> None:
    allowed_file = tmp_path / "lineitem.parquet"
    allowed_file.write_bytes(b"")
    forbidden_file = tmp_path / "other.parquet"
    forbidden_file.write_bytes(b"")

    class _FakeQuery:
        def __init__(self, plan: str) -> None:
            self._plan = plan

        def explain(self) -> str:
            return self._plan

    class _FakeSession:
        def scan_parquet(self, path, *, columns=None):
            return _FakeQuery(f"parquet -> {path}")

    audited, resolve = make_audited_context(_FakeSession(), {allowed_file.resolve()})
    with pytest.raises(PermissionError, match="from_arrow"):
        audited.from_arrow(None)
    with pytest.raises(PermissionError, match="disallowed scan path"):
        audited.scan_parquet(forbidden_file)

    handle = audited.scan_parquet(allowed_file)
    assert resolve(handle).explain().startswith("parquet ->")


def test_execute_query_disables_spilling_and_rejects_transient_spill(tmp_path: Path) -> None:
    table_file = tmp_path / "lineitem.parquet"
    table_file.write_bytes(b"")
    runtime_kwargs: list[dict] = []

    class _FakeQuery:
        def explain(self) -> str:
            return f"parquet -> {table_file}"

        def collect(self):
            return {"ok": True}

    class _FakeSession:
        def __init__(self, runtime, *, query_memory_limit: str) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_exc) -> None:
            pass

        def scan_parquet(self, path, *, columns=None):
            return _FakeQuery()

    class _FakeRuntime:
        def __init__(self, **kwargs) -> None:
            runtime_kwargs.append(kwargs)

        def __enter__(self):
            return self

        def __exit__(self, *_exc) -> None:
            pass

        def stats(self) -> dict[str, int]:
            return {
                "spilled_bytes": 0,
                "total_spilled_bytes": 4096,
                "active_reserved_bytes": 0,
                "working_live_bytes": 0,
            }

    fake_qe = types.SimpleNamespace(Runtime=_FakeRuntime, Session=_FakeSession)
    fake_pa = types.SimpleNamespace(table=lambda result: result)

    with pytest.raises(RuntimeError, match="total_spilled_bytes=4096"):
        benchdb_runner._execute_query(
            fake_qe,
            fake_pa,
            lambda session, tables_dir: session.scan_parquet(tables_dir / "lineitem.parquet"),
            tmp_path,
            {table_file.resolve()},
            cpu_threads=1,
            io_threads=1,
            memory_limit="2 GiB",
            query_memory_limit="1 GiB",
        )
    assert runtime_kwargs == [{"cpu_threads": 1, "io_threads": 1, "memory_limit": "2 GiB"}]


@pytest.mark.parametrize(
    ("options", "limits"),
    [
        ([], ("2 GiB", "1 GiB")),
        (["--memory-limit", "3 GiB", "--query-memory-limit", "512 MiB"], ("3 GiB", "512 MiB")),
    ],
    ids=["limits-by-scale", "given-limits"],
)
def test_run_phase_reuses_one_runtime_and_session_per_scale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, options: list[str], limits: tuple[str, str]
) -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("pyarrow")
    qe = pytest.importorskip("quixote")
    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")

    corpus_dir = tmp_path / "corpus"
    results_dir = tmp_path / "results"
    benchdb_runner.main(["corpus", "--output", str(corpus_dir), "--scales", "sf1:0.01,sf10:0.01"])

    events: list[tuple[str, object]] = []

    class _CountingRuntime:
        def __init__(self, **kwargs) -> None:
            events.append(("runtime_init", kwargs))
            self._inner = qe.Runtime(**kwargs)

        def __enter__(self):
            events.append(("runtime_enter", None))
            return self._inner.__enter__()

        def __exit__(self, *exc):
            events.append(("runtime_exit", None))
            return self._inner.__exit__(*exc)

    class _CountingSession:
        def __init__(self, runtime, **kwargs) -> None:
            events.append(("session_init", kwargs))
            self._inner = qe.Session(runtime, **kwargs)

        def __enter__(self):
            return self._inner.__enter__()

        def __exit__(self, *exc):
            return self._inner.__exit__(*exc)

    wrapped_qe = types.SimpleNamespace(Runtime=_CountingRuntime, Session=_CountingSession)
    monkeypatch.setattr(benchdb_runner, "_import_staged_quixote", lambda _path: wrapped_qe)

    benchdb_runner.main([
        "run",
        "--build-out", str(tmp_path / "build"),
        "--corpus-dir", str(corpus_dir),
        "--results-dir", str(results_dir),
        "--scales", "sf1,sf10",
        "--iterations", "2",
        "--threads", "2",
        "--io-threads", "2",
        *options,
    ])

    runtime_inits = [e for e in events if e[0] == "runtime_init"]
    session_inits = [e for e in events if e[0] == "session_init"]
    lifecycle = [e[0] for e in events if e[0] in ("runtime_enter", "runtime_exit")]
    assert [kwargs["memory_limit"] for _, kwargs in runtime_inits] == [limits[0]] * 2
    assert [kwargs["query_memory_limit"] for _, kwargs in session_inits] == [limits[1]] * 2
    assert lifecycle == ["runtime_enter", "runtime_exit", "runtime_enter", "runtime_exit"]

    records = json.loads((results_dir / "tpch.json").read_text(encoding="utf-8"))
    assert len(records) == 46
    assert records[22]["tags"]["name"] == "tpch-sf1-total"
    assert records[45]["tags"]["name"] == "tpch-sf10-total"
    assert len(records[22]["stats"]["data"]) == 2
    assert len(records[45]["stats"]["data"]) == 2


def test_runtime_prefix_discovers_symlinked_venv_and_honors_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    base_prefix = tmp_path / "base-python"
    (base_prefix / "bin").mkdir(parents=True)
    base_python = base_prefix / "bin" / "python3"
    base_python.write_text("#!/bin/sh\n", encoding="utf-8")
    base_python.chmod(0o755)

    venv_prefix = tmp_path / "runtime-venv"
    (venv_prefix / "bin").mkdir(parents=True)
    venv_python = venv_prefix / "bin" / "python3"
    venv_python.symlink_to(base_python)
    for tool in ("cmake", "ninja"):
        tool_path = venv_prefix / "bin" / tool
        tool_path.write_text("#!/bin/sh\n", encoding="utf-8")
        tool_path.chmod(0o755)
    venv_ext = venv_prefix / "share" / "duckdb" / "extensions"
    venv_ext.mkdir(parents=True)

    env_override = tmp_path / "env-override"
    (env_override / "bin").mkdir(parents=True)
    (env_override / "bin" / "cmake").write_text("#!/bin/sh\n", encoding="utf-8")
    (env_override / "bin" / "cmake").chmod(0o755)
    env_ext = env_override / "share" / "duckdb" / "extensions"
    env_ext.mkdir(parents=True)

    explicit_override = tmp_path / "explicit-override"
    (explicit_override / "bin").mkdir(parents=True)
    (explicit_override / "bin" / "cmake").write_text("#!/bin/sh\n", encoding="utf-8")
    (explicit_override / "bin" / "cmake").chmod(0o755)
    explicit_ext = explicit_override / "share" / "duckdb" / "extensions"
    explicit_ext.mkdir(parents=True)

    scratch = tmp_path / "scratch"
    monkeypatch.delenv("BENCHDB_RUNTIME_DIR", raising=False)
    monkeypatch.setenv("PATH", "")
    monkeypatch.setattr(sys, "prefix", str(venv_prefix))
    monkeypatch.setattr(sys, "executable", str(venv_python))

    # Auto-discovery picks the active symlinked virtualenv prefix, not the base interpreter.
    assert benchdb_runner._runtime_prefix() == venv_prefix.resolve()
    assert benchdb_runner._resolve_tool("cmake") == str((venv_prefix / "bin" / "cmake").resolve())
    assert benchdb_runner._resolve_tool("ninja") == str((venv_prefix / "bin" / "ninja").resolve())
    assert benchdb_runner._duckdb_extension_dir(scratch) == venv_ext.resolve()

    # BENCHDB_RUNTIME_DIR overrides auto-discovery.
    monkeypatch.setenv("BENCHDB_RUNTIME_DIR", str(env_override))
    assert benchdb_runner._runtime_prefix() == env_override.resolve()
    assert benchdb_runner._resolve_tool("cmake") == str((env_override / "bin" / "cmake").resolve())
    assert benchdb_runner._duckdb_extension_dir(scratch) == env_ext.resolve()

    # Explicit --runtime-dir overrides both BENCHDB_RUNTIME_DIR and auto-discovery.
    assert benchdb_runner._runtime_prefix(explicit_override) == explicit_override.resolve()
    assert benchdb_runner._resolve_tool("cmake", explicit_override) == str(
        (explicit_override / "bin" / "cmake").resolve()
    )
    assert benchdb_runner._duckdb_extension_dir(scratch, explicit_override) == explicit_ext.resolve()
