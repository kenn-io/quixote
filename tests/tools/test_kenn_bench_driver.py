"""Tests for the three-phase kenn-bench (`kind = "command"`) TPC-H driver."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from benchmarks.tpch import kenn_bench


def test_parse_scale_specs_and_cpu_list() -> None:
    assert kenn_bench._parse_scale_specs("sf1:1,sf10:10,sf100:100") == [
        ("sf1", "1"),
        ("sf10", "10"),
        ("sf100", "100"),
    ]
    assert kenn_bench._parse_scale_specs("sf1:0.01,sf10:0.01") == [
        ("sf1", "0.01"),
        ("sf10", "0.01"),
    ]
    with pytest.raises(ValueError, match="duplicate"):
        kenn_bench._parse_scale_specs("sf1:1,sf1:10")
    with pytest.raises(ValueError, match="positive"):
        kenn_bench._parse_scale_specs("sf1:0")

    assert kenn_bench._parse_cpu_list("0-3,8,10-11") == [0, 1, 2, 3, 8, 10, 11]
    with pytest.raises(ValueError, match="invalid CPU range"):
        kenn_bench._parse_cpu_list("4-2")


def test_corpus_phase_generates_deterministic_parquet_and_goldens(tmp_path: Path) -> None:
    first = tmp_path / "corpus-1"
    second = tmp_path / "corpus-2"
    kenn_bench.main(["corpus", "--output", str(first), "--scales", "sf1:0.01", "--threads", "2"])
    kenn_bench.main(["corpus", "--output", str(second), "--scales", "sf1:0.01", "--threads", "2"])

    d1 = json.loads((first / "sf1" / "dataset.json").read_text(encoding="utf-8"))
    d2 = json.loads((second / "sf1" / "dataset.json").read_text(encoding="utf-8"))
    assert d1["scale"] == "0.01"
    assert set(d1["tables"]) == set(kenn_bench.TPCH_TABLES)
    assert len(d1["queries"]) == 22
    assert d1 == d2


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

    audited, resolve = kenn_bench._make_audited_context(None, _FakeSession(), {allowed_file.resolve()})
    with pytest.raises(PermissionError, match="from_arrow"):
        audited.from_arrow(None)
    with pytest.raises(PermissionError, match="disallowed scan path"):
        audited.scan_parquet(forbidden_file)

    handle = audited.scan_parquet(allowed_file)
    assert resolve(handle).explain().startswith("parquet ->")
