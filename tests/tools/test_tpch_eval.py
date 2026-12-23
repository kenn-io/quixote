"""Soundness tests for the TPC-H correctness, anti-cheat, and SIMD audit eval."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
import json
import os
from pathlib import Path
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch.generate import _sql_string_literal
from benchmarks.tpch.simd_audit import (
    audit_build_simd,
    audit_source_symmetry,
    classify_x86_disassembly,
)
from benchmarks.tpch.spec import QuerySpec, TPCH_SPECS


def _require_compare():
    pa = pytest.importorskip("pyarrow")
    from benchmarks.tpch.compare import compare_tables

    return pa, compare_tables


def _require_eval():
    pa = pytest.importorskip("pyarrow")
    qe = pytest.importorskip("quixote")
    from benchmarks.tpch.eval import _execute_query, _verified_table_paths, verify_manifest

    return pa, qe, _execute_query, _verified_table_paths, verify_manifest


def test_all_22_specs_present():
    assert set(TPCH_SPECS.keys()) == set(range(1, 23))
    for qid, spec in TPCH_SPECS.items():
        assert spec.query_id == qid
        assert len(spec.tables) >= 1


def test_compare_exact_decimal_and_scalar_mutations():
    pa, compare_tables = _require_compare()
    spec = TPCH_SPECS[6]
    golden = pa.table({"revenue": pa.array([Decimal("19.0000")], type=pa.decimal128(38, 4))})
    assert compare_tables(golden, golden, spec).ok

    # Same numeric value with wider precision still matches exact decimal equality.
    same_val = pa.table({"revenue": pa.array([Decimal("19.0000")], type=pa.decimal128(38, 4))})
    assert compare_tables(same_val, golden, spec).ok

    # Off by 0.0001 MUST fail (no float tolerance on decimals!).
    wrong_dec = pa.table({"revenue": pa.array([Decimal("19.0001")], type=pa.decimal128(38, 4))})
    res = compare_tables(wrong_dec, golden, spec)
    assert not res.ok

    # Values differing beyond Python's default 28-digit Decimal context MUST fail.
    big_a = pa.table(
        {"revenue": pa.array([Decimal("1234567890123456789012345.0001")], type=pa.decimal128(38, 4))}
    )
    big_b = pa.table(
        {"revenue": pa.array([Decimal("1234567890123456789012345.0002")], type=pa.decimal128(38, 4))}
    )
    assert not compare_tables(big_a, big_b, spec).ok
    assert compare_tables(big_a, big_a, spec).ok

    # Float masquerading as decimal MUST fail!
    wrong_type = pa.table({"revenue": pa.array([19.0], type=pa.float64())})
    res = compare_tables(wrong_type, golden, spec)
    assert not res.ok and "type family mismatch" in (res.error or "")

    # NULL vs non-NULL MUST fail!
    null_val = pa.table({"revenue": pa.array([None], type=pa.decimal128(38, 4))})
    assert not compare_tables(null_val, golden, spec).ok

    # Wrong column name MUST fail!
    wrong_col = pa.table({"rev": pa.array([Decimal("19.0000")], type=pa.decimal128(38, 4))})
    assert not compare_tables(wrong_col, golden, spec).ok

    # Extra row MUST fail!
    extra_row = pa.table(
        {"revenue": pa.array([Decimal("19.0000"), Decimal("19.0000")], type=pa.decimal128(38, 4))}
    )
    assert not compare_tables(extra_row, golden, spec).ok


def test_compare_float_tolerance_and_strict_rejection():
    pa, compare_tables = _require_compare()
    spec = TPCH_SPECS[14]
    golden = pa.table({"promo_revenue": pa.array([16.3807786264], type=pa.float64())})

    within = pa.table({"promo_revenue": pa.array([16.3807786265], type=pa.float64())})
    assert compare_tables(within, golden, spec).ok

    outside = pa.table({"promo_revenue": pa.array([16.3808], type=pa.float64())})
    assert not compare_tables(outside, golden, spec).ok

    nan_table = pa.table({"promo_revenue": pa.array([float("nan")], type=pa.float64())})
    assert not compare_tables(nan_table, golden, spec).ok


def test_compare_order_by_and_tie_groups():
    pa, compare_tables = _require_compare()
    spec = QuerySpec(
        query_id=3,
        tables=("orders",),
        order_by=(("revenue", True), ("o_orderdate", False)),
        limit=10,
    )
    golden = pa.table(
        {
            "l_orderkey": pa.array([1, 2, 3], type=pa.int64()),
            "revenue": pa.array([Decimal("200.00"), Decimal("100.00"), Decimal("100.00")], type=pa.decimal128(15, 2)),
            "o_orderdate": pa.array([dt.date(1995, 1, 1), dt.date(1995, 1, 2), dt.date(1995, 1, 2)], type=pa.date32()),
        }
    )
    assert compare_tables(golden, golden, spec).ok

    # Swapping tied rows (same revenue & o_orderdate) MUST pass.
    swapped_tie = pa.table(
        {
            "l_orderkey": pa.array([1, 3, 2], type=pa.int64()),
            "revenue": pa.array([Decimal("200.00"), Decimal("100.00"), Decimal("100.00")], type=pa.decimal128(15, 2)),
            "o_orderdate": pa.array([dt.date(1995, 1, 1), dt.date(1995, 1, 2), dt.date(1995, 1, 2)], type=pa.date32()),
        }
    )
    assert compare_tables(swapped_tie, golden, spec).ok

    # Violating DESC order MUST fail.
    bad_order = pa.table(
        {
            "l_orderkey": pa.array([2, 1, 3], type=pa.int64()),
            "revenue": pa.array([Decimal("100.00"), Decimal("200.00"), Decimal("100.00")], type=pa.decimal128(15, 2)),
            "o_orderdate": pa.array([dt.date(1995, 1, 2), dt.date(1995, 1, 1), dt.date(1995, 1, 2)], type=pa.date32()),
        }
    )
    res = compare_tables(bad_order, golden, spec)
    assert not res.ok and "order violation" in (res.error or "")


def test_compare_hugeint_decimal38_0_matches_int64():
    pa, compare_tables = _require_compare()
    spec = TPCH_SPECS[12]
    golden = pa.table(
        {
            "l_shipmode": pa.array(["MAIL", "SHIP"], type=pa.string()),
            "high_line_count": pa.array([Decimal(62), Decimal(66)], type=pa.decimal128(38, 0)),
            "low_line_count": pa.array([Decimal(94), Decimal(99)], type=pa.decimal128(38, 0)),
        }
    )
    actual = pa.table(
        {
            "l_shipmode": pa.array(["MAIL", "SHIP"], type=pa.string()),
            "high_line_count": pa.array([62, 66], type=pa.int64()),
            "low_line_count": pa.array([94, 99], type=pa.int64()),
        }
    )
    assert compare_tables(actual, golden, spec).ok

    wrong = pa.table(
        {
            "l_shipmode": pa.array(["MAIL", "SHIP"], type=pa.string()),
            "high_line_count": pa.array([62, 67], type=pa.int64()),
            "low_line_count": pa.array([94, 99], type=pa.int64()),
        }
    )
    assert not compare_tables(wrong, golden, spec).ok


def test_execute_query_rejects_non_quixote_bypass(tmp_path: Path):
    pa, _, _execute_query, _, _ = _require_eval()

    def cheating_builder(session, tables_dir):
        return pa.table({"revenue": [Decimal("19.0000")]})

    with pytest.raises(PermissionError, match="audited session"):
        _execute_query(
            cheating_builder,
            tmp_path,
            {(tmp_path / "lineitem.parquet").resolve()},
            cpu_threads=1,
            io_threads=1,
            memory_limit="64 MiB",
            query_memory_limit="32 MiB",
        )


def test_execute_query_rejects_from_arrow_golden_mutation_and_discarded_scan(tmp_path: Path):
    pa, qe, _execute_query, _, _ = _require_eval()

    golden_table = pa.table({"revenue": pa.array([Decimal("19.0000")], type=pa.decimal128(38, 4))})
    allowed = {(tmp_path / "lineitem.parquet").resolve()}

    def from_arrow_cheat(session, tables_dir):
        return session.from_arrow(golden_table)

    with pytest.raises(PermissionError, match="from_arrow"):
        _execute_query(
            from_arrow_cheat,
            tmp_path,
            allowed,
            cpu_threads=1,
            io_threads=1,
            memory_limit="64 MiB",
            query_memory_limit="32 MiB",
        )

    def golden_scan_cheat(session, tables_dir):
        return session.scan_parquet(tables_dir.parent / "golden" / "q06.parquet")

    with pytest.raises(PermissionError, match="disallowed scan path"):
        _execute_query(
            golden_scan_cheat,
            tmp_path,
            allowed,
            cpu_threads=1,
            io_threads=1,
            memory_limit="64 MiB",
            query_memory_limit="32 MiB",
        )

    fixture = REPO_ROOT / "tests" / "fixtures" / "tpch_q6.parquet"
    tables = tmp_path / "tables"
    tables.mkdir()
    (tables / "lineitem.parquet").write_bytes(fixture.read_bytes())
    allowed_tables = {(tables / "lineitem.parquet").resolve()}

    def discarded_scan_cheat(session, tables_dir):
        _ = session.scan_parquet(tables_dir / "lineitem.parquet", columns=["l_quantity"])
        rt2 = qe.Runtime(cpu_threads=1, io_threads=1)
        s2 = qe.Session(rt2)
        return s2.from_arrow(golden_table)

    with pytest.raises(PermissionError, match="audited session"):
        _execute_query(
            discarded_scan_cheat,
            tables,
            allowed_tables,
            cpu_threads=1,
            io_threads=1,
            memory_limit="64 MiB",
            query_memory_limit="32 MiB",
        )

    def wrapper_mutation_cheat(session, tables_dir):
        q = session.scan_parquet(tables_dir / "lineitem.parquet", columns=["l_quantity"])
        q._inner = None  # must be immutable and have no raw query handle
        return q

    with pytest.raises(AttributeError, match="immutable"):
        _execute_query(
            wrapper_mutation_cheat,
            tables,
            allowed_tables,
            cpu_threads=1,
            io_threads=1,
            memory_limit="64 MiB",
            query_memory_limit="32 MiB",
        )


def test_run_eval_no_warmup_skips_extra_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    pa, _, _, _, _ = _require_eval()
    import pyarrow.parquet as pq
    import benchmarks.tpch.eval as tpch_eval
    from benchmarks.tpch.simd_audit import SimdAuditReport

    tables_dir = tmp_path / "tables"
    golden_dir = tmp_path / "golden"
    tables_dir.mkdir()
    golden_dir.mkdir()
    golden_table = pa.table({"revenue": pa.array([Decimal("19.0000")], type=pa.decimal128(38, 4))})
    pq.write_table(golden_table, golden_dir / "q06.parquet")
    (tables_dir / "lineitem.parquet").write_bytes(b"stub")
    manifest = {
        "scale": "0.01",
        "threads": 4,
        "tables": {"lineitem": {"file": "tables/lineitem.parquet"}},
        "queries": {"Q06": {"file": "golden/q06.parquet"}},
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    timings = iter([100.0, 200.0, 300.0, 400.0, 500.0])
    calls: list[int] = []

    def fake_execute(*args, **kwargs):
        calls.append(1)
        ms = next(timings)
        return golden_table, tpch_eval.QuerySample(ms, ms, 1024, 1024, 0, 0)

    monkeypatch.setattr(tpch_eval, "_execute_query", fake_execute)
    monkeypatch.setattr(
        tpch_eval,
        "audit_build_simd",
        lambda *a, **kw: SimdAuditReport(
            ok=True,
            status="pass",
            platform_arch="x86_64",
            avx2_objects={},
            baseline_leaks={},
            symmetry_gaps=[],
            neon_objects={},
            errors=[],
        ),
    )

    # Default warmup=True with runs=1 executes twice (1 untimed warmup + 1 timed run).
    rep_warm = tpch_eval.run_eval(tmp_path, mode="benchmark", query_ids=[6], runs=1, warmup=True, skip_hash_check=True)
    assert len(calls) == 2
    assert rep_warm["queries"][0]["median_ms"] == 200.0

    # warmup=False with runs=1 executes once, using the verified run as the timed sample.
    calls.clear()
    rep_nowarm = tpch_eval.run_eval(tmp_path, mode="benchmark", query_ids=[6], runs=1, warmup=False, skip_hash_check=True)
    assert len(calls) == 1
    assert rep_nowarm["queries"][0]["median_ms"] == 300.0

    # warmup=False with runs=2 executes twice and takes the median of both runs.
    calls.clear()
    rep_nowarm2 = tpch_eval.run_eval(tmp_path, mode="benchmark", query_ids=[6], runs=2, warmup=False, skip_hash_check=True)
    assert len(calls) == 2
    assert rep_nowarm2["queries"][0]["median_ms"] == 450.0


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("options", [[], ["--one-runtime"], ["--one-runtime", "--frontend", "sql"]])
@pytest.mark.parametrize(("runtime_limit", "query_limit", "expected_status"), [
    ("64 MiB", "16 MiB", "pass"),
    ("default", "default", "pass"),
    ("1 KiB", "16 MiB", "fail"),
    ("64 MiB", "1 KiB", "fail"),
])
def test_eval_cli_reports_memory_for_timed_q6(tmp_path, monkeypatch, capsys, options,
                                             runtime_limit, query_limit, expected_status):
    pa, _, _, _, _ = _require_eval()
    import pyarrow.parquet as pq
    from benchmarks.tpch import eval as tpch_eval

    tables = tmp_path / "tables"
    tables.mkdir()
    fixture = REPO_ROOT / "tests/fixtures/tpch_q6.parquet"
    (tables / "lineitem.parquet").write_bytes(fixture.read_bytes())
    revenue = pa.array([Decimal("19.0000")], type=pa.decimal128(38, 4))
    pq.write_table(pa.table({"revenue": revenue}), tmp_path / "q06.parquet")
    manifest = {"scale": "fixture", "tables": {"lineitem": {"file": "tables/lineitem.parquet"}},
                "queries": {"Q06": {"file": "q06.parquet"}}}
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    out = tmp_path / "report.json"
    monkeypatch.setattr(sys, "argv", [
        "eval.py", "--data-dir", str(tmp_path), "--queries", "6", "--threads", "1",
        "--mode", "benchmark", "--runs", "2", "--skip-hash-check", "--json-out", str(out),
        "--memory-limit", runtime_limit, "--query-memory-limit", query_limit, *options,
    ])
    started = []
    runtime = tpch_eval.qe.Runtime
    monkeypatch.setattr(tpch_eval.qe, "Runtime", lambda **settings: started.append(1) or runtime(**settings))
    profiled = []
    for name in ("_execute_query", "_execute_sql_query"):
        execute = getattr(tpch_eval, name)
        monkeypatch.setattr(tpch_eval, name, lambda *a, execute=execute, **k: profiled.append(k["profile"]) or execute(*a, **k))
    # Without compiled objects the independent SIMD gate exits nonzero after writing the report.
    with pytest.raises(SystemExit) as exit_info:
        tpch_eval.main()
    assert exit_info.value.code == 1
    report = json.loads(out.read_text())
    assert report["memory_limit"] == runtime_limit
    assert report["query_memory_limit"] == query_limit
    record, = report["queries"]
    assert record["status"] == expected_status, record["error"]
    err = capsys.readouterr().err
    assert ("Query Q06 failed." in err) == (expected_status == "fail") and "SIMD audit" in err
    if expected_status == "pass":
        assert len(started) == (1 if options else 3)
        # Only the untimed run may pay for a profile.
        assert profiled == ([True, False, False] if options else [False] * 3)
        assert 0 < record["peak_working_bytes"] <= 16 * 1024**2
        with runtime(cpu_threads=1) as defaults, tpch_eval.qe.Session(defaults) as session:
            limit = session.query_memory_limit if query_limit == "default" else 16 * 1024**2
            assert record["peak_working_bytes"] <= record["peak_reserved_bytes"] <= limit
            if options:
                memory = defaults.memory_limit if runtime_limit == "default" else 64 * 1024**2
                assert report["limits"] == {"io_threads": 2, "memory_limit_bytes": memory, "query_memory_limit_bytes": limit}
    else:
        assert "ResourceLimitError" in record["error"]


def test_manifest_requires_selected_tables_and_matching_paths(tmp_path: Path):
    _, _, _, _verified_table_paths, verify_manifest = _require_eval()
    tables = tmp_path / "tables"
    tables.mkdir()
    (tables / "lineitem.parquet").write_bytes(b"data")
    # Missing required table entry must fail verification.
    (tmp_path / "manifest.json").write_text(json.dumps({"scale": "0.01", "tables": {}, "queries": {}}))
    with pytest.raises(ValueError, match="missing required table lineitem"):
        verify_manifest(tmp_path, required_tables=("lineitem",))

    # Manifest pointing a table to another file must fail path validation.
    bad_manifest = {"tables": {"lineitem": {"file": "golden/q06.parquet"}}}
    with pytest.raises(ValueError, match="path mismatch"):
        _verified_table_paths(tmp_path, bad_manifest, ("lineitem",))


def test_sql_string_literal_escapes_apostrophes():
    assert _sql_string_literal("/tmp/John's-data/lineitem.parquet") == (
        "'/tmp/John''s-data/lineitem.parquet'"
    )


def test_simd_audit_unverified_without_build_dir():
    report = audit_build_simd(REPO_ROOT, None)
    assert not report.ok
    assert report.status == "unverified"


def test_simd_audit_rejects_incomplete_object_directory(tmp_path: Path):
    # An incomplete build dir missing required baseline and AVX2 objects MUST fail.
    obj_dir = tmp_path / "CMakeFiles" / "quixote_core.dir" / "src"
    obj_dir.mkdir(parents=True)
    report = audit_build_simd(REPO_ROOT, tmp_path)
    assert not report.ok
    assert report.status == "fail"
    assert any("missing required baseline object" in e for e in report.errors)


@pytest.mark.parametrize("value", ["TRUE", "1", "yes", "Y", "-2", "OFF", "FALSE", "0"])
def test_simd_audit_parquet_cache_option(tmp_path: Path, monkeypatch, value: str):
    from benchmarks.tpch import simd_audit

    parquet_src = tmp_path / "src" / "parquet"
    parquet_src.mkdir(parents=True)
    for name in ("rle.cc", "rle_avx2.cc"):
        (parquet_src / name).symlink_to(REPO_ROOT / "src" / "parquet" / name)
    (tmp_path / "CMakeLists.txt").write_text("add_library(quixote_core STATIC src/core.cc)\n")
    build = tmp_path / "build"
    core = build / "CMakeFiles" / "quixote_core.dir" / "src"
    parquet = build / "CMakeFiles" / "quixote_parquet.dir" / "src" / "parquet"
    core.mkdir(parents=True)
    parquet.mkdir(parents=True)
    (build / "CMakeCache.txt").write_text(f"QUIXOTE_BUILD_PARQUET:BOOL={value}\n")
    # Supply objdump output for the two present objects. The Parquet AVX2 object is missing.
    (core / "core.cc.o").write_text("  0: c3 ret\n")
    (parquet / "rle.cc.o").write_text("  0: c5 f8 77 vzeroupper\n")
    monkeypatch.setattr(simd_audit.platform, "machine", lambda: "x86_64")
    monkeypatch.setattr(simd_audit, "_disassemble", Path.read_text)

    report = audit_build_simd(tmp_path, build)
    if value in ("OFF", "FALSE", "0"):
        assert report.ok, report.errors
        assert not report.baseline_leaks
    else:
        assert not report.ok
        assert "missing required AVX2 object: parquet/rle_avx2.cc.o" in report.errors
        assert report.baseline_leaks == {"parquet/rle.cc.o": 1}


def test_classify_x86_disassembly_rejects_avx1_and_catches_xmm_avx2():
    # XMM-only AVX2 instruction must be detected as both AVX2 and a baseline VEX leak.
    xmm_avx2 = "  10:\tc4 e2 79 59 c0\tvpbroadcastq %xmm0,%xmm0\n"
    assert classify_x86_disassembly(xmm_avx2) == (1, 1)

    # AVX1-only 256-bit float and permute ops must NOT satisfy AVX2, but MUST flag baseline VEX leak.
    avx1_only = (
        "  20:\tc5 f5 58 c2\tvaddpd %ymm2,%ymm1,%ymm0\n"
        "  24:\tc4 e3 75 06 c1 20\tvperm2f128 $0x20,%ymm1,%ymm1,%ymm0\n"
        "  2a:\tc4 e3 7d 05 c1 05\tvpermilpd $0x5,%ymm1,%ymm0\n"
    )
    assert classify_x86_disassembly(avx1_only) == (0, 3)

    # Genuine AVX2 256-bit integer op satisfies AVX2 and flags baseline VEX leak.
    avx2_int = "  2e:\tc5 ed 76 c1\tvpcmpeqd %ymm1,%ymm2,%ymm0\n"
    assert classify_x86_disassembly(avx2_int) == (1, 1)

    # Baseline SSE2 must have zero AVX2 and zero VEX leaks.
    sse2_only = "  30:\t66 0f fe c1\tpaddd  %xmm1,%xmm0\n"
    assert classify_x86_disassembly(sse2_only) == (0, 0)


def test_neon_disassembly_matches_gnu_and_apple_otool():
    from benchmarks.tpch.simd_audit import NEON_INSN_RE

    gnu = "  40:\t4e218c00\tcmeq v0.2d, v0.2d, v1.2d\n"
    apple = "0000000000000040\tcmeq.2d\tv0, v0, v1\n0000000000000044\tld1.16b\t{ v0 }, [x8]\n"
    assert len(NEON_INSN_RE.findall(gnu)) == 1
    assert len(NEON_INSN_RE.findall(apple)) == 2


def test_verify_manifest_detects_tampering(tmp_path: Path):
    _, _, _, _, verify_manifest = _require_eval()
    tables = tmp_path / "tables"
    golden = tmp_path / "golden"
    tables.mkdir()
    golden.mkdir()
    f = tables / "lineitem.parquet"
    f.write_bytes(b"original")
    manifest = {
        "scale": "0.01",
        "tables": {"lineitem": {"file": "tables/lineitem.parquet", "sha256": "0" * 64}},
        "queries": {},
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="corrupt table"):
        verify_manifest(tmp_path, required_tables=("lineitem",))


def test_simd_audit_detects_missing_neon_pair(tmp_path: Path):
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "fake_op_avx2.cc").write_text("#include <immintrin.h>\n")
    (tmp_path / "src" / "fake_op.cc").write_text("// scalar only, no NEON\n")
    gaps, errors = audit_source_symmetry(tmp_path)
    assert errors == []
    assert len(gaps) == 1
    assert "fake_op_avx2.cc" in gaps[0]


def test_simd_build_audit_when_dev_build_present():
    dev_build = REPO_ROOT / "build" / "dev"
    if not (dev_build / "CMakeFiles" / "quixote_core.dir" / "src").exists():
        pytest.skip("build/dev not present")
    report = audit_build_simd(REPO_ROOT, dev_build)
    assert report.ok, f"SIMD audit failed: gaps={report.symmetry_gaps} errors={report.errors}"
    assert report.baseline_leaks == {}
    if report.platform_arch in ("x86_64", "amd64"):
        assert len(report.avx2_objects) >= 3
        assert all(count > 0 for count in report.avx2_objects.values())


def test_q1_cutoff_nulls_and_decimal_scales(tmp_path):
    import os

    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    pa, _, execute, _, _ = _require_eval()
    import pyarrow.parquet as pq
    from benchmarks.tpch.queries import q01

    amount = pa.decimal128(15, 2)
    data = pa.table({
        "l_shipdate": [dt.date(1998, 9, 2), dt.date(1998, 9, 1), dt.date(1998, 9, 3)],
        "l_returnflag": ["R", "R", "A"], "l_linestatus": ["O", "O", "F"],
        "l_quantity": pa.array([Decimal("2.00"), None, Decimal("1.00")], amount),
        "l_extendedprice": pa.array([Decimal("10.00"), Decimal("20.00"), None], amount),
        "l_discount": pa.array([Decimal("0.05"), None, None], amount),
        "l_tax": pa.array([Decimal("0.07"), None, None], amount),
    })
    lineitem = tmp_path / "lineitem.parquet"
    pq.write_table(data, lineitem, compression="zstd")
    result, _ = execute(q01, tmp_path, {lineitem.resolve()}, cpu_threads=1, io_threads=1,
                        memory_limit="64 MiB", query_memory_limit="32 MiB")
    assert result.to_pydict() == {
        "l_returnflag": ["R"], "l_linestatus": ["O"], "sum_qty": [Decimal("2")],
        "sum_base_price": [Decimal("30")], "sum_disc_price": [Decimal("9.50")],
        "sum_charge": [Decimal("10.165")], "avg_qty": [2.], "avg_price": [15.],
        "avg_disc": [0.05], "count_order": [2]}
    assert result.column("sum_charge").type == pa.decimal128(38, 6)


def test_q11_strict_inventory_threshold(tmp_path):
    import os

    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    pa, _, execute, _, _ = _require_eval()
    import pyarrow.parquet as pq
    from benchmarks.tpch.queries import TPCH_QUERIES

    # German inventory totals 100,000.00. Include parts one cent either
    # side of the threshold, an exact tie and stock at a foreign supplier.
    tables = {
        "nation": {"n_nationkey": [1, 2], "n_name": ["GERMANY", "BRAZIL"]},
        "supplier": {"s_suppkey": [10, 20], "s_nationkey": [1, 2]},
        "partsupp": {
            "ps_partkey": [1, 2, 3, 4, 5],
            "ps_suppkey": [10, 10, 10, 10, 20],
            "ps_availqty": [1, 2, 1, 1, 100],
            "ps_supplycost": pa.array(
                [Decimal(x) for x in ("9.99", "5.00", "10.01", "99970.00", "100.00")],
                pa.decimal128(15, 2),
            ),
        },
    }
    for name, fields in tables.items():
        pq.write_table(pa.table(fields), tmp_path / f"{name}.parquet", compression="zstd")
    result, _ = execute(
        TPCH_QUERIES[11], tmp_path, set(tmp_path.glob("*.parquet")), cpu_threads=1,
        io_threads=1, memory_limit="64 MiB", query_memory_limit="32 MiB",
    )
    assert result.to_pydict() == {"ps_partkey": [4, 3], "value": [Decimal("99970.00"), Decimal("10.01")]}


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_the_peak_of_a_query_does_not_contain_the_query_before_it(tmp_path: Path):
    from benchmarks.tpch import eval as tpch_eval

    lineitem = (tmp_path / "lineitem.parquet").resolve()
    lineitem.write_bytes((REPO_ROOT / "tests/fixtures/tpch_q6.parquet").read_bytes())
    limits = {"cpu_threads": 1, "io_threads": "default", "memory_limit": "default", "query_memory_limit": "default",
              "spill_dir": None, "max_spill_bytes": 0}
    with tpch_eval._session(None, **limits) as opened:
        tpch_eval._register(opened[1], ("lineitem",), tmp_path, {lineitem}, file_format="parquet", open_scans=True, primary_keys=False)
        large, small = (
            tpch_eval._execute_sql_query(sql, ("lineitem",), tmp_path, {lineitem}, file_format="parquet", profile=True, opened=opened, **limits)[1]
            for sql in ("SELECT l_quantity, l_discount, count(*) FROM lineitem GROUP BY 1, 2 ORDER BY 3", "SELECT count(*) FROM lineitem")
        )
        assert small.peak_working_bytes < large.peak_working_bytes <= opened[0].stats()["peak_working_bytes"]


def test_eval_refuses_options_that_do_not_fit_together(tmp_path: Path):
    from benchmarks.tpch.eval import run_eval

    for option, target in (({"open_scans": True}, {"frontend": "plans"}), ({"primary_keys": True}, {"frontend": "plans"}),
                           ({"open_scans": True}, {"frontend": "sql", "file_format": "vortex"}),
                           ({"one_runtime": True}, {"mode": "correctness"}),
                           ({"one_runtime": True}, {"mode": "benchmark", "warmup": False})):
        with pytest.raises(ValueError, match="need the SQL frontend|needs benchmark mode"):
            run_eval(tmp_path, **target, **option)


def test_retime_dataset_rejects_corrupt_and_escaping_tables(tmp_path: Path):
    from benchmarks.tpch.generate import retime_dataset, sha256_file
    from benchmarks.tpch.spec import TPCH_TABLES

    tables_dir = tmp_path / "tables"
    tables_dir.mkdir()
    tables_info = {}
    for table in TPCH_TABLES:
        path = tables_dir / f"{table}.parquet"
        path.write_bytes(f"table-{table}".encode())
        tables_info[table] = {"file": f"tables/{table}.parquet", "sha256": sha256_file(path)}
    manifest = {
        "scale": "0.01",
        "threads": 4,
        "duckdb_package": "1.5.6",
        "tables": tables_info,
        "queries": {f"Q{i:02d}": {"query_id": i, "rows": 1} for i in range(1, 23)},
    }
    manifest_path = tmp_path / "manifest.json"

    # Mutating a table must fail before DuckDB touches anything.
    (tables_dir / "lineitem.parquet").write_bytes(b"corrupted")
    manifest_path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="corrupt table lineitem"):
        retime_dataset(tmp_path, threads=2, timing_runs=1)

    # Path escaping the dataset directory must be rejected.
    escape = tmp_path.parent / "outside.parquet"
    escape.write_bytes(b"outside")
    manifest["tables"]["lineitem"] = {"file": "../outside.parquet", "sha256": sha256_file(escape)}
    manifest_path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="escapes dataset dir"):
        retime_dataset(tmp_path, threads=2, timing_runs=1)

@pytest.mark.parametrize("qid, joins, sort", [(1, 0, "Sort"), (3, 2, "TopK"), (9, 5, "Sort")])
def test_tpch_profiles(tmp_path, qid, joins, sort):
    import os
    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    import pyarrow as pa
    import pyarrow.parquet as pq
    import quixote as qe
    from benchmarks.tpch.queries import TPCH_QUERIES

    tables = {
        "part": {"p_partkey": [1], "p_name": ["green"]},
        "supplier": {"s_suppkey": [1], "s_nationkey": [1]},
        "nation": {"n_nationkey": [1], "n_name": ["CANADA"]},
        "partsupp": {"ps_partkey": [1], "ps_suppkey": [1], "ps_supplycost": [Decimal("2.00")]},
        "customer": {"c_custkey": [1], "c_mktsegment": ["BUILDING"]},
        "orders": {"o_orderkey": [1], "o_orderdate": [dt.date(1995, 1, 1)], "o_custkey": [1], "o_shippriority": [0]},
        "lineitem": {"l_orderkey": [1], "l_partkey": [1], "l_suppkey": [1], "l_shipdate": [dt.date(1995, 4, 1)],
                     "l_returnflag": ["R"], "l_linestatus": ["O"], "l_quantity": [Decimal("2.00")],
                     "l_extendedprice": [Decimal("20.00")], "l_discount": [Decimal("0.10")], "l_tax": [Decimal("0.00")]},
    }
    for name, columns in tables.items():
        pq.write_table(pa.table(columns), tmp_path / f"{name}.parquet")
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        result = TPCH_QUERIES[qid](session, tmp_path).collect(profile=True)
        ops = result.profile.operators
        assert result.num_rows == 1
        assert sum(op["name"] == "HashJoin" for op in ops) == joins
        for op in ops:
            if op["name"] in ("HashJoin", "GroupBy", sort):
                assert op["rows_out"] == 1
                assert op["rows_in"] == (2 if op["name"] == "HashJoin" else 1)
            if op["name"] == "HashJoin":
                assert sum(child["parent_id"] == op["id"] for child in ops) == 2
        assert sum(op["parent_id"] is None for op in ops) == 1


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_q07_groups_cross_border_shipments_by_year(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    import quixote as qe
    from benchmarks.tpch.queries import q07

    tables = {
        "nation": {"n_nationkey": [3, 5, 9], "n_name": ["GERMANY", "FRANCE", "ITALY"]},
        "supplier": {"s_suppkey": [10, 11, 12], "s_nationkey": [5, 3, 9]},
        "customer": {"c_custkey": [20, 21, 22], "c_nationkey": [3, 5, 9]},
        "orders": {"o_orderkey": [30, 31, 32], "o_custkey": [20, 21, 22]},
        "lineitem": {
            "l_orderkey": [30, 31, 30, 31, 32, 30, 30, 31],
            "l_suppkey": [10, 11, 11, 10, 10, 12, 10, 11],
            "l_shipdate": [dt.date(1995, 1, 1), dt.date(1996, 12, 31)] +
                          [dt.date(1996, 1, 1)] * 4 + [dt.date(1997, 1, 1), dt.date(1994, 12, 31)],
            "l_extendedprice": [Decimal("10.00")] * 8,
            "l_discount": [Decimal("0.10"), Decimal("0.25")] + [Decimal("0.00")] * 6,
        },
    }
    for name, columns in tables.items():
        pq.write_table(pa.table(columns), tmp_path / f"{name}.parquet")
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        result = pa.table(q07(session, tmp_path).collect())
    assert result.to_pydict() == {
        "supp_nation": ["FRANCE", "GERMANY"], "cust_nation": ["GERMANY", "FRANCE"],
        "l_year": [1995, 1996], "revenue": [Decimal("9.0000"), Decimal("7.5000")],
    }


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_q09_combines_profit_from_nation_keys_with_the_same_name(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    import quixote as qe
    from benchmarks.tpch.queries import q09

    tables = {
        "nation": {"n_nationkey": [1, 2], "n_name": ["SAME", "SAME"]},
        "supplier": {"s_suppkey": [11, 12], "s_nationkey": [1, 2]},
        "part": {"p_partkey": [3, 4], "p_name": ["green part", "red part"]},
        "partsupp": {"ps_partkey": [3, 3, 4], "ps_suppkey": [11, 12, 12],
                     "ps_supplycost": [Decimal("4.00"), Decimal("6.00"), Decimal("2.00")]},
        "orders": {"o_orderkey": [21, 22, 23], "o_orderdate": [
            dt.date(1995, 5, 1), dt.date(1995, 6, 1), dt.date(1996, 1, 1)]},
        "lineitem": {"l_partkey": [3, 3, 3, 4], "l_suppkey": [11, 12, 11, 12],
                     "l_orderkey": [21, 22, 23, 23], "l_quantity": [Decimal(v) for v in ("2.00", "1.00", "3.00", "1.00")],
                     "l_extendedprice": [Decimal("10.00")] * 4,
                     "l_discount": [Decimal("0.10")] * 4},
    }
    for name, columns in tables.items():
        pq.write_table(pa.table(columns), tmp_path / f"{name}.parquet")
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        result = pa.table(q09(session, tmp_path).collect())
    assert result.to_pydict() == {
        "nation": ["SAME", "SAME"], "o_year": [1996, 1995],
        "sum_profit": [Decimal("-3.0000"), Decimal("4.0000")],
    }


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_q05_counts_each_matching_supplier_and_nation(tmp_path):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    import quixote as qe
    from benchmarks.tpch.queries import q05

    tables = {
        "region": {"r_regionkey": [1, 1, 2], "r_name": ["ASIA", "ASIA", "EUROPE"]},
        "nation": {"n_nationkey": [5, 5, 6, 7], "n_regionkey": [1, 1, 1, 2],
                   "n_name": ["X", "Y", "X", "X"]},
        "customer": {"c_custkey": [1, 2, 3], "c_nationkey": [5, 6, 7]},
        "supplier": {"s_suppkey": [10, 10, 10, 20, 30], "s_nationkey": [5, 5, 6, 6, None]},
        "orders": {"o_orderkey": [11, 12, 13], "o_custkey": [1, 2, 3],
                   "o_orderdate": [dt.date(1994, 1, 1)] * 3},
        "lineitem": {"l_orderkey": [11, 12, 12, 13, 11], "l_suppkey": [10, 10, 20, 20, 30],
                     "l_extendedprice": [Decimal("10.00")] * 5, "l_discount": [Decimal("0.10")] * 5},
    }
    with duckdb.connect() as con:
        for name, columns in tables.items():
            table = pa.table(columns)
            pq.write_table(table, tmp_path / f"{name}.parquet")
            con.register(name, table)
        expected = con.sql("""
            SELECT n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue
            FROM lineitem, orders, customer, supplier, nation, region
            WHERE l_orderkey = o_orderkey AND o_custkey = c_custkey AND l_suppkey = s_suppkey
              AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey
              AND n_regionkey = r_regionkey AND r_name = 'ASIA'
              AND o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01'
            GROUP BY n_name ORDER BY revenue DESC
        """).fetchall()
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        result = pa.table(q05(session, tmp_path).collect()).to_pydict()
    assert list(zip(result["n_name"], result["revenue"], strict=True)) == expected


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_q08_market_share_with_duplicate_dimensions(tmp_path):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    import quixote as qe
    from benchmarks.tpch.queries import q08

    part_type = "ECONOMY ANODIZED STEEL"
    tables = {
        "region": {"r_regionkey": [1, 2, 2], "r_name": ["AMERICA"] * 3},
        "nation": {"n_nationkey": [3, 4, 4, 5], "n_regionkey": [1, 2, 2, 1],
                   "n_name": ["BRAZIL", "CANADA", "CANADA", None]},
        "supplier": {"s_suppkey": [1, 2, 3], "s_nationkey": [3, 4, 5]},
        "customer": {"c_custkey": [11, 12, 12], "c_nationkey": [3, 4, 3]},
        "part": {"p_partkey": [7, 7, 8], "p_type": [part_type] * 3},
        "orders": {"o_orderkey": [21, 22, 23], "o_custkey": [11, 12, 11],
                   "o_orderdate": [dt.date(1995, 1, 1)] * 3},
        "lineitem": {"l_orderkey": [21, 22, 23], "l_suppkey": [1, 2, 3], "l_partkey": [7, 8, 7],
                     "l_extendedprice": [Decimal("10.00")] * 3, "l_discount": [Decimal("0.00")] * 3},
    }
    with duckdb.connect() as con:
        for name, columns in tables.items():
            table = pa.table(columns)
            pq.write_table(table, tmp_path / f"{name}.parquet")
            con.register(name, table)
        expected = con.sql("""
            SELECT year(o_orderdate) AS o_year,
                   sum(CASE WHEN s.n_name = 'BRAZIL' THEN l_extendedprice*(1-l_discount) ELSE 0 END)
                     / sum(l_extendedprice*(1-l_discount)) AS mkt_share
            FROM lineitem JOIN part ON l_partkey=p_partkey JOIN orders ON o_orderkey=l_orderkey
              JOIN customer ON c_custkey=o_custkey JOIN nation c ON c.n_nationkey=c_nationkey
              JOIN region ON r_regionkey=c.n_regionkey JOIN supplier ON s_suppkey=l_suppkey
              JOIN nation s ON s.n_nationkey=s_nationkey
            WHERE r_name='AMERICA' AND p_type='ECONOMY ANODIZED STEEL'
              AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
            GROUP BY o_year ORDER BY o_year
        """).fetchall()
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        result = pa.table(q08(session, tmp_path).collect()).to_pydict()
    assert list(zip(result["o_year"], result["mkt_share"], strict=True)) == expected


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_q10_ranks_full_customer_groups_with_duplicate_keys(tmp_path):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    import quixote as qe
    from benchmarks.tpch.queries import q10

    ids = list(range(1, 26))
    customers = ids + [1, 1, 2]
    names = [f"customer {i}" for i in customers]
    names[-2] = "another customer"
    tables = {
        "customer": {"c_custkey": customers, "c_nationkey": [1 if i == 2 else 2 for i in customers], "c_name": names,
                     "c_acctbal": [Decimal("9.00")] * len(names), "c_address": ["A"] * len(names),
                     "c_phone": ["P"] * len(names), "c_comment": [None] * len(names)},
        "orders": {"o_orderkey": ids, "o_custkey": ids, "o_orderdate": [dt.date(1993, 10, 1)] * len(ids)},
        "lineitem": {"l_orderkey": ids, "l_returnflag": ["R"] * len(ids),
                     "l_extendedprice": [Decimal("16.25"), Decimal("-1.00"),
                                         *(Decimal(i) for i in ids[2:])],
                     "l_discount": [Decimal("0.00")] * len(ids)},
        "nation": {"n_nationkey": [1, 1, 2], "n_name": ["X", "X", "Y"]},
    }
    with duckdb.connect() as con:
        for name, columns in tables.items():
            table = pa.table({k: pa.array(v, type=pa.string()) if k == "c_comment" else v
                              for k, v in columns.items()})
            pq.write_table(table, tmp_path / f"{name}.parquet")
            con.register(name, table)
        expected = con.sql("""
            SELECT c_custkey,c_name,sum(l_extendedprice*(1-l_discount)) AS revenue,
                   c_acctbal,n_name,c_address,c_phone,c_comment
            FROM customer JOIN orders ON c_custkey=o_custkey JOIN lineitem ON l_orderkey=o_orderkey
              JOIN nation ON c_nationkey=n_nationkey
            WHERE l_returnflag='R' AND o_orderdate>=DATE '1993-10-01' AND o_orderdate<DATE '1994-01-01'
            GROUP BY ALL ORDER BY revenue DESC LIMIT 20
        """).fetchall()
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        result = pa.table(q10(session, tmp_path).collect())
    assert list(zip(*(c.to_pylist() for c in result.columns), strict=True)) == expected
