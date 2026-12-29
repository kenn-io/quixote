"""Audit real x86 AVX2 and ARM64 NEON SIMD emission, portability, and parity."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import platform
import re
import shutil
import subprocess

# Match objdump -d x86-64 lines: "<addr>: <hex bytes> <mnemonic> <operands>"
X86_INSN_LINE_RE = re.compile(
    r"^\s*[0-9a-f]+:\s+(?:[0-9a-f]{2}\s+)+\s*([a-z][a-z0-9]*)\b(.*)$",
    re.MULTILINE,
)

# Non-AVX legacy/VMX instructions whose mnemonics start with 'v'.
NON_AVX_V_MNEMONICS = frozenset(
    {
        "verr",
        "verw",
        "vmcall",
        "vmclear",
        "vmfunc",
        "vmlaunch",
        "vmload",
        "vmmcall",
        "vmptrld",
        "vmptrst",
        "vmread",
        "vmresume",
        "vmrun",
        "vmsave",
        "vmwrite",
        "vmxoff",
        "vmxon",
    }
)

# Mnemonics introduced by AVX2 even when operating on XMM registers.
AVX2_EXPLICIT_PREFIXES = (
    "vpbroadcast",
    "vpgather",
    "vgather",
    "vperm2i128",
    "vpermq",
    "vpermd",
    "vpermpd",
    "vpermps",
    "vextracti128",
    "vinserti128",
    "vpmaskmov",
    "vpblendd",
    "vpsllv",
    "vpsrlv",
    "vpsrav",
)

# Packed integer vector opcodes promoted to 256-bit YMM by AVX2 (explicitly
# excludes AVX1 float/test mnemonics such as vperm2f128, vpermilpd, vptest).
AVX2_YMM_INT_PREFIXES = (
    "vpcmpeq",
    "vpcmpgt",
    "vpadd",
    "vpsub",
    "vpand",
    "vpor",
    "vpxor",
    "vpmul",
    "vpshuf",
    "vpmovmskb",
    "vpsadbw",
    "vpblend",
    "vpsrl",
    "vpsll",
    "vpsra",
    "vpack",
    "vpunpck",
    "vpmadd",
    "vpmin",
    "vpmax",
    "vpabs",
    "vpsign",
    "vpavg",
    "vpmovsx",
    "vpmovzx",
    "vpalignr",
)

YMM_OR_ZMM_RE = re.compile(r"\b[yz]mm\d+\b")
# Matches both GNU objdump (`cmeq v0.2d, ...`) and Apple otool (`cmeq.2d v0, ...`, `ld1.16b { v0 }`).
NEON_INSN_RE = re.compile(
    r"\b(?:cmeq|cmgt|cmge|cmhi|cmhs|cmtst|addv|uaddlv|tbl|tbx|ld1|st1|zip1|zip2|uzp1|uzp2|bic|orr|and|eor|xtn|dup)"
    r"(?:\.[0-9]+[bhsd])?\s+(?:\{\s*)?v\d+",
)

# Every *_avx2.cc in src/ must have a paired ARM64 NEON implementation in src/.
NEON_SOURCE_MARKERS = ("<arm_neon.h>", "__aarch64__")

CORE_ADD_LIBRARY_RE = re.compile(
    r"add_library\(\s*quixote_core\s+STATIC\s+([^)]+)\)",
    re.MULTILINE,
)


@dataclass(frozen=True)
class SimdAuditReport:
    ok: bool
    status: str  # "pass" | "fail" | "unverified"
    platform_arch: str
    avx2_objects: dict[str, int]
    baseline_leaks: dict[str, int]
    symmetry_gaps: list[str]
    neon_objects: dict[str, int]
    errors: list[str]


def classify_x86_disassembly(asm: str) -> tuple[int, int]:
    """Return (avx2_count, vex_or_evex_count) from objdump -d x86-64 disassembly.

    - vex_or_evex_count catches ANY AVX/AVX2/AVX-512 instruction (including XMM-only
      instructions such as vpbroadcastq %xmm0, %xmm1) that would violate the portable
      baseline x86-64 (SSE2) ISA contract.
    - avx2_count counts only genuine AVX2 instructions (AVX2-only opcodes or 256-bit
      YMM integer vector opcodes), rejecting AVX1-only ops like vaddpd and vperm2f128.
    """
    avx2_count = 0
    vex_count = 0
    for match in X86_INSN_LINE_RE.finditer(asm):
        mnemonic = match.group(1)
        operands = match.group(2)
        if not mnemonic.startswith("v") or mnemonic in NON_AVX_V_MNEMONICS:
            continue
        vex_count += 1
        if mnemonic.startswith(AVX2_EXPLICIT_PREFIXES):
            avx2_count += 1
        elif mnemonic.startswith(AVX2_YMM_INT_PREFIXES) and YMM_OR_ZMM_RE.search(operands):
            avx2_count += 1
    return avx2_count, vex_count


def _disassemble(obj_path: Path) -> str:
    machine = platform.machine().lower()
    if machine in ("arm64", "aarch64") and platform.system() == "Darwin":
        cmd = ["otool", "-tV", str(obj_path)]
    else:
        objdump = shutil.which("objdump")
        if not objdump:
            raise FileNotFoundError("objdump not found in PATH")
        cmd = [objdump, "-d", str(obj_path)]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return proc.stdout


def _configured_core_baseline_objects(repo_root: Path) -> list[str]:
    """Read all baseline quixote_core sources from CMakeLists.txt."""
    cmake_path = repo_root / "CMakeLists.txt"
    if not cmake_path.exists():
        return []
    match = CORE_ADD_LIBRARY_RE.search(cmake_path.read_text(encoding="utf-8"))
    if not match:
        return []
    objects: list[str] = []
    for token in match.group(1).split():
        if token.startswith("src/") and token.endswith(".cc"):
            objects.append(token.removeprefix("src/") + ".o")
    return sorted(objects)


def _find_neon_pairs(repo_root: Path) -> tuple[dict[str, Path], list[str], list[str]]:
    """Map each *_avx2.cc in src/ to its paired ARM64 NEON source file."""
    src_dir = repo_root / "src"
    pairs: dict[str, Path] = {}
    gaps: list[str] = []
    errors: list[str] = []
    avx2_files = sorted(src_dir.rglob("*_avx2.cc"))
    if not avx2_files:
        errors.append("no *_avx2.cc files found in src/")
        return pairs, gaps, errors

    for avx2_file in avx2_files:
        stem = avx2_file.name.removesuffix("_avx2.cc")
        candidates = [
            avx2_file.with_name(f"{stem}_neon.cc"),
            avx2_file.with_name(f"{stem}.cc"),
            avx2_file.with_name(f"{stem}.h"),
        ]
        matched_candidate: Path | None = None
        for candidate in candidates:
            if candidate.exists():
                text = candidate.read_text(encoding="utf-8", errors="ignore")
                if all(marker in text for marker in NEON_SOURCE_MARKERS):
                    matched_candidate = candidate
                    break
        if matched_candidate is None:
            rel = avx2_file.relative_to(repo_root).as_posix()
            gaps.append(
                f"{rel}: missing paired ARM64 NEON implementation (<arm_neon.h> + __aarch64__)"
            )
        else:
            pairs[avx2_file.relative_to(src_dir).as_posix()] = matched_candidate
    return pairs, gaps, errors


def audit_source_symmetry(repo_root: Path) -> tuple[list[str], list[str]]:
    """Check that every *_avx2.cc kernel family in src/ has a matching ARM64 NEON path."""
    _, gaps, errors = _find_neon_pairs(repo_root)
    return gaps, errors


def _cmake_option_enabled(cache: str, name: str) -> bool:
    """Match CMake's if(variable) test on a cache entry."""
    match = re.search(rf"^{name}:[A-Z]+=(.*)$", cache, re.MULTILINE)
    if match is None:
        return False
    value = match[1]
    # CMake's NOTFOUND sentinel and suffix are case-sensitive.
    return (
        value.upper() not in {"", "0", "OFF", "NO", "FALSE", "N", "IGNORE"}
        and value != "NOTFOUND"
        and not value.endswith("-NOTFOUND")
    )


def audit_build_simd(repo_root: Path, build_dir: Path | None) -> SimdAuditReport:
    arch = platform.machine().lower()
    neon_pairs, gaps, errors = _find_neon_pairs(repo_root)
    avx2_objects: dict[str, int] = {}
    baseline_leaks: dict[str, int] = {}
    neon_objects: dict[str, int] = {}

    if build_dir is None:
        status = "fail" if (gaps or errors) else "unverified"
        if not gaps and not errors:
            errors.append("binary SIMD audit unverified: pass --build-dir to inspect compiled objects")
        return SimdAuditReport(
            ok=False,
            status=status,
            platform_arch=arch,
            avx2_objects=avx2_objects,
            baseline_leaks=baseline_leaks,
            symmetry_gaps=gaps,
            neon_objects=neon_objects,
            errors=errors,
        )

    core_obj_dir = build_dir / "CMakeFiles" / "quixote_core.dir" / "src"
    if not core_obj_dir.exists():
        errors.append(f"core object directory not found: {core_obj_dir}")
    else:
        cache = build_dir / "CMakeCache.txt"
        options = cache.read_text() if cache.exists() else ""
        parquet = _cmake_option_enabled(options, "QUIXOTE_BUILD_PARQUET")
        roots = [core_obj_dir]
        if parquet:
            roots.append(build_dir / "CMakeFiles" / "quixote_parquet.dir" / "src")
        objects = {obj.relative_to(root).as_posix(): obj for root in roots for obj in root.rglob("*.o")}
        present = set(objects)
        required_baseline = _configured_core_baseline_objects(repo_root)
        if not required_baseline:
            errors.append("could not determine required quixote_core objects from CMakeLists.txt")
        for req_base in required_baseline:
            if req_base not in present:
                errors.append(f"missing required baseline object: {req_base}")

        required_neon_objects: set[str] = set()
        for avx2_rel, neon_src in neon_pairs.items():
            if avx2_rel.startswith("parquet/") and not parquet:
                continue
            if arch in ("x86_64", "amd64"):
                req_avx2 = avx2_rel + ".o"
                if req_avx2 not in present:
                    errors.append(f"missing required AVX2 object: {req_avx2}")
            elif arch in ("aarch64", "arm64") and neon_src.suffix == ".cc":
                req_neon = neon_src.relative_to(repo_root / "src").as_posix() + ".o"
                required_neon_objects.add(req_neon)
                if req_neon not in present:
                    errors.append(f"missing required ARM64 NEON object: {req_neon}")

        for rel, obj in sorted(objects.items()):
            asm = _disassemble(obj)
            if arch in ("x86_64", "amd64"):
                avx2_hits, vex_hits = classify_x86_disassembly(asm)
                if rel.endswith("_avx2.cc.o"):
                    avx2_objects[rel] = avx2_hits
                    if avx2_hits == 0:
                        errors.append(f"{rel}: expected AVX2 instructions, found 0")
                else:
                    if vex_hits > 0:
                        baseline_leaks[rel] = vex_hits
                        errors.append(
                            f"{rel}: baseline object contains {vex_hits} VEX/EVEX AVX instructions "
                            "(violates portable x86-64 SSE2 baseline)"
                        )
            elif arch in ("aarch64", "arm64"):
                neon_hits = len(NEON_INSN_RE.findall(asm))
                if neon_hits > 0 or rel in required_neon_objects:
                    neon_objects[rel] = neon_hits
                if rel in required_neon_objects and neon_hits == 0:
                    errors.append(f"{rel}: expected ARM64 NEON instructions, found 0")

        if arch in ("aarch64", "arm64") and not required_neon_objects:
            errors.append("no required ARM64 NEON objects identified")

    ok = not gaps and not errors
    return SimdAuditReport(
        ok=ok,
        status="pass" if ok else "fail",
        platform_arch=arch,
        avx2_objects=avx2_objects,
        baseline_leaks=baseline_leaks,
        symmetry_gaps=gaps,
        neon_objects=neon_objects,
        errors=errors,
    )


def main() -> None:
    import argparse
    import json
    import sys
    from dataclasses import asdict

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--build-dir", type=Path, required=True)
    args = parser.parse_args()
    report = audit_build_simd(args.repo_root.resolve(), args.build_dir.resolve())
    print(json.dumps(asdict(report), indent=2))
    if not report.ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
