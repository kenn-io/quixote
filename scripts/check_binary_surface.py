#!/usr/bin/env -S uv run --no-sync python
"""Check shared library dependencies and private symbol visibility of built Quixote binaries."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

PRIVATE_SYMBOL_MARKERS = (
    "N6apache6thrift",
    "quixote_thrift",
    "parquet_format",
    " ZSTD_",
    " _ZSTD_",
    "Brotli",
)

FORBIDDEN_LIBRARIES = (
    "libarrow",
    "libparquet",
    "libthrift",
    "libboost",
    "libzstd",
    "libbrotli",
    "libsnappy",
    "liblz4",
    "libtbb",
)

ALLOWED_LINUX_PREFIXES = (
    "ld-linux-",
    "libatomic.so.",
    "libc.so.",
    "libdl.so.",
    "libgcc_s.so.",
    "libm.so.",
    "libpthread.so.",
    "librt.so.",
    "libstdc++.so.",
)

NEEDED_RE = re.compile(r"\(NEEDED\)\s+Shared library:\s+\[([^\]]+)\]")
OTOOL_DEP_RE = re.compile(r"^\s+(\S+)\s+\(compatibility version ")


def find_private_symbols(symbol_output: str) -> list[str]:
    """Return lines from nm/dyld_info/objdump output that expose or import private symbols."""
    hits = []
    for line in symbol_output.splitlines():
        if any(marker in line for marker in PRIVATE_SYMBOL_MARKERS):
            hits.append(line.strip())
    return hits


def check_linux_dependencies(
    readelf_output: str,
    ldd_output: str,
    *,
    allow_tbb: bool = False,
) -> list[str]:
    """Validate DT_NEEDED entries and resolved ldd dependencies on Linux."""
    if "not found" in ldd_output:
        raise ValueError("binary has an unresolved shared library dependency")

    needed = NEEDED_RE.findall(readelf_output)
    if not needed:
        raise ValueError("no DT_NEEDED shared libraries reported by readelf")

    forbidden = [lib for lib in FORBIDDEN_LIBRARIES if not (allow_tbb and lib == "libtbb")]
    for lib in forbidden:
        if lib in ldd_output or any(entry.startswith(lib) for entry in needed):
            raise ValueError(f"binary has a forbidden shared library dependency: {lib}")

    allowed = ALLOWED_LINUX_PREFIXES + (("libtbb.so.",) if allow_tbb else ())
    for entry in needed:
        if not entry.startswith(allowed):
            raise ValueError(f"binary has an unexpected DT_NEEDED dependency: {entry}")

    if allow_tbb and not any(entry.startswith("libtbb.so.") for entry in needed):
        raise ValueError("binary built with TBB does not depend on libtbb")

    return sorted(needed)


def check_macos_dependencies(
    otool_output: str,
    binary_name: str,
    *,
    allow_tbb: bool = False,
) -> list[str]:
    """Validate shared library dependencies reported by otool -L on macOS."""
    if "not found" in otool_output:
        raise ValueError("binary has an unresolved shared library dependency")

    deps = []
    for line in otool_output.splitlines():
        match = OTOOL_DEP_RE.match(line)
        if not match:
            continue
        dep = match.group(1)
        # Dylibs list their own LC_ID_DYLIB install name as the first entry.
        if Path(dep).name == binary_name:
            continue
        deps.append(dep)

    if not deps:
        raise ValueError("no shared library dependencies reported by otool")

    forbidden = [lib for lib in FORBIDDEN_LIBRARIES if not (allow_tbb and lib == "libtbb")]
    for dep in deps:
        name = Path(dep).name
        for lib in forbidden:
            if name.startswith(lib):
                raise ValueError(f"binary has a forbidden shared library dependency: {dep}")
        if allow_tbb and name.startswith("libtbb."):
            continue
        if not dep.startswith(("/usr/lib/", "/System/Library/")):
            raise ValueError(f"binary has an unexpected macOS dependency: {dep}")

    if allow_tbb and not any(Path(dep).name.startswith("libtbb.") for dep in deps):
        raise ValueError("binary built with TBB does not depend on libtbb")

    return sorted(deps)


def check_private_symbols(symbol_output: str, binary: Path | str) -> None:
    hits = find_private_symbols(symbol_output)
    if hits:
        sample = "; ".join(hits[:5])
        raise ValueError(
            f"{binary} exposes or imports private Parquet/Thrift/Zstandard/Brotli symbols: {sample}"
        )


def verify_binary(binary: Path, *, allow_tbb: bool = False, env: dict[str, str] | None = None) -> list[str]:
    """Verify dependencies and private symbol hiding for a built Linux or macOS binary."""
    binary = Path(binary).resolve()
    run_env = os.environ.copy() if env is None else env
    if sys.platform == "linux":
        readelf = subprocess.check_output(["readelf", "-d", str(binary)], text=True, env=run_env)
        ldd = subprocess.check_output(["ldd", str(binary)], text=True, env=run_env)
        deps = check_linux_dependencies(readelf, ldd, allow_tbb=allow_tbb)
        symbols = subprocess.check_output(["nm", "-D", str(binary)], text=True, env=run_env)
        check_private_symbols(symbols, binary)
        return deps
    if sys.platform == "darwin":
        otool = subprocess.check_output(["otool", "-L", str(binary)], text=True, env=run_env)
        deps = check_macos_dependencies(otool, binary.name, allow_tbb=allow_tbb)
        symbols = subprocess.check_output(["dyld_info", "-exports", "-imports", str(binary)], text=True, env=run_env)
        check_private_symbols(symbols, binary)
        return deps
    raise NotImplementedError(f"unsupported platform for binary surface check: {sys.platform}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-tbb", action="store_true", help="Allow and require a shared libtbb dependency")
    parser.add_argument("binaries", nargs="+", type=Path, help="ELF or Mach-O binaries to inspect")
    args = parser.parse_args(argv)
    for binary in args.binaries:
        deps = verify_binary(binary, allow_tbb=args.allow_tbb)
        print(f"OK {binary}: {', '.join(deps)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
