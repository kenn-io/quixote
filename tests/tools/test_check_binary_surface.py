"""Tests for scripts/check_binary_surface.py."""
from __future__ import annotations

import importlib.util
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/check_binary_surface.py"


def load_module():
    spec = importlib.util.spec_from_file_location("check_binary_surface", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


LINUX_READELF = """
Dynamic section at offset 0x1000 contains 20 entries:
  Tag        Type                         Name/Value
 0x0000000000000001 (NEEDED)             Shared library: [libstdc++.so.6]
 0x0000000000000001 (NEEDED)             Shared library: [libm.so.6]
 0x0000000000000001 (NEEDED)             Shared library: [libgcc_s.so.1]
 0x0000000000000001 (NEEDED)             Shared library: [libc.so.6]
"""

LINUX_LDD = """
	linux-vdso.so.1 (0x00007fff12345000)
	libstdc++.so.6 => /lib/x86_64-linux-gnu/libstdc++.so.6 (0x00007f0000000000)
	libm.so.6 => /lib/x86_64-linux-gnu/libm.so.6 (0x00007f0000100000)
	libgcc_s.so.1 => /lib/x86_64-linux-gnu/libgcc_s.so.1 (0x00007f0000200000)
	libc.so.6 => /lib/x86_64-linux-gnu/libc.so.6 (0x00007f0000300000)
	/lib64/ld-linux-x86-64.so.2 (0x00007f0000400000)
"""

MACOS_OTOOL = """_native.cpython-314-darwin.so:
	/usr/lib/libc++.1.dylib (compatibility version 1.0.0, current version 1800.101.0)
	/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1351.0.0)
"""


def test_linux_dependencies_accept_portable_system_libraries():
    mod = load_module()
    deps = mod.check_linux_dependencies(LINUX_READELF, LINUX_LDD)
    assert deps == ["libc.so.6", "libgcc_s.so.1", "libm.so.6", "libstdc++.so.6"]


@pytest.mark.parametrize(("readelf", "ldd", "allow_tbb", "match"), [
    (LINUX_READELF, LINUX_LDD + "\tlibfoo.so => not found\n", False, "unresolved"),
    (LINUX_READELF + " 0x1 (NEEDED) Shared library: [libarrow.so.2000]\n", LINUX_LDD, False, "forbidden"),
    (LINUX_READELF + " 0x1 (NEEDED) Shared library: [libzstd.so.1]\n", LINUX_LDD, False, "forbidden"),
    (LINUX_READELF + " 0x1 (NEEDED) Shared library: [libtbb.so.12]\n", LINUX_LDD, False, "forbidden"),
    (LINUX_READELF + " 0x1 (NEEDED) Shared library: [libpython3.14.so.1.0]\n", LINUX_LDD, False, "unexpected"),
    (LINUX_READELF, LINUX_LDD, True, "does not depend on libtbb"),
])
def test_linux_dependencies_reject_forbidden_or_unexpected_libraries(readelf, ldd, allow_tbb, match):
    mod = load_module()
    with pytest.raises(ValueError, match=match):
        mod.check_linux_dependencies(readelf, ldd, allow_tbb=allow_tbb)


def test_linux_dependencies_allow_tbb_when_requested():
    mod = load_module()
    readelf = LINUX_READELF + " 0x0000000000000001 (NEEDED)             Shared library: [libtbb.so.12]\n"
    ldd = LINUX_LDD + "\tlibtbb.so.12 => /opt/tbb/libtbb.so.12 (0x00007f0000500000)\n"
    assert "libtbb.so.12" in mod.check_linux_dependencies(readelf, ldd, allow_tbb=True)


def test_macos_dependencies_accept_system_libraries_and_reject_unexpected():
    mod = load_module()
    deps = mod.check_macos_dependencies(MACOS_OTOOL, "_native.cpython-314-darwin.so")
    assert deps == ["/usr/lib/libSystem.B.dylib", "/usr/lib/libc++.1.dylib"]

    with pytest.raises(ValueError, match="forbidden"):
        mod.check_macos_dependencies(
            MACOS_OTOOL + "\t/opt/homebrew/lib/libzstd.1.dylib (compatibility version 1.0.0, current version 1.5.0)\n",
            "_native.cpython-314-darwin.so",
        )
    with pytest.raises(ValueError, match="unexpected"):
        mod.check_macos_dependencies(
            MACOS_OTOOL + "\t/opt/homebrew/lib/libfoo.1.dylib (compatibility version 1.0.0, current version 1.0.0)\n",
            "_native.cpython-314-darwin.so",
        )


@pytest.mark.parametrize("line", [
    "0000000000123456 T _ZN6apache6thrift8protocol10TProtocolE",
    "0000000000123456 T quixote_thrift_read",
    "0000000000123456 T _ZN14parquet_format12FileMetaDataE",
    "0000000000123456 T ZSTD_decompress",
    "0x00012345 _ZSTD_compress",
    "0000000000123456 T BrotliDecoderDecompress",
])
def test_private_symbol_check_catches_leaked_symbols(line):
    mod = load_module()
    with pytest.raises(ValueError, match="private Parquet/Thrift/Zstandard/Brotli symbols"):
        mod.check_private_symbols(f"0000000000001000 T PyInit__native\n{line}\n", "_native.so")


def test_private_symbol_check_allows_clean_exports():
    mod = load_module()
    mod.check_private_symbols("0000000000001000 T PyInit__native\n0000000000002000 T AdbcDriverInit\n", "_native.so")


@pytest.mark.skipif(sys.platform != "linux", reason="inspects compiled ELF shared object on Linux")
def test_verify_binary_catches_real_exported_private_symbol_in_elf(tmp_path):
    compiler = shutil.which("gcc") or shutil.which("cc")
    if not compiler:
        pytest.skip("C compiler not on PATH")
    mod = load_module()

    clean_c = tmp_path / "clean.c"
    clean_so = tmp_path / "clean.so"
    clean_c.write_text("#include <stdio.h>\nint quixote_public_entry(void) { return puts(\"ok\"); }\n", encoding="utf-8")
    subprocess.run([compiler, "-shared", "-fPIC", str(clean_c), "-o", str(clean_so)], check=True)
    deps = mod.verify_binary(clean_so)
    assert any(d.startswith("libc.so.") for d in deps)

    leaky_c = tmp_path / "leaky.c"
    leaky_so = tmp_path / "leaky.so"
    leaky_c.write_text("#include <stdio.h>\nint ZSTD_compress(void) { return puts(\"leak\"); }\n", encoding="utf-8")
    subprocess.run([compiler, "-shared", "-fPIC", str(leaky_c), "-o", str(leaky_so)], check=True)
    with pytest.raises(ValueError, match="private Parquet/Thrift/Zstandard/Brotli symbols"):
        mod.verify_binary(leaky_so)
