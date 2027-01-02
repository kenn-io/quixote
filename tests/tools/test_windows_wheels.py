"""Windows wheel inputs and PE dependency checks must validate before release."""
import importlib.util
from pathlib import Path
import sys

import pytest


def _load_windows_wheels():
    script = Path(__file__).resolve().parents[2] / "scripts/windows_wheels.py"
    spec = importlib.util.spec_from_file_location("windows_wheels", script)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_windows_wheel_rejects_missing_interpreter(tmp_path):
    module = _load_windows_wheels()
    with pytest.raises(ValueError, match="executable Python"):
        module.validate_pythons([tmp_path / "missing.exe"], "cp314-win_amd64")


def test_windows_wheel_rejects_unsupported_identifier(tmp_path):
    module = _load_windows_wheels()
    with pytest.raises(ValueError, match="unsupported native wheel identifier"):
        module.validate_pythons([tmp_path / "python.exe"], "cp310-win_amd64")


@pytest.mark.skipif(sys.platform == "win32", reason="requires a non-Windows interpreter")
def test_windows_wheel_rejects_foreign_interpreter():
    module = _load_windows_wheels()
    with pytest.raises(ValueError, match="native Windows amd64"):
        module.validate_pythons([Path(sys.executable)], "cp314-win_amd64")


SAMPLE_OBJDUMP = """
_native.cp314-win_amd64.pyd:	file format coff-x86-64

Characteristics 0x2022
The Import Tables:
    DLL Name: KERNEL32.dll
    DLL Name: api-ms-win-crt-runtime-l1-1-0.dll
    DLL Name: api-ms-win-crt-heap-l1-1-0.dll
"""


def test_pe_dependency_check_accepts_what_windows_has():
    dlls = _load_windows_wheels().check_pe_objdump(SAMPLE_OBJDUMP)
    assert dlls == ["api-ms-win-crt-heap-l1-1-0.dll", "api-ms-win-crt-runtime-l1-1-0.dll", "kernel32.dll"]


@pytest.mark.parametrize(("output", "match"), [
    (SAMPLE_OBJDUMP.replace("coff-x86-64", "coff-arm64"), "x86-64"),
    (SAMPLE_OBJDUMP + "    DLL Name: arrow.dll\n", "unexpected PE dependency"),
    (SAMPLE_OBJDUMP + "    DLL Name: MSVCP140D.dll\n", "unexpected PE dependency"),
    # A Windows without the Visual C++ Redistributable does not have these.
    (SAMPLE_OBJDUMP + "    DLL Name: MSVCP140.dll\n", "unexpected PE dependency"),
    (SAMPLE_OBJDUMP + "    DLL Name: VCRUNTIME140_1.dll\n", "unexpected PE dependency"),
    # A program without Python could not load the driver.
    (SAMPLE_OBJDUMP + "    DLL Name: python314.dll\n", "unexpected PE dependency: python314.dll"),
    (SAMPLE_OBJDUMP + "Export Table:\n  [   0] ZSTD_compress\n", "private Parquet/Thrift/Zstandard/Brotli symbols"),
    (SAMPLE_OBJDUMP + "Export Table:\n  [   0] BrotliDecoderDecompress\n", "private Parquet/Thrift/Zstandard/Brotli symbols"),
])
def test_pe_dependency_check_rejects_bad_imports_or_arch(output, match):
    with pytest.raises(ValueError, match=match):
        _load_windows_wheels().check_pe_objdump(output)
