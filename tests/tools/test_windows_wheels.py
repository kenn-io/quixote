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


SAMPLE_NATIVE_OBJDUMP = """
_native.cp314-win_amd64.pyd:	file format coff-x86-64

Characteristics 0x2022
The Import Tables:
    DLL Name: KERNEL32.dll
    DLL Name: api-ms-win-crt-runtime-l1-1-0.dll
    DLL Name: api-ms-win-crt-heap-l1-1-0.dll
    DLL Name: python314.dll
"""

SAMPLE_ADBC_OBJDUMP = """
quixote_adbc.dll:	file format coff-x86-64

Characteristics 0x2022
The Import Tables:
    DLL Name: KERNEL32.dll
    DLL Name: api-ms-win-crt-runtime-l1-1-0.dll
"""


def test_pe_dependency_check_accepts_system_crt_and_matching_python():
    module = _load_windows_wheels()
    native_dlls = module.check_pe_objdump(SAMPLE_NATIVE_OBJDUMP, abi="cp314", expect_python=True)
    assert "python314.dll" in native_dlls
    assert "kernel32.dll" in native_dlls
    adbc_dlls = module.check_pe_objdump(SAMPLE_ADBC_OBJDUMP, abi="cp314", expect_python=False)
    assert "kernel32.dll" in adbc_dlls
    assert not any(dll.startswith("python") for dll in adbc_dlls)


@pytest.mark.parametrize(("output", "expect_python", "match"), [
    (SAMPLE_NATIVE_OBJDUMP.replace("coff-x86-64", "coff-arm64"), True, "x86-64"),
    (SAMPLE_NATIVE_OBJDUMP + "    DLL Name: arrow.dll\n", True, "unexpected PE dependency"),
    (SAMPLE_NATIVE_OBJDUMP + "    DLL Name: MSVCP140D.dll\n", True, "unexpected PE dependency"),
    # A Windows without the Visual C++ Redistributable does not have these.
    (SAMPLE_NATIVE_OBJDUMP + "    DLL Name: MSVCP140.dll\n", True, "unexpected PE dependency"),
    (SAMPLE_ADBC_OBJDUMP + "    DLL Name: VCRUNTIME140_1.dll\n", False, "unexpected PE dependency"),
    (SAMPLE_NATIVE_OBJDUMP.replace("python314.dll", "python313.dll"), True, "unexpected PE dependency"),
    (SAMPLE_ADBC_OBJDUMP + "    DLL Name: python314.dll\n", False, "unexpected PE dependency"),
    (SAMPLE_ADBC_OBJDUMP, True, "missing expected Python DLL"),
])
def test_pe_dependency_check_rejects_bad_imports_or_arch(output, expect_python, match):
    module = _load_windows_wheels()
    with pytest.raises(ValueError, match=match):
        module.check_pe_objdump(output, abi="cp314", expect_python=expect_python)
