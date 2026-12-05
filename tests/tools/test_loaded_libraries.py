"""Dependency probes must observe a library actually loaded by this process."""
import ctypes
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys


def test_observes_new_library_with_spaces_in_path(tmp_path):
    root = Path(__file__).resolve().parents[2]
    loaded = runpy.run_path(str(root / "scripts/loaded_libraries.py"))["loaded_libraries"]
    source = tmp_path / "probe.c"
    export = "__declspec(dllexport) " if sys.platform == "win32" else ""
    source.write_text(f"{export}int quixote_probe(void) {{ return 7; }}\n")
    suffix = ".dylib" if sys.platform == "darwin" else ".dll" if sys.platform == "win32" else ".so"
    library = tmp_path / f"new library{suffix}"
    assert os.path.normcase(str(library.resolve())) not in {
        os.path.normcase(str(Path(path).resolve())) for path in loaded()
    }
    if sys.platform == "win32":
        compiler = shutil.which("clang-cl") or str(root / "prefix/llvm/bin/clang-cl.exe")
        command = [str(compiler), "/LD", str(source), f"/Fe:{library}"]
        subprocess.run(command, cwd=tmp_path, check=True)
    else:
        cache = shutil.which("ccache") or str(root / "prefix/ccache/ccache")
        command = [str(cache), "cc", "-dynamiclib" if sys.platform == "darwin" else "-shared",
                   "-fPIC", str(source), "-o", str(library)]
        if sys.platform == "linux":
            command += ["-B" + str(root / "prefix/mold/bin"), "-fuse-ld=mold"]
        subprocess.run(command, check=True, env=os.environ | {"CCACHE_MAXSIZE": "8GiB"})
    owner = ctypes.CDLL(str(library))
    assert owner.quixote_probe() == 7
    assert os.path.normcase(str(library.resolve())) in {
        os.path.normcase(str(Path(path).resolve())) for path in loaded()
    }
