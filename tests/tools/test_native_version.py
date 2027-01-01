"""Direct CMake and wheel builds must share the declared release identity."""
from pathlib import Path
import shutil
import subprocess
import sys


def test_direct_cmake_keeps_prerelease_and_derives_numeric_package_version(tmp_path):
    root = Path(__file__).resolve().parents[2]
    source = tmp_path / "source"
    source.mkdir()
    for name in ["cmake", "include", "src", "third_party", "python"]:
        shutil.copytree(root / name, source / name,
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    (source / "pyproject.toml").write_text('[project]\nversion = "2.3.4rc2"\n')
    (source / "CMakeLists.txt").write_text((root / "CMakeLists.txt").read_text() + f'''
add_executable(version_probe "{root / 'tests/tools/version_probe.cc'}")
target_compile_definitions(version_probe PRIVATE
  $<TARGET_PROPERTY:_native,COMPILE_DEFINITIONS>
  QUIXOTE_TEST_CMAKE_VERSION="${{PROJECT_VERSION}}")
''')
    build = tmp_path / "build"
    ccache = shutil.which("ccache")
    flags = [f"-DCMAKE_{language}_COMPILER_LAUNCHER={ccache};max_size=8GiB;compiler_check=content"
             for language in ["C", "CXX"]]
    if sys.platform == "linux":
        mold = Path(shutil.which("ld.mold"))
        flags.append(f"-DCMAKE_EXE_LINKER_FLAGS=-B{mold.parent} -fuse-ld=mold")
    subprocess.run(["cmake", "-S", source, "-B", build, "-G", "Ninja",
                    "-DQUIXOTE_BUILD_PYTHON=ON", "-DBUILD_TESTING=OFF",
                    f"-DPython_EXECUTABLE={sys.executable}", *flags], check=True, capture_output=True)
    subprocess.run(["cmake", "--build", build, "--target", "version_probe"],
                   check=True, capture_output=True)
    assert subprocess.check_output([build / "version_probe"], text=True) == "2.3.4rc2 2.3.4\n"
