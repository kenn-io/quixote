"""The recipes of the sanitizer job have to name the native tests that CMake registers. The runner stops before the first
test if they do not. The full recipe only runs on main and for a label, so a missing line would be noticed too late."""
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tomllib

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def registered(tmp_path_factory):
    """Each native test with the target that it runs, configured as in .github/workflows/sanitizers.yml."""
    if not sys.platform.startswith("linux") or not all(map(shutil.which, ("cmake", "ctest", "ninja", "gcc", "g++"))):
        pytest.skip("requires Linux, CMake, Ninja and GCC")
    build = tmp_path_factory.mktemp("asan")
    subprocess.run(["cmake", "--preset", "asan", "-DQUIXOTE_BUILD_PARQUET=ON", "-DQUIXOTE_CONSUMER_PARQUET=ON", "-B", build],
                   cwd=ROOT, check=True, capture_output=True, text=True)
    listed = subprocess.run(["ctest", "--test-dir", build, "--show-only=json-v1"], check=True, capture_output=True, text=True)
    # CTest does not tell the program of a test before it is built. The file that CMake writes for it does, with quotes
    # or brackets around the names. It only serves the message.
    files = "".join(file.read_text() for file in build.rglob("CTestTestfile.cmake"))
    programs = dict(re.findall(r'^add_test\((?:"|\[=*\[)?([^\s"\]]+)(?:"|\]=*\])? (?:"|\[=*\[)?([^"\]]+)', files, re.M))
    tests = [test["name"] for test in json.loads(listed.stdout)["tests"]]
    assert tests
    return {test: Path(programs.get(test, "<program>")).name for test in tests}


@pytest.mark.parametrize("recipe", ["standalone", "sanitize-inputs"])
def test_a_recipe_names_the_native_tests_that_cmake_registers(registered, recipe):
    path = ROOT / "tests/qualification" / f"{recipe}.toml"
    ctest = tomllib.loads(path.read_text())["ctest"]
    # The runner fills in paths with $name, so the file has two dollar signs for one.
    only = re.compile(ctest.get("include_regex", "").replace("$$", "$"))
    expected = {test: target for test, target in registered.items() if only.search(test)}
    named = {test for tests in ctest["targets"].values() for test in tests}
    groups = tuple(name[:-1] for name in named if name.endswith("*"))
    missing = [f'{target} = ["{test}"]' for test, target in expected.items() if test not in named and not (groups and test.startswith(groups))]
    assert not missing, f"add to [ctest.targets] of {path.relative_to(ROOT)}"
    gone = sorted(name for name in named if name not in expected and not (name.endswith("*") and any(test.startswith(name[:-1]) for test in expected)))
    assert not gone, f"remove from [ctest.targets] of {path.relative_to(ROOT)}, or register again"
