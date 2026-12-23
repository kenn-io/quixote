"""The release entry point rejects missing inputs before creating build output."""
from pathlib import Path
import re
import runpy
import subprocess
import sys
import tomllib


def test_missing_sdist_does_not_create_output(tmp_path):
    root = Path(__file__).resolve().parents[2]
    result = subprocess.run([
        "uv", "run", "--no-project", "--python", sys.executable, "python",
        str(root / "scripts/build_wheels.py"), "--sdist", str(tmp_path / "missing.tar.gz"),
        "--output-dir", str(tmp_path / "output"),
    ], cwd=tmp_path, capture_output=True, text=True, timeout=30)
    assert result.returncode == 2
    assert "source distribution" in result.stderr
    assert not (tmp_path / "output").exists()


def test_every_python_version_list_matches_the_expected_wheels():
    root = Path(__file__).resolve().parents[2]
    expected = [abi.removeprefix("cp3") for abi in
                runpy.run_path(str(root / "scripts/wheel_manifest.py"))["EXPECTED_ABIS"]]
    config = tomllib.loads((root / "pyproject.toml").read_text())
    classifiers = "\n".join(config["project"]["classifiers"])
    assert re.findall(r"Python :: 3\.(\d+)$", classifiers, re.MULTILINE) == expected
    build = config["tool"]["cibuildwheel"]["build"]
    assert re.match(r"cp3\{([\d,]+)\}-", build)[1].split(",") == expected
    workflow = (root / ".github/workflows/wheels.yml").read_text()
    # macOS and Windows each install the interpreters, then loop over them.
    lists = re.findall(r"(?:--no-bin|for version in)((?: 3\.\d+\.\d+){2,})", workflow)
    assert len(lists) == 4
    for versions in lists:
        assert [version.split(".")[1] for version in versions.split()] == expected
