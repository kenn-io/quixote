"""A release check must reject an editable/source import before changing state."""
from pathlib import Path
import re
import subprocess
import sys
import tomllib


def test_repaired_wheel_check_rejects_source_import(tmp_path):
    root = Path(__file__).resolve().parents[2]
    result = subprocess.run([
        "uv", "run", "--no-project", "--python", sys.executable, "python", "-I",
        str(root / "tests/wheel/run.py"),
    ], cwd=tmp_path, capture_output=True, text=True, timeout=30)
    assert result.returncode != 0
    assert "wheel imports from the source checkout" in result.stderr
    assert not (tmp_path / "tests").exists()


def test_the_source_archive_has_the_scripts_that_the_check_runs():
    root = Path(__file__).resolve().parents[2]
    scripts = set(re.findall(r'"(scripts/\w+\.py)"', (root / "tests/wheel/run.py").read_text()))
    archive = tomllib.loads((root / "pyproject.toml").read_text())["tool"]["scikit-build"]["sdist"]["include"]
    assert "scripts/check_sql_tests.py" in scripts and {f"/{script}" for script in scripts} <= set(archive)
