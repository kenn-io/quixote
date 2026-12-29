"""Check callers against the installed public typing surface, including failures."""
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]


def test_query_typing():
    checked = subprocess.run(["ty", "check", "--python", sys.executable, str(ROOT / "tests/typing/usage.py"),
                              "--error-on-warning"], capture_output=True, text=True)
    assert checked.returncode == 0, checked.stdout + checked.stderr


@pytest.mark.parametrize(("call", "diagnostic"), [
    ('qe.Runtime(cpu_threads="four")', 'invalid-argument-type'),
    ('qe.lit(object())', 'invalid-argument-type'),
    ('qe.col("x") - object()', 'unsupported-operator'),
    ('qe.col("x") & 1', 'unsupported-operator'),
    ('qe.col("x") | 2.0', 'unsupported-operator'),
    ('qe.Session(qe.Runtime()).from_arrow(object()).filter(qe.col("x") != object())',
     'invalid-argument-type'),
    ('qe.Session(qe.Runtime()).from_arrow(object()).limit("2")', 'invalid-argument-type'),
    ('qe.col("x").alias(12)', 'invalid-argument-type'),
    ('qe.col("x").first()', 'missing-argument'),
    ('qe.col("x").slice(1, 2)', 'missing-attribute'),
    ('list(qe.col("x"))', 'invalid-argument-type'),
    ('qe.Session(qe.Runtime()).scan_parquet(b"data.parquet")', 'invalid-argument-type'),
])
def test_query_typing_rejects_wrong_inputs(tmp_path, call, diagnostic):
    script = tmp_path / "wrong.py"
    script.write_text("import quixote as qe\n" + call + "\n")
    checked = subprocess.run(["ty", "check", "--python", sys.executable, str(script), "--error-on-warning"],
                             capture_output=True, text=True)
    assert checked.returncode != 0
    assert diagnostic in checked.stdout, checked.stdout + checked.stderr
