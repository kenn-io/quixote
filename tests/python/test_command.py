"""The command `quixote` of the package. tests/native/command_test.cc runs the same program in all its ways."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

import quixote


def call(*arguments: str, input: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-m", "quixote._command", *arguments], input=input, capture_output=True, encoding="utf-8")


def test_it_runs_statements_and_says_how_they_ended(tmp_path):
    result = call("--format", "jsonl", "CREATE TABLE t AS SELECT 'üñ' AS a", "-", input="SELECT a, 1 AS b FROM t")
    assert (result.returncode, result.stderr) == (0, "")
    assert json.loads(result.stdout) == {"a": "üñ", "b": 1}
    assert call("--version").stdout == f"quixote {quixote.__version__}\n"
    failed = call("SELECT 1 AS a; SELECT b")
    assert failed.returncode == 1 and failed.stdout == "a\n-\n1\n" and "unknown column: b" in failed.stderr
    missing = call(str(tmp_path / "größe.sql"))
    assert missing.returncode == 2 and "größe.sql" in missing.stderr


@pytest.mark.skipif(os.name != "posix", reason="Windows has no such signals")
def test_ctrl_c_and_a_closed_pipe_end_it_as_a_program_and_not_as_python():
    for number, name in ((2, "SIGINT"), (13, "SIGPIPE")):
        with subprocess.Popen([sys.executable, "-m", "quixote._command", "SELECT range AS a FROM range(1000000000000)"],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
            assert process.stdout.read(1) and process.stderr
            if name == "SIGINT":
                process.send_signal(number)
                while process.stdout.read(1 << 16):
                    pass
            process.stdout.close()
            assert process.stderr.read() == b""
        assert process.returncode == -number
