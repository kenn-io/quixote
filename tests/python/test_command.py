"""The command `quixote` of the package. tests/native/command_test.cc runs the same program in all its ways."""
import json
import os
from pathlib import Path
import shlex
import shutil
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


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_the_examples_of_the_guide(tmp_path):
    examples = next(path for folder in Path(__file__).resolve().parents if (path := folder / "examples/command").is_dir())
    shutil.copytree(examples, tmp_path, dirs_exist_ok=True)
    for name in ("write", "read", "session", "jsonl", "csv"):
        # Without a shell: Windows has none, and that of macOS drops the variables that say where a library is.
        program, *arguments = shlex.split((examples / f"{name}.sh").read_text())
        output = arguments[-1] if ">" in arguments else None
        result = subprocess.run([sys.executable, "-m", "quixote._command", *(arguments[:-2] if output else arguments)], cwd=tmp_path, capture_output=True,
                                encoding="utf-8")
        assert (program, result.returncode, result.stderr) == ("quixote", 0, ""), name
        if output:
            (tmp_path / output).write_text(result.stdout)
        else:
            assert result.stdout == ((examples / f"{name}.txt").read_text() if name != "write" else ""), name
    assert (tmp_path / "orders.csv").read_text() == "region,amount\nwest,75\nnorth,80\nnorth,120\n"


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no such signals")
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
