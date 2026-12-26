"""The commands in our documentation still fit the scripts that they call. A renamed option should stop here, and not at a reader."""
from __future__ import annotations

import argparse
from itertools import takewhile
from pathlib import Path
import re
import runpy
import shlex
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
BLOCK = re.compile(r"^ *```sh\n(.*?)^ *```", re.DOTALL | re.MULTILINE)
CALL = re.compile(r"(?<!\S)((?:benchmarks|scripts)/\S+\.py)(?!\S)(.*)")
SHELL = {">", "|", "&&", "||", ";", "&"}  # After one of these, the words are not for the script.


def commands(text: str) -> list[tuple[str, list[str]]]:
    """Each call of a script of ours in the shell blocks of a page, with its arguments."""
    lines = "".join(BLOCK.findall(text)).replace("\\\n", " ").splitlines()
    return [(call[1], list(takewhile(lambda word: word not in SHELL, shlex.split(call[2], comments=True))))
            for line in lines if not line.startswith("#") and (call := CALL.search(line))]


def documented() -> list:
    pages = subprocess.run(["git", "ls-files", "*.md"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
    # The notes of a finished study have the commands of its time, and the pages of others have their own scripts.
    pages = [page for page in pages if not page.startswith(("benchmarks/experiments/", "third_party/"))]
    return [pytest.param(script, arguments, id=f"{page}: {script} {' '.join(arguments)}"[:120])
            for page in pages for script, arguments in commands((ROOT / page).read_text(encoding="utf-8"))]


class Parsed(BaseException):
    """The script has accepted its arguments. It must not start its work."""


def parse(script: str, arguments: list[str], monkeypatch, directory: Path) -> None:
    """Run the script in `directory`, as far as its arguments. They may name folders in build/ that have to be there."""
    for path in (argument.rpartition("=")[2] for argument in arguments):
        if path.startswith("build/"):
            (directory / path).mkdir(parents=True, exist_ok=True)
    accept = argparse.ArgumentParser.parse_args

    def parse_args(self, args=None, namespace=None):
        accept(self, args, namespace)
        raise Parsed

    monkeypatch.setattr(argparse.ArgumentParser, "parse_args", parse_args)
    monkeypatch.setattr(sys, "argv", [script, *arguments])
    monkeypatch.syspath_prepend(str((ROOT / script).parent))
    monkeypatch.chdir(directory)
    runpy.run_path(str(ROOT / script), run_name="__main__")


def test_a_call_is_found_with_all_its_arguments():
    page = 'Text with benchmarks/no.py --x.\n\n```sh\n# benchmarks/no.py\nuv run --no-sync python benchmarks/a.py \\\n  --x "1 2" <file> > out.json\ncmake --build b\n```\n'
    assert commands(page) == [("benchmarks/a.py", ["--x", "1 2", "<file>"])]


@pytest.mark.parametrize("script, arguments", documented())
def test_a_documented_command_is_accepted(script: str, arguments: list[str], monkeypatch, tmp_path: Path):
    with pytest.raises(Parsed):
        parse(script, arguments, monkeypatch, tmp_path)
