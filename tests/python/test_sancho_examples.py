"""The programs in examples/sancho give what the documentation shows below them. Run this file to write the outputs again."""
from pathlib import Path
import runpy
import sys

import pytest

EXAMPLES = Path(__file__).resolve().parents[2] / "examples/sancho"
PROGRAMS = sorted(EXAMPLES.glob("*.sancho"))


def output(program: Path) -> str:
    """The rows of a program, or the message of one that is refused."""
    try:
        return runpy.run_path(str(EXAMPLES / "run.py"))["run"](program.read_text(encoding="utf-8")) + "\n"
    except (ValueError, TypeError, NotImplementedError) as refused:
        return f"{refused}\n"


@pytest.mark.parametrize("program", PROGRAMS, ids=lambda path: path.stem)
def test_a_program_gives_the_output_that_stands_beside_it(program: Path):
    assert output(program) == program.with_suffix(".txt").read_text(encoding="utf-8")


if __name__ == "__main__":
    for path in PROGRAMS:
        path.with_suffix(".txt").write_text(output(path), encoding="utf-8")
        print(f"{path.name}\n{path.with_suffix('.txt').read_text(encoding='utf-8')}", file=sys.stderr)
