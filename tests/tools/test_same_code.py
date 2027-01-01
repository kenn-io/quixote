"""Whether two builds of one commit hold the same code, which a release asks before it is measured with one and published with the other."""
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import zipfile

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/release/same_code.py"


def run(folder: Path, *, library: bytes, program: bytes = b"program", engine: str = "e", when: int = 1) -> Path:
    """The packages of one run: a wheel and the program, both with the time of the build inside."""
    target = folder / "quixote-wheels-linux/linux"
    (target / "evidence/cp311-linux").mkdir(parents=True)
    (target / "evidence/cp311-linux/artifact.json").write_text(json.dumps({"engine": engine}))
    with zipfile.ZipFile(target / "quixote_engine-1.2.3-cp311-cp311-linux.whl", "w") as wheel:
        wheel.writestr(zipfile.ZipInfo("quixote/_native.so", (2027, 1, when, 0, 0, 0)), library)
        wheel.writestr("quixote/RECORD", f"time {when}")
    with tarfile.open(target / "quixote-linux-x86_64.tar.gz", "w:gz") as archive:
        member = tarfile.TarInfo("quixote-linux-x86_64/quixote")
        member.size, member.mtime = len(program), when
        archive.addfile(member, io.BytesIO(program))
    return folder


@pytest.mark.parametrize(("later", "code", "says"), [
    ({"library": b"library"}, 0, "byte for byte"),
    ({"library": b"brarily"}, 0, "linked anew"),
    ({"library": b"brarily", "engine": "another"}, 1, "OTHER CODE"),
    ({"library": b"library", "program": b"gramprog", "engine": "another"}, 1, "OTHER CODE"),
])
def test_packages_are_compared_by_their_code(tmp_path, later, code, says):
    folders = run(tmp_path / "earlier", library=b"library"), run(tmp_path / "later", when=2, **later)
    result = subprocess.run([sys.executable, "-I", SCRIPT, *folders], capture_output=True, text=True)
    assert (result.returncode, result.stderr) == (code, "") and says in result.stdout and len(result.stdout.splitlines()) == 2


def test_a_package_of_one_run_only_and_no_package_at_all_are_faults(tmp_path):
    earlier, later = run(tmp_path / "earlier", library=b"library"), run(tmp_path / "later", library=b"library")
    next(earlier.glob("*/*/*.whl")).unlink()
    result = subprocess.run([sys.executable, "-I", SCRIPT, earlier, later], capture_output=True, text=True)
    assert result.returncode == 1 and "ONLY IN ONE RUN" in result.stdout
    (tmp_path / "empty").mkdir()
    assert subprocess.run([sys.executable, "-I", SCRIPT, tmp_path / "empty", tmp_path / "empty"]).returncode == 1
