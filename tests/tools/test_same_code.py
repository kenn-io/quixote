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


WHEEL, PROGRAM = "quixote_engine-1.2.3-cp311-cp311-linux.whl", "quixote-linux-x86_64.tar.gz"


def run(folder: Path, *, library: bytes, program: bytes = b"program", engine: str = "e", other: dict | None = None, when: int = 1,
        name: str = "_native.so") -> Path:
    """The packages of one run: a wheel and the program, both with the time of the build inside."""
    target = folder / "quixote-wheels-linux/linux"
    for python, record in {"cp311-linux": {"outcome": "passed", "engine": engine}, "cp312-linux": other or {"outcome": "passed", "engine": engine}}.items():
        (target / "evidence" / python).mkdir(parents=True)
        (target / "evidence" / python / "artifact.json").write_text(json.dumps(record))
    with zipfile.ZipFile(target / WHEEL, "w") as wheel:
        wheel.writestr(zipfile.ZipInfo(f"quixote/{name}", (2027, 1, when, 0, 0, 0)), library)
        wheel.writestr("quixote/RECORD", f"time {when}")
    with tarfile.open(target / PROGRAM, "w:gz") as archive:
        member = tarfile.TarInfo("quixote-linux-x86_64/quixote")
        member.size, member.mtime = len(program), when
        archive.addfile(member, io.BytesIO(program))
    return folder


SAME, ANEW, OTHER = "the same code, byte for byte", "the same engine, linked anew (binding and program not compared)", "OTHER CODE"


@pytest.mark.parametrize(("later", "wheel", "program"), [
    ({"library": b"library"}, SAME, SAME),
    ({"library": b"brarily"}, ANEW, SAME),
    ({"library": b"library", "program": b"gramprog"}, SAME, ANEW),
    ({"library": b"brarily", "engine": "another"}, OTHER, SAME),
    ({"library": b"library", "program": b"gramprog", "engine": "another"}, SAME, OTHER),
    # Another Python has another engine, which no good run has. One that failed does not count.
    ({"library": b"brarily", "other": {"outcome": "passed", "engine": "another"}}, OTHER, SAME),
    ({"library": b"brarily", "other": {"outcome": "failed", "engine": "another"}}, ANEW, SAME),
])
def test_packages_are_compared_by_their_code(tmp_path, later, wheel, program):
    folders = run(tmp_path / "earlier", library=b"library"), run(tmp_path / "later", when=2, **later)
    result = subprocess.run([sys.executable, "-I", SCRIPT, *folders], capture_output=True, text=True)
    answers = {line.split()[-1]: line.rsplit(maxsplit=1)[0] for line in result.stdout.splitlines()}
    assert answers == {WHEEL: wheel, PROGRAM: program} and result.stderr == "" and result.returncode == (OTHER in answers.values())


def test_the_time_of_a_build_for_windows_is_no_difference_and_any_other_byte_is(tmp_path):
    windows = "_native.cp311-win_amd64.pyd"

    def library(time: bytes, code: bytes) -> bytes:
        return b"MZ".ljust(0x3C, b"\0") + (0x40).to_bytes(4, "little") + b"PE\0\0" + b"\x64\x86\x01\0" + time + code

    earlier = run(tmp_path / "earlier", library=library(b"1111", b"code"), name=windows)
    for folder, code, says in (("same", b"code", SAME), ("other", b"kode", OTHER)):
        later = run(tmp_path / folder, library=library(b"2222", code), engine="another", when=2, name=windows)
        result = subprocess.run([sys.executable, "-I", SCRIPT, earlier, later], capture_output=True, text=True)
        assert says in next(line for line in result.stdout.splitlines() if WHEEL in line), folder


def test_a_package_of_one_run_only_and_no_package_at_all_are_faults(tmp_path):
    earlier, later = run(tmp_path / "earlier", library=b"library"), run(tmp_path / "later", library=b"library")
    next(earlier.glob("*/*/*.whl")).unlink()
    result = subprocess.run([sys.executable, "-I", SCRIPT, earlier, later], capture_output=True, text=True)
    assert result.returncode == 1 and "ONLY IN ONE RUN" in result.stdout
    (tmp_path / "empty").mkdir()
    assert subprocess.run([sys.executable, "-I", SCRIPT, tmp_path / "empty", tmp_path / "empty"]).returncode == 1
