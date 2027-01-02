"""same_code.py EARLIER LATER: whether the packages of two runs hold the same code. Each is a folder with the packages of one run.

Two builds of one commit never give the same files, because a package has the times of its build inside. What counts is the library or
the program in it. Those can differ as well: the order of the functions in the Linux packages depends on the processor that built
them (see scripts/link_start_first.py). Then the object files of the engine tell, whose hash lies beside the packages. There is no such
hash for the binding to Python and the program's own few files, so the answer says that nobody has compared these. Both runs have to be
of one commit, which publish_check.sh asks for.

It ends with 1 if something holds other code, or is in one of the folders only.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tarfile
import zipfile

CODE = (".so", ".dylib", ".pyd", ".dll", ".exe", "/quixote")


def packages(folder: Path) -> dict[str, Path]:
    return {path.name: path for end in ("*.whl", "quixote-*.tar.gz", "quixote-*.zip") for path in folder.glob(f"quixote-wheels-*/*/{end}")}


def without_time(data: bytes) -> bytes:
    """A program or library for Windows has the time of its build in the header, in the four bytes of TimeDateStamp."""
    if data[:2] != b"MZ":
        return data
    at = int.from_bytes(data[0x3C:0x40], "little")
    return data[: at + 8] + bytes(4) + data[at + 12 :] if data[at : at + 4] == b"PE\0\0" else data


def code(path: Path) -> dict[str, bytes]:
    """The libraries or the program in a package."""
    if path.suffix == ".gz":
        with tarfile.open(path) as archive:
            return {member.name: archive.extractfile(member).read() for member in archive if member.isfile() and member.name.endswith(CODE)}
    with zipfile.ZipFile(path) as archive:
        return {name: without_time(archive.read(name)) for name in archive.namelist() if name.endswith(CODE)}


def engine(path: Path) -> str | None:
    """The hash of the engine's object files, if all packages of this system that passed their tests have the same."""
    records = [json.loads(record.read_text()) for record in path.parent.glob("evidence/*/artifact.json")]
    hashes = {record.get("engine") for record in records if record["outcome"] == "passed"}
    return hashes.pop() if len(hashes) == 1 else None


def compare(earlier: Path, later: Path) -> str:
    old, new = code(earlier), code(later)
    if not new or old.keys() != new.keys():
        return "OTHER FILES"
    if old == new:
        return "the same code, byte for byte"
    hashes = engine(earlier), engine(later)
    return "the same engine, linked anew (binding and program not compared)" if hashes[0] and hashes[0] == hashes[1] else "OTHER CODE"


def main() -> int:
    earlier, later = (packages(Path(folder)) for folder in sys.argv[1:3])
    answers = {name: compare(earlier[name], later[name]) if name in earlier and name in later else "ONLY IN ONE RUN" for name in sorted(earlier | later)}
    for name, answer in answers.items():
        print(f"{answer:64} {name}")
    return int(not answers or any(answer.isupper() for answer in answers.values()))


if __name__ == "__main__":
    sys.exit(main())
