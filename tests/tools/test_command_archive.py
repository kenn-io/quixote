"""The archives of the program quixote that a release has."""
import importlib.util
from pathlib import Path
import tarfile
import zipfile

import pytest


@pytest.fixture
def tool(monkeypatch):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(root / "scripts"))
    spec = importlib.util.spec_from_file_location("command_archive", root / "scripts/command_archive.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def built(folder: Path, tag: str, program: str | None) -> Path:
    """What the build of the wheels for one system leaves."""
    folder.mkdir()
    for abi in ("cp311", "cp314"):
        with zipfile.ZipFile(folder / f"quixote_engine-1.2.3-{abi}-{abi}-{tag}.whl", "w") as wheel:
            for name in ("quixote/_native.so", "quixote/licenses/", "quixote/licenses/zstd-LICENSE.txt", "quixote/licenses/nanobind.txt",
                         "quixote_engine-1.2.3.dist-info/licenses/LICENSE", "quixote_engine-1.2.3.dist-info/licenses/NOTICE"):
                wheel.writestr(zipfile.ZipInfo(name, (2027, 1, 2, 3, 4, 6)), name)
    if program:
        (folder / "evidence/command").mkdir(parents=True)
        (folder / "evidence/command" / program).write_bytes(b"program")
    return folder


@pytest.mark.parametrize(("tag", "program", "name"), [
    ("manylinux_2_27_x86_64.manylinux_2_28_x86_64", "quixote", "quixote-linux-x86_64"),
    ("manylinux_2_28_aarch64", "quixote", "quixote-linux-aarch64"),
    ("macosx_15_0_arm64", "quixote", "quixote-macos-arm64"),
    ("win_amd64", "quixote.exe", "quixote-windows-x86_64"),
])
def test_an_archive_has_the_program_and_its_licenses(tool, tmp_path, tag, program, name):
    archives = []
    for folder in ("first", "second"):
        output = built(tmp_path / folder, tag, program)
        archives.append(tool.pack_command(output))
        assert not (output / "evidence/command").exists()
    archive = archives[0]
    expected = {f"{name}/{path}" for path in (program, "LICENSE", "NOTICE", "licenses/zstd-LICENSE.txt")}
    if program.endswith(".exe"):
        assert archive.name == name + ".zip"
        with zipfile.ZipFile(archive) as content:
            assert set(content.namelist()) == expected and content.read(f"{name}/{program}") == b"program"
    else:
        assert archive.name == name + ".tar.gz"
        with tarfile.open(archive) as content:
            assert set(content.getnames()) == expected and content.extractfile(f"{name}/{program}").read() == b"program"
            assert {member.name for member in content if member.mode & 0o111} == {f"{name}/{program}"}
    # The same program is the same file, whenever it was packed.
    assert archives[0].read_bytes() == archives[1].read_bytes()


def test_without_a_program_there_is_no_archive(tool, tmp_path):
    output = built(tmp_path / "output", "manylinux_2_28_x86_64", None)
    before = sorted(output.iterdir())
    assert tool.pack_command(output) is None and sorted(output.iterdir()) == before
