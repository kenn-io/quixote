"""Pack the program quixote that the wheel's test has built and tried, with its licenses, as people download it."""
from __future__ import annotations

import calendar
import gzip
import io
from pathlib import Path
import tarfile
import zipfile

from wheel_manifest import require

# What the end of a wheel's name becomes in the name of the archive.
PLATFORMS = {
    "manylinux_2_28_x86_64": "linux-x86_64",
    "manylinux_2_28_aarch64": "linux-aarch64",
    "macosx_15_0_arm64": "macos-arm64",
    "win_amd64": "windows-x86_64",
}


def pack_command(output: Path) -> Path | None:
    """Of the program in `output`/evidence/command. None if it was not built, as for a single other Python."""
    folder = output / "evidence/command"
    if not folder.is_dir():
        return None
    program, = folder.iterdir()
    wheel = next(path for path in sorted(output.glob("*.whl")))
    platform, = {name for end, name in PLATFORMS.items() if end in wheel.stem.rsplit("-", 1)[-1].split(".")}
    name = f"quixote-{platform}"  # Without the version, so that there is one address for the file of the latest release.
    files = {program.name: program.read_bytes()}
    with zipfile.ZipFile(wheel) as archive:
        # Every file of an archive has the time of the wheel's, so the same program gives the same archive.
        when = archive.infolist()[0].date_time
        for member in archive.namelist():
            # The package and its licenses have other folders than an archive needs. nanobind is only in the Python module.
            if ("/licenses/" in member or member.startswith("quixote/licenses/")) and not member.endswith(("/", "nanobind.txt")):
                files["licenses/" + Path(member).name if member.startswith("quixote/") else Path(member).name] = archive.read(member)
    require({"LICENSE", "NOTICE"} <= set(files), "the wheel has no license")
    target = output / (name + (".zip" if platform.startswith("windows") else ".tar.gz"))
    if target.suffix == ".zip":
        with zipfile.ZipFile(target, "x", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
            for path, data in sorted(files.items()):
                archive.writestr(zipfile.ZipInfo(f"{name}/{path}", when), data, zipfile.ZIP_DEFLATED)
    else:
        seconds = calendar.timegm((*when, 0, 0, 0))
        with target.open("xb") as raw, gzip.GzipFile("", "wb", 9, raw, seconds) as packed, tarfile.open(fileobj=packed, mode="w") as archive:
            for path, data in sorted(files.items()):
                entry = tarfile.TarInfo(f"{name}/{path}")
                entry.size, entry.mtime, entry.mode = len(data), seconds, 0o755 if path == program.name else 0o644
                archive.addfile(entry, io.BytesIO(data))
    program.unlink()
    folder.rmdir()
    return target
