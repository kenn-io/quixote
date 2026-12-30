"""What the loader of an ARM system looks at, for each library in the wheels and the SDK for Linux on ARM.

arm_files.py WHEELS SDK   needs readelf. The memory pages of some systems have 64 KiB, so the parts of a library have to be laid out for them.
"""
from __future__ import annotations

from pathlib import Path
import re
import subprocess
import sys
import tempfile
import zipfile

LIBRARIES = {
    "ld-linux-aarch64.so.1", "libc.so.6", "libdl.so.2", "libgcc_s.so.1", "libm.so.6", "libpthread.so.0", "librt.so.1", "libstdc++.so.6",
}
PYTHONS = [f"cp3{minor}" for minor in range(11, 16)]


def readelf(option: str, file: Path) -> str:
    return subprocess.run(["readelf", option, file], capture_output=True, text=True, check=True).stdout


def problems(library: Path) -> list[str]:
    parts = [int(line.split()[-1], 16) for line in readelf("-lW", library).splitlines() if line.split()[:1] == ["LOAD"]]
    glibc = [tuple(map(int, version.split("."))) for version in re.findall(r"GLIBC_(\d+\.\d+)", readelf("-VW", library))]
    others = set(re.findall(r"NEEDED.*\[(.+?)\]", readelf("-dW", library))) - LIBRARIES
    found = []
    if "AArch64" not in readelf("-hW", library):
        found.append("is not for ARM")
    if not parts or min(parts) < 0x10000:
        found.append("is not laid out for pages of 64 KiB")
    if glibc and max(glibc) > (2, 28):
        found.append("needs glibc " + ".".join(map(str, max(glibc))))
    if others:
        found.append("needs " + " ".join(sorted(others)))
    return found


def main(wheels: Path, sdk: Path) -> int:
    bad = 0

    def report(name: str, found: list[str]) -> None:
        nonlocal bad
        bad += bool(found)
        print("FAIL" if found else "ok  ", name, *found)

    names = sorted(file.name for file in wheels.glob("*.whl"))
    expected = [f"-{python}-{python}-manylinux_2_28_aarch64.whl" for python in PYTHONS]
    right = len(names) == len(expected) and all(name.endswith(end) for name, end in zip(names, expected))
    report("the names of the wheels", [] if right else names or ["no wheel"])
    with tempfile.TemporaryDirectory() as folder:
        for name in names:
            with zipfile.ZipFile(wheels / name) as wheel:
                libraries = [file for file in wheel.namelist() if ".so" in Path(file).name]
                report(f"{name}: number of libraries", [] if libraries else ["none"])
                for library in libraries:
                    report(f"{name}: {library}", problems(Path(wheel.extract(library, Path(folder, name)))))
    installed = [file for file in sdk.rglob("*") if "relocated-parquet" in file.parts and file.is_file() and (file.suffix == ".a" or ".so" in file.name)]
    report("SDK: number of libraries", [] if installed else ["none"])
    for library in installed:
        machines = set(re.findall(r"Machine:\s+(\S+)", readelf("-hW", library)))
        report(f"SDK: {library.name}", [] if machines == {"AArch64"} else ["is for " + (" ".join(machines) or "nothing")])
    return int(bad > 0)


if __name__ == "__main__":
    sys.exit(main(*map(Path, sys.argv[1:])))
