# /// script
# requires-python = ">=3.11"
# ///
"""Put the 154 files of the taxi benchmark and the list of zones into one directory, unchanged.

  uv run --no-project benchmarks/taxi/prepare.py build/taxi-data --raw-dir path/to/files
  uv run --no-project benchmarks/taxi/prepare.py build/taxi-data --download

`files.json` has the size and the SHA-256 of each file, and only these files are taken. A second
run goes on where the first one stopped. The trips are 14.6 GB.

New York's Taxi and Limousine Commission publishes the files at https://www.nyc.gov/tlc. Its server
refuses addresses that ask for several files at once or in quick succession, so --download takes
one at a time, waits between them and stops at the first refusal. If you have the files on another
machine, --from takes them from there, in the same directories as on the original server.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SOURCE = "https://d37ci6vzurychx.cloudfront.net"
ZONES = "taxi_zone_lookup.csv"
FILES = json.loads(Path(__file__).with_name("files.json").read_text(encoding="utf-8"))


def place(directory: Path, name: str) -> Path:
    return directory / name if name == ZONES else directory / "trips" / name


def _intact(path: Path, file: dict) -> bool:
    if not path.is_file() or path.stat().st_size != file["bytes"]:
        return False
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest() == file["sha256"]


def damaged(directory: Path, files: list[dict]) -> list[str]:
    """The files that are missing or differ, and those that do not belong here."""
    with ThreadPoolExecutor(8) as pool:
        intact = pool.map(lambda file: _intact(place(directory, file["name"]), file), files)
        wrong = [file["name"] for file, good in zip(files, intact, strict=True) if not good]
    known = {file["name"] for file in files}
    return wrong + sorted(path.name for path in (directory / "trips").glob("*") if path.name not in known)


def _download(url: str, target: Path) -> None:
    request = urllib.request.Request(url, headers={"User-Agent": "quixote-benchmarks/1.0"})
    with urllib.request.urlopen(request, timeout=120) as response, target.open("wb") as out:
        shutil.copyfileobj(response, out, 1 << 20)


def prepare(directory: Path, files: list[dict], *, raw_dir: Path | None, source: str | None, pause: float) -> None:
    (directory / "trips").mkdir(parents=True, exist_ok=True)
    wrong = damaged(directory, files)
    if strays := set(wrong) - {file["name"] for file in files}:
        raise SystemExit(f"{directory} has files that do not belong there: {', '.join(sorted(strays))}")
    for file in files:
        name = file["name"]
        if name not in wrong:
            continue
        part = directory / f"{name}.part"
        try:
            if raw_dir is not None and (raw_dir / name).is_file():
                shutil.copyfile(raw_dir / name, part)
            elif source is not None:
                _download(f"{source.rstrip('/')}/{'misc' if name == ZONES else 'trip-data'}/{name}", part)
                time.sleep(pause)
            else:
                raise SystemExit(f"{name} is missing. Name a directory that has it with --raw-dir, or use --download")
            if not _intact(part, file):
                raise SystemExit(f"{name} is not the file that files.json describes")
            part.replace(place(directory, name))
        finally:
            part.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--raw-dir", type=Path, help="a directory that already has the files")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--download", action="store_const", const=SOURCE, dest="source", help="from the original server")
    source.add_argument("--from", dest="source", metavar="URL", help="from another server with the same directories")
    args = parser.parse_args(argv)
    prepare(
        args.directory, FILES, raw_dir=args.raw_dir, source=args.source, pause=6 if args.source == SOURCE else 0
    )
    print(f"{args.directory}: {len(FILES)} files, {sum(file['bytes'] for file in FILES) / 1e9:.1f} GB")


if __name__ == "__main__":
    sys.exit(main())
