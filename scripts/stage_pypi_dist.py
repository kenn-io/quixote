#!/usr/bin/env python3
"""Verify a release candidate bundle and stage its sdist and wheels for PyPI upload."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import sys


def _expected_cells() -> set[tuple[str, str]]:
    manifest_path = Path(__file__).resolve().with_name("wheel_manifest.py")
    spec = importlib.util.spec_from_file_location("_quixote_wheel_manifest", manifest_path)
    if spec is None or spec.loader is None:
        raise ValueError(f"unable to load wheel manifest module: {manifest_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return set(module.EXPECTED_CELLS)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_checksums(candidate: Path) -> None:
    sums_path = candidate / "SHA256SUMS"
    if not sums_path.is_file():
        raise ValueError(f"missing checksum file: {sums_path}")
    recorded: dict[str, str] = {}
    for line in sums_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        expected, rel = line.split("  ", 1)
        recorded[rel] = expected
    if not recorded:
        raise ValueError("SHA256SUMS is empty")
    actual_files = {
        path.relative_to(candidate).as_posix()
        for path in candidate.rglob("*")
        if path.is_file() and path.name != "SHA256SUMS"
    }
    if set(recorded) != actual_files:
        raise ValueError("SHA256SUMS file list does not match candidate contents")
    for rel, expected in sorted(recorded.items()):
        got = sha256_file(candidate / rel)
        if got != expected:
            raise ValueError(f"checksum mismatch for {rel}: expected {expected}, got {got}")


def stage_pypi_dist(
    candidate: Path,
    output: Path,
    *,
    revision: str,
    tag: str | None = None,
) -> list[Path]:
    candidate = candidate.resolve()
    output = output.resolve()
    if output.exists():
        raise FileExistsError(f"output directory already exists: {output}")

    verify_checksums(candidate)

    qualification = json.loads((candidate / "qualification.json").read_text(encoding="utf-8"))
    manifest = json.loads((candidate / "wheel-manifest.json").read_text(encoding="utf-8"))

    if qualification.get("revision") != revision:
        raise ValueError(
            f"candidate revision {qualification.get('revision')!r} does not match expected {revision!r}"
        )
    version = manifest.get("version")
    if not version or qualification.get("version") != version:
        raise ValueError("qualification.json and wheel-manifest.json versions disagree")
    if tag is not None and tag != f"v{version}":
        raise ValueError(f"tag {tag!r} does not match package version {version!r} (expected 'v{version}')")

    source_info = manifest["source"]
    if qualification.get("source") != source_info:
        raise ValueError("qualification.json and wheel-manifest.json source metadata disagree")
    source_path = candidate / source_info["name"]
    if not source_path.is_file() or sha256_file(source_path) != source_info["sha256"]:
        raise ValueError(f"source archive missing or hash mismatch: {source_info['name']}")

    cells = manifest.get("cells") or []
    expected_cells = _expected_cells()
    if len(cells) != len(expected_cells):
        raise ValueError(
            f"expected {len(expected_cells)} wheels in wheel-manifest.json, found {len(cells)}"
        )

    wheel_paths: list[Path] = []
    seen_wheels: set[str] = set()
    seen_cells: set[tuple[str, str]] = set()
    for cell in cells:
        pair = (cell["abi"], cell["platform"])
        if pair not in expected_cells or pair in seen_cells:
            raise ValueError(f"unexpected or duplicate cell in manifest: {pair}")
        seen_cells.add(pair)
        wheel_name = cell["wheel"]
        if wheel_name in seen_wheels:
            raise ValueError(f"duplicate wheel in manifest: {wheel_name}")
        seen_wheels.add(wheel_name)
        matches = [
            path
            for path in (candidate / "wheels").rglob(wheel_name)
            if path.is_file() and "evidence" not in path.relative_to(candidate / "wheels").parts
        ]
        if len(matches) != 1:
            raise ValueError(f"expected exactly one copy of wheel {wheel_name}, found {len(matches)}")
        wheel_path = matches[0]
        if sha256_file(wheel_path) != cell["sha256"]:
            raise ValueError(f"wheel hash mismatch: {wheel_name}")
        wheel_paths.append(wheel_path)
    if seen_cells != expected_cells:
        raise ValueError(f"missing wheel cells in manifest: {sorted(expected_cells - seen_cells)}")

    output.mkdir(parents=True, exist_ok=False)
    staged: list[Path] = []
    for artifact in [source_path, *sorted(wheel_paths, key=lambda p: p.name)]:
        dest = output / artifact.name
        shutil.copy2(artifact, dest)
        staged.append(dest)
    return staged


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=Path, required=True, help="Downloaded quixote-alpha-candidate directory")
    parser.add_argument("--output", type=Path, required=True, help="New directory for PyPI upload distributions")
    parser.add_argument("--revision", required=True, help="Expected Git commit SHA")
    parser.add_argument("--tag", default=None, help="Optional Git tag (must equal v<version>)")
    args = parser.parse_args(argv)
    try:
        staged = stage_pypi_dist(args.candidate, args.output, revision=args.revision, tag=args.tag)
    except (ValueError, OSError, KeyError, json.JSONDecodeError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    for path in staged:
        print(path.name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
