#!/usr/bin/env -S uv run --no-sync python
"""Run clang-tidy's bugprone-use-after-move check on changed C++ files under src/ and python/."""
from __future__ import annotations

import argparse
import concurrent.futures
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

SOURCE_SUFFIXES = {".cc", ".cpp", ".cxx"}
HEADER_SUFFIXES = {".h", ".hpp", ".hh"}
INCLUDE_RE = re.compile(r'^\s*#\s*include\s*"([^"]+)"', re.MULTILINE)


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def compiled_units(build_dir: Path, root: Path) -> list[Path]:
    """Return sorted C++ source files under src/ and python/ from compile_commands.json."""
    database = build_dir / "compile_commands.json"
    if not database.is_file():
        raise FileNotFoundError(f"missing compilation database: {database}")
    units = json.loads(database.read_text(encoding="utf-8"))
    roots = (root / "src", root / "python")
    found = {
        Path(unit["file"]).resolve()
        for unit in units
        if any(Path(unit["file"]).resolve().is_relative_to(base) for base in roots)
    }
    return sorted(found)


def changed_paths(root: Path, base: str) -> list[Path]:
    # Prefer the merge-base diff on local branches; fall back to a two-tree diff
    # on shallow CI checkouts where HEAD is already a merge commit.
    merge_base = subprocess.run(
        ["git", "-C", str(root), "merge-base", base, "HEAD"],
        capture_output=True,
        text=True,
    )
    diff_range = [f"{base}...HEAD"] if merge_base.returncode == 0 else [base, "HEAD"]
    result = subprocess.run(
        ["git", "-C", str(root), "diff", "--name-only", "--diff-filter=ACMR", *diff_range],
        check=True,
        capture_output=True,
        text=True,
    )
    return [(root / line).resolve() for line in result.stdout.splitlines() if line.strip()]


def select_targets(
    candidates: list[Path],
    units: list[Path],
    root: Path,
    *,
    max_header_includers: int = 8,
) -> tuple[list[Path], list[Path]]:
    """Map changed source and header files to compiled units and headers to filter."""
    unit_set = set(units)
    selected: set[Path] = set()
    headers: list[Path] = []
    header_roots = (root / "src", root / "include", root / "python")

    for path in candidates:
        resolved = path.resolve()
        if resolved in unit_set:
            selected.add(resolved)
        elif resolved.suffix in HEADER_SUFFIXES and resolved.is_file() and any(
            resolved.is_relative_to(base) for base in header_roots
        ):
            headers.append(resolved)

    if headers:
        include_index: dict[str, list[Path]] = {}
        for unit in units:
            try:
                text = unit.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            for inc in INCLUDE_RE.findall(text):
                include_index.setdefault(Path(inc).name, []).append(unit)
                include_index.setdefault(inc, []).append(unit)

        for header in headers:
            rel_keys = [header.name]
            for base in header_roots:
                if header.is_relative_to(base):
                    rel_keys.insert(0, header.relative_to(base).as_posix())
            matches: list[Path] = []
            seen: set[Path] = set()
            # Prefer a sibling source file with the same stem first.
            for suffix in SOURCE_SUFFIXES:
                sibling = header.with_suffix(suffix)
                if sibling in unit_set and sibling not in seen:
                    matches.append(sibling)
                    seen.add(sibling)
            for key in rel_keys:
                for unit in include_index.get(key, ()):
                    if unit not in seen:
                        matches.append(unit)
                        seen.add(unit)
            for unit in matches[:max_header_includers]:
                selected.add(unit)

    return sorted(selected), sorted(set(headers))


def build_command(
    clang_tidy: str,
    build_dir: Path,
    source: Path,
    headers: list[Path],
) -> list[str]:
    command = [
        clang_tidy,
        "-p",
        str(build_dir),
        "-checks=-*,bugprone-use-after-move",
        "-warnings-as-errors=bugprone-use-after-move",
    ]
    if headers:
        pattern = "|".join(re.escape(str(header)) for header in headers)
        command.append(f"-header-filter=^({pattern})$")
    command.append(str(source))
    return command


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", required=True, type=Path, help="CMake build directory with compile_commands.json")
    parser.add_argument("--base", help="Git ref to diff against HEAD for changed files")
    parser.add_argument("--clang-tidy", default=None, help="Path to clang-tidy binary")
    parser.add_argument("--jobs", type=int, default=4, help="Parallel clang-tidy workers")
    parser.add_argument("--list-only", action="store_true", help="Print selected source files without running clang-tidy")
    parser.add_argument("files", nargs="*", type=Path, help="Explicit files to check (default: all under src/ and python/)")
    args = parser.parse_args(argv)

    root = repo_root()
    build_dir = args.build_dir.resolve()
    units = compiled_units(build_dir, root)

    if args.base and args.files:
        parser.error("pass either --base or explicit files, not both")
    if args.base:
        candidates = changed_paths(root, args.base)
        targets, headers = select_targets(candidates, units, root)
    elif args.files:
        targets, headers = select_targets([p.resolve() for p in args.files], units, root)
    else:
        targets, headers = units, []

    if args.list_only:
        for target in targets:
            rel = target.relative_to(root) if target.is_relative_to(root) else target
            print(rel)
        return 0

    if not targets:
        print("No changed C++ files under src/ or python/ to check.", flush=True)
        return 0

    clang_tidy = args.clang_tidy or shutil.which("clang-tidy")
    if not clang_tidy:
        print("error: clang-tidy not found on PATH", file=sys.stderr)
        return 2

    print(f"Checking {len(targets)} file(s) with bugprone-use-after-move...", flush=True)

    def run_one(source: Path) -> tuple[Path, int, str, str]:
        command = build_command(clang_tidy, build_dir, source, headers)
        result = subprocess.run(command, capture_output=True, text=True)
        return source, result.returncode, result.stdout, result.stderr

    failed = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, args.jobs)) as pool:
        for source, rc, stdout, stderr in pool.map(run_one, targets):
            rel = source.relative_to(root) if source.is_relative_to(root) else source
            if rc != 0:
                failed += 1
                print(f"FAIL {rel}", file=sys.stderr)
                if stdout.strip():
                    print(stdout.rstrip(), file=sys.stderr)
                if stderr.strip():
                    print(stderr.rstrip(), file=sys.stderr)
            else:
                print(f"OK {rel}", flush=True)

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
