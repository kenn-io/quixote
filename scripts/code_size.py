"""Say where the machine code of a build comes from: by part of Quixote, by source file, and by function with all its instances.

  uv run --no-sync python scripts/code_size.py build/dev
  uv run --no-sync python scripts/code_size.py build/after --against build/before

Takes build directories on Linux. The library to look at is that of the ADBC driver, which has the whole engine. It says how
large each function is, and the object files say where it is from. An inline function or a template can be in several of them.
"""
from __future__ import annotations

import argparse
from collections import Counter
from functools import cache
from pathlib import Path
import re
import subprocess

# The first pattern that fits the path of a source file decides.
PARTS = [
    ("vendored code", r"^(third_party|src/vendor)/"),
    ("SQL", r"^src/sql/"),
    ("Sancho", r"^src/sancho/"),
    ("Parquet", r"^src/parquet/"),
    ("Arrow and ADBC", r"^src/(interchange|adbc|arrow)/"),
    ("joins", r"^src/(join|pair_filter|runtime_filter|swiss_table|timeseries/)"),
    ("plans of queries", r"^src/(query|expression|composed_reductions|column_pruning|filter_pushdown|struct_fields|late_overflow|semi_joins|distinct_(steps|join)|shared_subplan|known_totals|needed_parts|set_ops|series|one_row|table_source|profile)"),
    ("groupings", r"^src/(grouping|group_|radix_group|distinct_group|small_keys|key_runs|stored_rows|kernels_group)"),
    ("sorts and windows", r"^src/(sort|merge_parts|run_writer|restored_order|window|quantile|collected)"),
    ("other", r"^src/(pipeline|runtime|memory|batch|page_heap|spill|thread_pool|waiting_threads|error|value|stack_guard|host_defaults|iterate|cancel_token|active_statement)"),
    ("kernels", r"^src/"),
    ("C++ library and start", r""),
]


def part_of(source: str) -> str:
    return next(part for part, pattern in PARTS if re.search(pattern, source))


@cache
def family(name: str) -> str:
    """A readable name without the types of a template, arguments, lambdas and what the compiler has made of it."""
    name = re.sub(r" \[clone .*", "", name).replace("(anonymous namespace)::", "").replace("operator()", "operator{}")
    name = re.sub(r"operator(<=>|<<|>>|<=|>=|->\*?|<|>)", "operator{}", name)
    while (shorter := re.sub(r"<[^<>]*>", "", name.replace("->", "{}"))) != name:
        name = shorter
    return re.sub(r"decltype ?\(.*?\) ", "", name).split("(")[0].split("::{lambda")[0].split(" ")[-1]


def symbols(path: Path) -> list[tuple[str, int, str]]:
    """Address, size and name of each function."""
    lines = subprocess.run(["nm", "-S", "--defined-only", str(path)], capture_output=True, text=True, check=True).stdout.splitlines()
    fields = [line.split(" ", 3) for line in lines]
    return [(f[0], int(f[1], 16), f[3]) for f in fields if len(f) == 4 and f[2] in "tTwWiu"]


def read(build: Path) -> dict[str, Counter[str]]:
    """Bytes of code by part, file and function."""
    library = build / "libquixote_adbc.so"
    if not library.exists() or not (functions := list({address: (size, name) for address, size, name in symbols(library)}.values())):
        raise SystemExit(f"{library} is missing or has no symbols: build quixote_adbc_shared, and do not strip it")
    files = {}
    for path in sorted(build.rglob("*.o")):
        source = re.sub(r"^.*?CMakeFiles/[^/]+\.dir/", "", str(path.relative_to(build)).removesuffix(".o"))
        for _, size, name in symbols(path):
            files.setdefault((name, size), source)
            files.setdefault(name, source)
    readable = subprocess.run(["c++filt"], input="\n".join(name for _, name in functions), capture_output=True, text=True, check=True).stdout.splitlines()
    sizes: dict[str, Counter[str]] = {"part": Counter(), "file": Counter(), "function": Counter()}
    for (size, name), text in zip(functions, readable, strict=True):
        source = files.get((name, size)) or files.get(name, "")
        for kind, key in (("part", part_of(source)), ("file", source or "(none)"), ("function", family(text))):
            sizes[kind][key] += size
    return sizes


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("build", type=Path)
    parser.add_argument("--against", type=Path, help="An older build. Then the largest changes come first")
    parser.add_argument("--top", type=int, default=20, help="How many files and functions to show")
    args = parser.parse_args()
    now, before = read(args.build), read(args.against) if args.against else None
    for kind, sizes in now.items():
        old = before[kind] if before else Counter()
        print(f"\n{'KB':>9}{'change':>9}  {kind}" if before else f"\n{'KB':>9}  {kind}")
        if kind == "part":
            sizes["all code"], old["all code"] = sizes.total(), old.total()
        for name in sorted(sizes | old, key=lambda n: -abs(sizes[n] - old[n]))[:None if kind == "part" else args.top]:
            print(f"{sizes[name] / 1000:9.1f}{f'{(sizes[name] - old[name]) / 1000:+9.1f}' if before else ''}  {name}")


if __name__ == "__main__":
    main()
