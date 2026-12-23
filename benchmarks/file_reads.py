"""Count how often an engine opens each Parquet file and reads its footer in one query.

Our DuckDB script once read every footer twice, and only a trace showed it. The
suites run each engine once under `strace` for this (`--count-reads`), apart from
the timed runs. The runners mark the start and the end of every timed run with a
system call that does nothing.

An engine that maps files into memory does not show its reads this way, so the suites
leave out Polars and chDB.
"""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
import os
from pathlib import Path
import re

# These map files into memory, which a trace of reads does not show. ClickHouse's own client is
# left out too: it runs all executions of a query in one process, which sets no marks.
UNTRACED_ENGINES = ("polars", "chdb", "clickhouse-local", "quixote-vortex", "quixote-sql-vortex")

MARK = "/benchmark-timed-run/"
STRACE = ["strace", "-f", "-qq", "--seccomp-bpf", "-e", "signal=none",
          "-e", "trace=openat,close,lseek,read,pread64,preadv,preadv2,access,faccessat,faccessat2,newfstatat,statx,stat"]


@contextmanager
def marks(query: str) -> Iterator[None]:
    """Tell a trace where a timed run of `query` starts and ends, also if it fails."""
    tracing = "BENCHMARK_COUNT_READS" in os.environ
    if tracing:
        os.path.exists(MARK + query)
    try:
        yield
    finally:
        if tracing:
            os.path.exists(MARK + "end")


def footer_starts(files: Iterable[Path]) -> dict[str, int]:
    """The offset of each file's footer."""
    found = {}
    for path in files:
        size = path.stat().st_size
        with path.open("rb") as file:
            file.seek(size - 8)
            found[str(path.resolve())] = size - 8 - int.from_bytes(file.read(4), "little")
    return found


def count(trace: Iterable[str], footers: dict[str, int]) -> dict[str, dict[str, dict[str, int]]]:
    """Opens and footer reads per query and file, in the last timed run of each query.

    A footer read is one that includes the footer's first byte. Some engines first
    read the end of a file, to find out where the footer starts. That does not count.
    """
    unfinished: dict[str, str] = {}
    open_files: dict[int, str] = {}
    offsets: dict[int, int] = defaultdict(int)
    counts: dict[str, dict[str, dict[str, int]]] = {}
    current: dict[str, dict[str, int]] = {}  # Outside of a timed run, nobody reads this.
    for line in trace:
        thread, _, call = line.rstrip("\n").partition(" ")
        call = call.strip()
        if call.endswith("<unfinished ...>"):
            unfinished[thread] = call.removesuffix("<unfinished ...>").rstrip()
            continue
        if resumed := re.match(r"<\.\.\. \w+ resumed>(.*)", call):
            call = unfinished.pop(thread, "") + resumed[1]
        if marked := re.search(re.escape(MARK) + r"(\w+)", call):
            current = {}
            if marked[1] != "end":
                counts[marked[1]] = current
        elif opened := re.match(r'openat\([^"]*"([^"]+)".*= (\d+)$', call):
            path = os.path.realpath(opened[1])
            open_files.pop(int(opened[2]), None)
            if path in footers:
                open_files[int(opened[2])] = path
                offsets[int(opened[2])] = 0
                current.setdefault(Path(path).name, {"opens": 0, "footers": 0})["opens"] += 1
        elif closed := re.match(r"close\((\d+)", call):
            open_files.pop(int(closed[1]), None)
        elif sought := re.match(r"lseek\((\d+), .*= (\d+)$", call):
            offsets[int(sought[1])] = int(sought[2])
        elif read := re.match(r"(read|pread64|preadv2?)\((\d+),.*= (\d+)$", call):
            name, descriptor, length = read[1], int(read[2]), int(read[3])
            path = open_files.get(descriptor)
            if path is None:
                continue
            if name == "read":
                offset = offsets[descriptor]
                offsets[descriptor] += length
            else:
                flags = r", [^,]+" if name == "preadv2" else ""
                offset = int(re.search(rf", (\d+){flags}\)\s+= \d+$", call)[1])
            if offset <= footers[path] < offset + length:
                current.setdefault(Path(path).name, {"opens": 0, "footers": 0})["footers"] += 1
    return {query: dict(sorted(files.items())) for query, files in counts.items()}


def summarize(counts: dict[str, dict[str, dict[str, int]]]) -> dict:
    """The most footer reads and opens of one file in one query, and where that was."""
    worst = {kind: max(((n[kind], query, file) for query, files in counts.items() for file, n in files.items()),
                       default=(0, None, None)) for kind in ("footers", "opens")}
    return {f"most_{kind}": {"count": n, "query": query, "file": file} for kind, (n, query, file) in worst.items()}
