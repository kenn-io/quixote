"""Physical core discovery for benchmark runs. Standard library only."""
from __future__ import annotations

import os
from pathlib import Path
import resource
import subprocess
import sys
import time

SYSFS = Path("/sys/devices/system")


def _cpu_list(text: str) -> list[int]:
    cpus: list[int] = []
    for part in text.strip().split(","):
        if "-" in part:
            lo, hi = part.split("-")
            cpus.extend(range(int(lo), int(hi) + 1))
        elif part:
            cpus.append(int(part))
    return cpus


def _allowed_cpus() -> set[int] | None:
    if hasattr(os, "sched_getaffinity"):
        return set(os.sched_getaffinity(0))
    return None


def physical_cores(node: int) -> list[int]:
    """One allowed logical CPU per physical core on a Linux NUMA node, in CPU order."""
    allowed = _allowed_cpus()
    cores = []
    for cpu in _cpu_list((SYSFS / "node" / f"node{node}" / "cpulist").read_text()):
        if allowed is not None and cpu not in allowed:
            continue
        siblings = _cpu_list((SYSFS / "cpu" / f"cpu{cpu}" / "topology" / "thread_siblings_list").read_text())
        permitted = [s for s in siblings if allowed is None or s in allowed]
        if permitted and cpu == min(permitted):
            cores.append(cpu)
    return cores


def with_siblings(cpus: list[int]) -> list[int]:
    """`cpus` plus every hardware thread that shares a physical core with one of them."""
    found = set(cpus)
    for cpu in cpus:
        try:
            found.update(_cpu_list((SYSFS / "cpu" / f"cpu{cpu}" / "topology" / "thread_siblings_list").read_text()))
        except OSError:
            continue
    return sorted(found)


def allowed_cpus() -> list[int]:
    """The logical CPUs this process may run on, or none where the platform does not say."""
    return sorted(_allowed_cpus() or ())


def core_count(node: int = 0) -> int:
    """Physical cores available to one run: one NUMA node on Linux, performance cores on macOS."""
    if sys.platform == "linux" and (SYSFS / "node" / f"node{node}").exists():
        cores = physical_cores(node)
        if cores:
            return len(cores)
    if sys.platform == "darwin":
        for key in ("hw.perflevel0.physicalcpu", "hw.physicalcpu"):
            out = subprocess.run(["sysctl", "-n", key], capture_output=True, text=True)
            if out.returncode == 0 and out.stdout.strip().isdigit():
                return int(out.stdout.strip())
    allowed = _allowed_cpus()
    return len(allowed) if allowed else (os.cpu_count() or 1)


def default_thread_counts(cores: int) -> list[int]:
    """Powers of two up to `cores`, plus `cores` itself, largest first."""
    counts = {cores}
    n = 1
    while n < cores:
        counts.add(n)
        n *= 2
    return sorted(counts, reverse=True)


def monitored_cpus(pinned: list[int]) -> list[int]:
    """The logical CPUs whose load can slow a run.

    A run shares its physical cores with their other hardware threads, whether or
    not the process may run on them. An unpinned run may use any CPU the process
    is allowed.
    """
    return with_siblings(pinned or allowed_cpus())


def busy_cpu_seconds(cpus: list[int], stat_path: Path = Path("/proc/stat")) -> float | None:
    """CPU seconds spent running anything on `cpus` since boot, or on every CPU when the list is empty."""
    try:
        lines = stat_path.read_text().splitlines()
    except OSError:
        return None
    wanted = {f"cpu{c}" for c in cpus}
    ticks = 0
    for line in lines:
        fields = line.split()
        if not fields or not fields[0].startswith("cpu") or fields[0] == "cpu":
            continue
        if wanted and fields[0] not in wanted:
            continue
        user, nice, system, _idle, _iowait, irq, softirq, steal = (int(x) for x in fields[1:9])
        ticks += user + nice + system + irq + softirq + steal
    return ticks / os.sysconf("SC_CLK_TCK")


def background_cpus(cpus: list[int], interval: float = 1.0) -> float | None:
    """Average number of busy CPUs among `cpus` over `interval` seconds, measured while idle."""
    before = busy_cpu_seconds(cpus)
    if before is None:
        return None
    time.sleep(interval)
    after = busy_cpu_seconds(cpus)
    if after is None:
        return None
    return round((after - before) / interval, 2)


def wait_until_quiet(cpus: list[int], limit: float | None, timeout: float) -> float | None:
    """Return the background load before a run, waiting for it to fall to `limit` when one is set."""
    deadline = time.monotonic() + timeout
    while True:
        busy = background_cpus(cpus)
        if busy is None or limit is None or busy <= limit:
            return busy
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"other processes keep {busy} of the benchmark's CPUs busy (limit {limit}); "
                "wait for the machine to go quiet or raise --max-background-cpus"
            )
        time.sleep(4.0)


def children_cpu_seconds() -> float:
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime
