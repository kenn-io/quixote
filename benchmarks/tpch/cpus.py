"""Physical core discovery for benchmark runs. Standard library only."""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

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
