"""Physical cores, load and turns for benchmark runs. Standard library only."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import IO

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


def equal_cores(cpus: list[int], at_least: int) -> list[int]:
    """The largest group of `cpus` with the same top speed, as some processors have fast and slow cores.

    All of them if that group has fewer than `at_least`, or if the platform does not say.
    """
    groups: dict[str, list[int]] = {}
    for cpu in cpus:
        try:
            speed = (SYSFS / "cpu" / f"cpu{cpu}" / "cpufreq" / "cpuinfo_max_freq").read_text()
        except OSError:
            return cpus
        groups.setdefault(speed, []).append(cpu)
    largest = max(groups.values(), key=len, default=[])
    return largest if len(largest) >= at_least else cpus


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


def socket_cpus(pinned: list[int]) -> list[int]:
    """Every logical CPU of the sockets that a run uses, or as `monitored_cpus` where the host does not say.

    The cores of a socket share its memory and its last cache. With 16 threads copying memory on
    other cores of the socket, ClickBench took 7% longer on 16 cores of an EPYC 7763. Copies on the
    other socket changed nothing.
    """
    def package(cpu: int) -> str:
        return (SYSFS / "cpu" / f"cpu{cpu}" / "topology" / "physical_package_id").read_text().strip()

    watched = monitored_cpus(pinned)
    try:
        used = {package(cpu) for cpu in watched}
        present = [int(path.name[3:]) for path in (SYSFS / "cpu").glob("cpu[0-9]*")]
        return sorted(cpu for cpu in present if package(cpu) in used)
    except (OSError, ValueError):  # A CPU that is offline has no package.
        return watched


def _macos_ticks() -> list[int] | None:
    """Clock ticks of all CPUs since boot for programs, the system, and programs with a low priority."""
    import ctypes

    system = ctypes.CDLL(None)
    system.mach_host_self.restype = ctypes.c_uint
    ticks = (ctypes.c_uint * 4)()  # In this order: user, system, idle, nice.
    host_cpu_load_info, count = 3, ctypes.c_uint(len(ticks))
    if system.host_statistics(ctypes.c_uint(system.mach_host_self()), host_cpu_load_info, ticks, ctypes.byref(count)):
        return None
    return [ticks[0], ticks[1], ticks[3]]


def _macos_others() -> dict[int, float]:
    """CPU seconds so far of each process on macOS that is not this one, or started by it.

    The system's own counter does not do for a query. While all cores work it moves about once a second,
    by up to 15 CPU seconds, and most of these belong to other queries than the one beside it.
    """
    listed = subprocess.run(["/bin/ps", "-Axo", "pid=,ppid=,time="], capture_output=True, text=True, check=True).stdout
    parents, seconds = {}, {}
    for line in listed.splitlines():
        pid, parent, spent = line.split()
        parents[int(pid)], seconds[int(pid)] = int(parent), 0.0
        for part in spent.replace("-", ":").split(":"):
            seconds[int(pid)] = seconds[int(pid)] * 60 + float(part)

    def is_ours(pid: int) -> bool:
        while pid in parents and pid != os.getpid():
            pid = parents[pid]
        return pid == os.getpid()

    return {pid: spent for pid, spent in seconds.items() if not is_ours(pid)}


def busy_cpu_seconds(cpus: list[int], stat_path: Path = Path("/proc/stat")) -> float | None:
    """CPU seconds spent running anything on `cpus` since boot, or on every CPU when the list is empty.

    macOS says it only for all of them. None where the system does not say.
    """
    try:
        lines = stat_path.read_text().splitlines()
    except OSError:
        busy = _macos_ticks() if sys.platform == "darwin" and not cpus else None
        return sum(busy) / os.sysconf("SC_CLK_TCK") if busy else None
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
    import resource  # Not on Windows, where the runners work and the suites do not.

    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def _own_cpu_seconds() -> float:
    """CPU time of this process and of the clients it ran to completion."""
    return time.process_time() + children_cpu_seconds()


class Turns:
    """Share a host with other benchmarks, query by query, through a locked file.

    The suite takes the lock before it starts an engine and hands it over, and the
    lock stays taken until the engine has ended, unless a turn ends before that. So
    starting and stopping an engine never disturbs others.

    A turn starts on a quiet machine. It ends after the first query that finishes
    `min_s` or more after the turn began, so it lasts at most `min_s` and one query.
    Each query reports what it and other processes used during it, because the load
    between turns belongs to someone else.
    """

    def __init__(self, file: IO | None, limit: float | None = None, settle_timeout: float = 600.0,
                 min_s: float = 20.0, pause_s: float = 5.0) -> None:
        self.file, self.limit, self.settle_timeout = file, limit, settle_timeout
        self.min_s, self.pause_s = min_s, pause_s
        self.cpus = socket_cpus([]) if file else []
        self.locked = file is not None
        self.started: float | None = None  # When this turn began.

    @classmethod
    def from_environment(cls) -> Turns:
        """The turns a suite asked for with `shared_machine`, or none."""
        descriptor, limit = os.environ.get("BENCHMARK_LOCK_FD"), os.environ.get("BENCHMARK_MAX_BACKGROUND_CPUS")
        return cls(os.fdopen(int(descriptor), "a", closefd=False) if descriptor else None,
                   float(limit) if limit else None, float(os.environ.get("BENCHMARK_SETTLE_TIMEOUT", 600.0)))

    def _begin(self) -> None:
        import fcntl

        # Waiting for the lock is not waiting for a quiet machine, so count the attempts.
        for _ in range(1 + int(self.settle_timeout / 5.0)):
            if not self.locked:
                fcntl.flock(self.file, fcntl.LOCK_EX)
                self.locked = True
            # The engine that had the lock before us can still be giving its memory back. So keep
            # the lock for a few seconds; whoever queues again would meet the next engine's end.
            for _ in range(5):
                busy = background_cpus(self.cpus) if self.limit is not None else None
                if busy is None or busy <= self.limit:
                    self.started = time.monotonic()
                    return
            self._end()
            time.sleep(4.0)
        raise RuntimeError(f"other processes keep {busy} of the benchmark's CPUs busy (limit {self.limit})")

    def _end(self) -> None:
        import fcntl

        self.started = None
        self.locked = False
        fcntl.flock(self.file, fcntl.LOCK_UN)

    @contextmanager
    def query(self, last: bool = False) -> Iterator[dict]:
        """Hold the machine for one query, and until the engine has ended if it is the last. Fills the yielded dict."""
        usage: dict = {}
        if not self.file:
            yield usage
            return
        if self.started is None:
            self._begin()
        others = _macos_others() if sys.platform == "darwin" else None
        busy, own, begin = busy_cpu_seconds(self.cpus), _own_cpu_seconds(), time.monotonic()
        try:
            yield usage
        finally:
            usage.update(wall_s=round(time.monotonic() - begin, 3), cpu_s=round(_own_cpu_seconds() - own, 3))
            if others is not None:
                usage["other_cpu_s"] = round(sum(max(0.0, spent - others.get(pid, 0.0)) for pid, spent in _macos_others().items()), 3)
            elif busy is not None:
                other = busy_cpu_seconds(self.cpus) - busy - usage["cpu_s"]
                usage["other_cpu_s"] = round(max(0.0, other), 3)
        if not last and time.monotonic() - self.started >= self.min_s:
            self._end()
            time.sleep(self.pause_s)


@contextmanager
def shared_machine(lock: Path | None, limit: float | None, settle_timeout: float) -> Iterator[tuple[dict, tuple]]:
    """Take `lock` for one engine run. Yields the environment and the open files to give to its runner."""
    if not lock:
        yield {}, ()
        return
    import fcntl

    env = {"BENCHMARK_SETTLE_TIMEOUT": str(settle_timeout)}
    if limit is not None:
        env["BENCHMARK_MAX_BACKGROUND_CPUS"] = str(limit)
    with open(lock, "a") as file:
        fcntl.flock(file, fcntl.LOCK_EX)
        yield {**env, "BENCHMARK_LOCK_FD": str(file.fileno())}, (file.fileno(),)


# How far the record of other programs beside one query can be off on 64 cores, in CPU seconds. The system counts
# in steps of 10 ms on each processor, so beside a very short query it says little.
UNSURE_S = 0.3


def disturbed_queries(report: dict, limit: float) -> list[str]:
    """The queries beside which other programs used more than twice `limit` CPUs.

    A load of others can also make a short query faster: with more than five busy processors beside it, TPC-H SF 1
    took a fifth less time on one of our machines. That is too short to show over 20 seconds.
    """
    turns = report.get("turns") or [{"query": q["query"], **(q.get("turn") or {})} for q in report["queries"]]
    return list(dict.fromkeys(str(t.get("query")) for t in turns if t.get("other_cpu_s", 0.0) > 2 * limit * t.get("wall_s", 0.0) + UNSURE_S))


def busiest_stretch(report: dict, seconds: float = 20.0) -> float | None:
    """The most CPUs that other processes used on average over queries in a row that took `seconds` or more together.

    A mean over the whole run hides a program that starts near its end. None if the report does not say.
    """
    turns = report.get("turns") or [q.get("turn") or {} for q in report["queries"]]
    if not turns or any("other_cpu_s" not in t for t in turns):
        return None
    seconds, most = min(seconds, sum(t["wall_s"] for t in turns)), 0.0
    # The busiest stretch can be longer than `seconds`: two busy queries with a quiet one between them.
    for first in range(len(turns)):
        wall = other = 0.0
        for turn in turns[first:]:
            wall, other = wall + turn["wall_s"], other + turn["other_cpu_s"]
            if wall >= seconds - 1e-9:
                most = max(most, other / max(wall, 1e-3))
    return round(most, 3)


def turn_totals(report: dict) -> dict[str, float]:
    """Wall time and CPU use summed over a shared run's queries. Other processes' use is only known on Linux."""
    turns = [q["turn"] for q in report["queries"] if q.get("turn")]
    if len(turns) != len(report["queries"]):
        raise ValueError(f"{report['engine']}: not every query took its turn on the shared machine")
    return {key: round(sum(t[key] for t in turns), 3)
            for key in ("wall_s", "cpu_s", "other_cpu_s") if all(key in t for t in turns)}


def stop_children_too() -> None:
    """Turn a request to stop into an exception, so that a parent can first stop what it started."""
    for name in ("SIGTERM", "SIGHUP"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: sys.exit("stopped"))
