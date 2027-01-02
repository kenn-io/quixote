"""distinct_counts.py OLD NEW [GROUP...]: count(DISTINCT x) with two releases, over a grid of what can decide how it is done.

OLD and NEW are the Pythons of two environments, each with a release, PyArrow and numpy. 0.10.0 had a new way to count different values.
It was faster in everything that was measured before, and three kinds of counts that nobody had tried took 1.5 to 4 times as long. So run
this for each release that changes groupings, and name in the notes what it finds.

Both releases run at the same time in processes of their own and take each case in turns, so that other work on the machine hits both.
A case is slower if its best time and its best processor time both are, by more than a fifth. It is tried twice more then, and counts if
the best of all tries still are. Times of a few ms say little. Times are compared only where both releases answer. It ends with 1 if a case
is slower, if any run gives another number, or if the new release refuses what the old one always answers.

A query that waits for something takes longer without more processor time, and so does one that other work on the machine holds up. So the
end of each group names the case that took longest by its time alone. Look at it if its factor is large, above all at its longest run.

The groups: `memory` has all sizes with enough memory, `beside` the count beside other aggregates and by a key with few and with many
groups, `disk` small limits with a directory for temporary files, and `refused` the same limits without one.
"""
from __future__ import annotations

import itertools
import json
import subprocess
import sys
import tempfile
import time

ROWS = 4_000_000
TEXTS = ("number", "7", "12", "20", "60")  # A text of up to 12 letters lies in the row itself.
ORDERS = ("random", "in turn")
QUERIES = {
    "alone": "SELECT count(DISTINCT x) AS n FROM t",
    "beside others": "SELECT count(DISTINCT x) + 0 * max(y) + 0 * count(*) AS n FROM t",
    "by 10 groups": "SELECT CAST(sum(n) AS BIGINT) AS n FROM (SELECT y % 10 AS g, count(DISTINCT x) AS n FROM t GROUP BY g)",
    "by 10,000 groups": "SELECT CAST(sum(n) AS BIGINT) AS n FROM (SELECT y % 10000 AS g, count(DISTINCT x) AS n FROM t GROUP BY g)",
}
GROUPS = ("memory", "beside", "disk", "refused")
WORSE = 1.2
REFUSED = "refused"


def cases(group: str) -> list[tuple]:
    """Which values, how many different ones, in which order, threads, limit in MiB or None, whether there is a directory, and the query."""
    if group == "memory":
        return list(itertools.product(TEXTS, (1_000, 5_000, 10_000, 20_000, 40_000, 100_000, 1_000_000), ORDERS, (1, 2, 4, 8, 16), (None,), (False,), ("alone",)))
    if group == "beside":
        return list(itertools.product(("number", "12", "60"), (1_000, 20_000, 1_000_000), ("random",), (1, 4, 16), (None,), (False,), list(QUERIES)[1:]))
    return list(itertools.product(("number", "12", "60"), (200_000, 2_000_000), ORDERS, (2, 4, 16), (16, 64, 256, 512), (group == "disk",), ("alone",)))


def work() -> None:
    """One release: takes a case from each line of the input and prints the time, the processor time and the answer of each run."""
    import numpy as np
    import pyarrow as pa
    import quixote as qe

    print(json.dumps(qe.__version__), flush=True)
    kept: tuple = (None, None)
    with tempfile.TemporaryDirectory() as folder:
        for line in sys.stdin:
            kind, different, order, threads, limit, directory, query = json.loads(line)
            if kept[0] != (kind, different, order):
                rows = np.arange(ROWS) % different if order == "in turn" else np.random.default_rng(1).integers(0, different, ROWS)
                if kind == "number":
                    values = pa.array(rows * 1_000_003)
                else:
                    values = pa.array([f"{n:07d}".ljust(int(kind), "x") for n in range(different)]).take(pa.array(rows))
                kept = ((kind, different, order), pa.table({"x": values, "y": np.random.default_rng(2).integers(0, 1_000_000, ROWS)}))
            runs: list[tuple] = []
            with qe.Runtime(cpu_threads=threads, **({"spill_directory": folder, "max_spill_bytes": 1 << 36} if directory else {})) as runtime:
                with qe.Session(runtime, **({"query_memory_limit": limit << 20} if limit else {})) as session:
                    session.register("t", kept[1])
                    for _ in range(3):
                        wall, cpu = time.perf_counter(), time.process_time()
                        try:
                            answer = session.sql(QUERIES[query]).collect().to_arrow()["n"][0].as_py()
                        except MemoryError:
                            answer = REFUSED
                        runs.append(((time.perf_counter() - wall) * 1000, (time.process_time() - cpu) * 1000, answer))
                        if runs[-1][0] > 1000:
                            break
                written = runtime.stats()["total_spilled_bytes"] >> 20
            print(json.dumps((runs, written // len(runs))), flush=True)


def best(runs: list[tuple]) -> tuple[float, float] | None:
    """The best time and the best processor time of the runs with an answer."""
    answered = [run for run in runs if run[2] != REFUSED]
    return (min(run[0] for run in answered), min(run[1] for run in answered)) if answered else None


def longer(old: float, new: float) -> bool:
    return new > max(WORSE * old, old + 2)


def judge(old: list[tuple], new: list[tuple]) -> str:
    """What is wrong with the runs of the new release, or nothing. To answer what was refused is never wrong."""
    if len({run[2] for run in old + new} - {REFUSED}) > 1:
        return "WRONG"
    if any(run[2] == REFUSED for run in new) and all(run[2] != REFUSED for run in old):
        return "REFUSED"
    before, now = best(old), best(new)
    return "slower" if before and now and longer(before[0], now[0]) and now[1] > WORSE * before[1] else ""


def describe(case: tuple) -> str:
    kind, different, order, threads, limit, directory, query = case
    return (f"{kind if kind == 'number' else kind + ' letters':10} {different:9,} different, {order:7} {query}, {threads:2} threads, "
            f"{f'{limit} MiB' if limit else 'default'}{' and a directory' if directory else ''}")


def main(old: str, new: str, *groups: str) -> int:
    if unknown := set(groups) - set(GROUPS):
        sys.exit(f"no such group: {', '.join(sorted(unknown))}. There are {', '.join(GROUPS)}")
    sides = [subprocess.Popen([python, "-I", __file__, "work"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for python in (old, new)]

    def ask(side: subprocess.Popen, case: tuple) -> tuple:
        print(json.dumps(case), file=side.stdin, flush=True)
        return tuple(json.loads(side.stdout.readline()))

    names = [json.loads(side.stdout.readline()) for side in sides]
    print(f"count(DISTINCT x) over {ROWS:,} rows, ms: {names[0]} and {names[1]}", flush=True)
    bad = count = 0
    for group in groups or GROUPS:
        ratios: list[tuple] = []
        for case in cases(group):
            count += 1
            runs: tuple[list, list] = ([], [])
            to_disk = [0, 0]
            for attempt in range(3):  # Chance does not strike the same side three times.
                for at in (0, 1) if attempt % 2 == 0 else (1, 0):
                    more, to_disk[at] = ask(sides[at], case)
                    runs[at].extend(more)
                says, before, now = judge(*runs), best(runs[0]), best(runs[1])
                if says == "WRONG" or not says and not (before and now and longer(before[0], now[0])):
                    break
            if before and now:
                ratios.append((now[0] / before[0], before[0], now[0], describe(case)))
            if says:
                bad += 1
                times = f"{before[0]:6.0f} {now[0]:6.0f}  x{now[0] / before[0]:.2f}" if before and now else "no times"
                found = " and ".join("/".join(sorted({str(run[2]) for run in side})) for side in runs)
                print(f"{says:7} {describe(case)}: {times}, to disk per run {to_disk[0]} and {to_disk[1]} MiB, {found}", flush=True)
        ratios.sort()
        print(f"{group}: {len(ratios)} cases that both answer", end="")
        if ratios:
            worst, wall, wall_now, which = ratios[-1]
            print(f", the middle one takes {ratios[len(ratios) // 2][0]:.2f} times as long, the best {ratios[0][0]:.2f}")
            print(f"        by its time alone, the worst took {worst:.2f} times as long, {wall:.0f} and {wall_now:.0f} ms: {which}", end="")
        print(flush=True)
    for side in sides:
        side.stdin.close()
        side.wait()
    print(f"{bad} of {count} cases are slower, wrong or refused")
    return int(bool(bad))


if __name__ == "__main__":
    sys.exit(work() if sys.argv[1:] == ["work"] else main(*sys.argv[1:]))
