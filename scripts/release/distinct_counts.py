"""distinct_counts.py OLD NEW [GROUP...]: count(DISTINCT x) with two releases, over a grid of what can decide how it is done.

OLD and NEW are the Pythons of two environments, each with a release, PyArrow and numpy. 0.10.0 had a new way to count different values.
It was faster in everything that was measured before, and three kinds of counts that nobody had tried took 1.5 to 4 times as long. So run
this for each release that changes groupings, and name in the notes what it finds.

Both releases run at the same time in processes of their own and take each case in turns, so that other work on the machine hits both.
A case is slower if its best time and its processor time both are. It is tried again then, and counts only if it is slower each time.
Times of a few ms say little. It ends with 1 if a case is slower by more than a fifth, or if the answers differ.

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
WORSE = 1.2


def cases(group: str) -> list[tuple]:
    """Which values, how many different ones, in which order, threads, limit in MiB or None, whether there is a directory, and the query."""
    if group == "memory":
        return list(itertools.product(TEXTS, (1_000, 5_000, 20_000, 100_000, 1_000_000), ORDERS, (1, 2, 4, 8, 16), (None,), (False,), ("alone",)))
    if group == "beside":
        return list(itertools.product(("number", "12", "60"), (1_000, 20_000, 1_000_000), ("random",), (1, 4, 16), (None,), (False,), list(QUERIES)[1:]))
    return list(itertools.product(("number", "12", "60"), (200_000, 2_000_000), ORDERS, (2, 4, 16), (16, 64, 256, 512), (group == "disk",), ("alone",)))


def work() -> None:
    """One release: takes a case from each line of the input and prints its best time, its processor time and its answer."""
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
            best = processor = float("inf")
            with qe.Runtime(cpu_threads=threads, **({"spill_directory": folder, "max_spill_bytes": 1 << 36} if directory else {})) as runtime:
                with qe.Session(runtime, **({"query_memory_limit": limit << 20} if limit else {})) as session:
                    session.register("t", kept[1])
                    for _ in range(3):
                        wall, cpu = time.perf_counter(), time.process_time()
                        try:
                            answer = session.sql(QUERIES[query]).collect().to_arrow()["n"][0].as_py()
                        except MemoryError:
                            answer = "refused"
                        best, processor = min(best, time.perf_counter() - wall), min(processor, time.process_time() - cpu)
                        if best > 1:
                            break
                written = runtime.stats()["total_spilled_bytes"] >> 20
            print(json.dumps((best * 1000, processor * 1000, written, answer)), flush=True)


def main(old: str, new: str, *groups: str) -> int:
    sides = [subprocess.Popen([python, "-I", __file__, "work"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for python in (old, new)]

    def ask(side: subprocess.Popen, case: tuple) -> tuple:
        print(json.dumps(case), file=side.stdin, flush=True)
        return tuple(json.loads(side.stdout.readline()))

    names = [json.loads(side.stdout.readline()) for side in sides]
    print(f"count(DISTINCT x) over {ROWS:,} rows, ms: {names[0]} and {names[1]}", flush=True)
    bad = count = 0
    for group in groups or ("memory", "beside", "disk", "refused"):
        ratios = []
        for case in cases(group):
            count += 1
            answers = [ask(side, case) for side in sides]
            for _ in range(2):  # Chance does not strike the same side three times.
                (wall, cpu, *_), (wall_now, cpu_now, *_) = answers
                if not (wall_now > WORSE * wall and cpu_now > WORSE * cpu and wall_now > wall + 2):
                    break
                again = [ask(side, case) for side in reversed(sides)][::-1]
                answers = [(min(a[0], b[0]), min(a[1], b[1]), *b[2:]) for a, b in zip(answers, again, strict=True)]
            (wall, cpu, written, answer), (wall_now, cpu_now, written_now, answer_now) = answers
            ratios.append(wall_now / wall)
            slower = wall_now > WORSE * wall and cpu_now > WORSE * cpu and wall_now > wall + 2
            # To refuse what worked, or another number, is always wrong. To answer what was refused is not.
            wrong = answer != answer_now and answer != "refused"
            if slower or wrong:
                bad += 1
                kind, different, order, threads, limit, directory, query = case
                print(f"{'WRONG ' if wrong else 'slower'} {kind if kind == 'number' else kind + ' letters':10} {different:9,} different, {order:7} {query}, {threads:2} threads, "
                      f"{f'{limit} MiB' if limit else 'default'}: {wall:6.0f} {wall_now:6.0f}  x{wall_now / wall:.2f}, to disk {written} and {written_now} MiB, {answer} and {answer_now}", flush=True)
        ratios.sort()
        print(f"{group}: {len(ratios)} cases, the middle one takes {ratios[len(ratios) // 2]:.2f} times as long, the best {ratios[0]:.2f}, the worst {ratios[-1]:.2f}", flush=True)
    for side in sides:
        side.stdin.close()
        side.wait()
    print(f"{bad} of {count} cases are slower or wrong")
    return int(bool(bad))


if __name__ == "__main__":
    sys.exit(work() if sys.argv[1:] == ["work"] else main(*sys.argv[1:]))
