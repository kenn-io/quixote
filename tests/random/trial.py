# SPDX-License-Identifier: MIT
"""What the random tests in this folder share: their arguments, the tables that they go through, how they run a statement, and their reports."""
from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
import itertools
import os
from pathlib import Path
import random
import re
import signal
import subprocess
import sys
import tempfile
import time
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

import quixote as qe

NO_MEMORY = re.compile("memory limit|spill")
MOST_REPORTS = 20
FOLDER = "QUIXOTE_RANDOM_FOLDER"  # Set in the process that runs the statements, and not in the one that watches it.


@dataclass
class Turn:
    """One turn has tables of its own, and random numbers that depend on nothing but the seed and its number. So it can be tried again alone."""
    number: int
    random: random.Random
    numpy: np.random.Generator

    def pick(self, choices) -> Any:
        return self.random.choice(choices)

    def chance(self, share: float) -> bool:
        return self.random.random() < share


def watch(patience: float) -> int:
    """Runs this program in a process of its own. If a statement stands still there or ends the process, this one can still name it."""
    with tempfile.TemporaryDirectory(prefix="quixote-random-") as folder:
        now = Path(folder) / "now"
        now.touch()
        process = subprocess.Popen([sys.executable, *sys.orig_argv[1:]], env=os.environ | {FOLDER: folder})
        try:
            while (code := process.poll()) is None:
                time.sleep(0.2)
                if now.stat().st_size and time.time() - now.stat().st_mtime > patience:
                    print(f"STANDS STILL for {patience:g} seconds\n{now.read_text()}", flush=True)
                    return 1
            if code < 0:
                print(f"THE PROCESS HAS ENDED with {signal.Signals(-code).name}\n{now.read_text() or '  outside of a statement'}", flush=True)
            return 1 if code < 0 else code
        finally:
            process.kill()
            process.wait()


class Trial:
    def __init__(self, description: str, parts: tuple[str, ...] = (), more: Callable[[argparse.ArgumentParser], object] = lambda parser: None):
        parser = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
        parser.add_argument("--seed", type=int, default=1)
        parser.add_argument("--seconds", type=float, default=60, help="no new turn begins after so many (60)")
        parser.add_argument("--turn", type=int, help="only this one, as a report names it")
        parser.add_argument("--most-rows", type=int, default=3_000_000, help="of a table (3,000,000)")
        parser.add_argument("--patience", type=float, default=120, help="a statement that takes more seconds than these stands still (120)")
        if parts:
            parser.add_argument("--part", choices=parts, help="only this one, and otherwise all in turns")
        more(parser)
        self.arguments = parser.parse_args()
        if FOLDER not in os.environ:
            sys.exit(watch(self.arguments.patience))
        # A turn also depends on the other options, so a report names those that were given.
        given = {name: value for name, value in vars(self.arguments).items() if name not in ("seconds", "turn", "patience") and (name == "seed" or value != parser.get_default(name))}
        self.again = " ".join(["python", sys.argv[0], *(f"--{name.replace('_', '-')} {value}" for name, value in given.items())])
        self.parts = [self.arguments.part] if parts and self.arguments.part else list(parts)
        self.counts: Counter[str] = Counter()
        self.reports = 0
        self.turn = 0
        self.folder = Path(os.environ[FOLDER])
        (self.folder / "spill").mkdir()

    def turns(self) -> Iterator[Turn]:
        end = time.monotonic() + self.arguments.seconds
        for self.turn in [self.arguments.turn] if self.arguments.turn else itertools.count(1):
            if not self.arguments.turn and (time.monotonic() > end or self.reports >= MOST_REPORTS):
                return
            yield Turn(self.turn, random.Random(f"{self.arguments.seed}/{self.turn}"), np.random.default_rng([self.arguments.seed, self.turn]))

    def report(self, what: str, statement: str, how: str, expected: object, got: object) -> None:
        self.reports += 1
        print(f"{what}\n  {statement}\n  {how}\n  expected {str(expected)[:300]}\n  got      {str(got)[:300]}\n"
              f"  again: {self.again} --turn {self.turn}", flush=True)

    @contextmanager
    def watched(self, statement: str, how: str) -> Iterator[None]:
        """Tells the process that watches which statement runs."""
        now = self.folder / "now"
        now.write_text(f"  {statement}\n  {how}\n  again: {self.again} --turn {self.turn}")
        try:
            yield
        finally:
            now.write_text("")

    def run(self, statement: str, tables: dict[str, Any], source: str, threads: int, limit: str | None = None, spill: bool = False) -> pa.Table | None:
        """The answer, or None if there was not enough memory for it, which only a limit allows. `source` says how the tables come to the engine."""
        options = {"spill_directory": self.folder / "spill"} if spill else {}
        how = f"{source}, {threads} threads, limit {limit}, on disk {spill}"
        try:
            with self.watched(statement, how), qe.Runtime(cpu_threads=threads, **options) as runtime, qe.Session(runtime) as session:
                along: dict[str, Any] = {}
                for name, table in tables.items():
                    if source == "Parquet":
                        session.register(name, session.scan_parquet(table))
                    elif source == "registered":
                        session.register(name, table)
                    else:
                        along[name] = pa.RecordBatchReader.from_batches(table.schema, table.to_batches()) if source == "stream" else table
                query = session.sql(statement, tables=along) if along else session.sql(statement)
                answer = pa.table(query.collect(memory_limit=limit) if limit else query.collect())
                del query
                if left := runtime.stats()["working_live_bytes"]:
                    self.report("MEMORY STAYS IN USE", statement, source, 0, left)
                return answer
        except (qe.ResourceLimitError, MemoryError):
            if not limit:
                raise
            self.counts["not enough memory"] += 1
            return None

    def finish(self) -> int:
        print(f"{self.turn} turns with seed {self.arguments.seed}, {self.reports} reports, {dict(self.counts)}")
        return 1 if self.reports or not self.counts["right"] else 0


def write_parquet(table: pa.Table, path: Path, **options) -> Path:
    pq.write_table(table, path, **options)
    return path
