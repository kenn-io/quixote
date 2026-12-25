"""What a stopped run of `clickhouse-local` has timed, so that the next one goes on after it.

Some of our machines have other work, which comes first, so a suite there stops at any moment.
ClickHouse needs almost half an hour for TPC-H SF 100 on a mini-PC, and rarely gets it in one piece.
It starts a process for each query in any case, so going on later changes nothing in how it is
measured.

That is not so for engines that run the whole suite in one session. We tried it with a new process
for each query of TPC-H SF 10. DuckDB and DataFusion took 3% less time, which is more than their
rounds differ, and one query of chDB took more than twice as long. So those start again.

The suite names the file, and removes it when the engine has ended. Kept queries count only for the
same setup, program and allowed CPUs, and only with --lock: then each query has its own record of what other programs did.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

from benchmarks import clients
from benchmarks.engines import CONFIGURATIONS
from benchmarks.tpch.cpus import allowed_cpus

VARIABLE = "BENCHMARK_KEPT_QUERIES"


class KeptQueries:
    def __init__(self, path: Path | None) -> None:
        self.path = path
        self.setup, records = json.loads(path.read_text()) if path else ("", [])
        self.records: dict[str, dict] = {record["query"]: record for record in records}

    @classmethod
    def from_environment(cls) -> KeptQueries:
        name = os.environ.get(VARIABLE)
        return cls(Path(name) if name else None)

    def add(self, record: dict) -> None:
        """Keep this query. Whoever stops us in here finds the file as it was before."""
        if self.path:
            self.records[record["query"]] = record
            _write(self.path, self.setup, list(self.records.values()))


def _write(path: Path, setup: str, records: list[dict]) -> None:
    beside = path.with_name(f"{path.name}.new")
    beside.write_text(json.dumps([setup, records]))
    beside.replace(path)


def of_run(out: Path, engine: str, lock: Path | None, setup: dict) -> Path | None:
    """Where this run keeps its queries, beside its result, if it may. What another setup left there does not count."""
    if not lock or engine not in CONFIGURATIONS or CONFIGURATIONS[engine].engine != "clickhouse":
        return None
    client = clients.found("clickhouse")
    # Whoever replaces the program has another version, or at least another build.
    program = [str(client), client.stat().st_size, client.stat().st_mtime_ns] if client else None
    path, name = out.with_suffix(".kept").resolve(), hashlib.sha256(json.dumps([setup, program, allowed_cpus()], sort_keys=True).encode()).hexdigest()
    if not path.exists() or KeptQueries(path).setup != name:
        _write(path, name, [])
    return path
