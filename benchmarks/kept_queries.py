"""What a stopped run of `clickhouse-local` has timed, so that the next one goes on after it.

Some of our machines have other work, which comes first, so a suite there stops at any moment.
ClickHouse needs almost half an hour for TPC-H SF 100 on a mini-PC, and rarely gets it in one piece.
It starts a process for each query in any case, so going on later changes nothing in how it is
measured.

That is not so for engines that run the whole suite in one session. We tried it with a new process
for each query of TPC-H SF 10. DuckDB and DataFusion took 3% less time, which is more than their
rounds differ, and one query of chDB took more than twice as long. So those start again.

The suite names the file, and removes it when the engine has ended.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

from benchmarks.engines import CONFIGURATIONS

VARIABLE = "BENCHMARK_KEPT_QUERIES"


class KeptQueries:
    def __init__(self, path: Path | None) -> None:
        self.path = path
        self.records: dict[str, dict] = {}
        if path and path.exists():
            self.records = {record["query"]: record for record in json.loads(path.read_text())}

    @classmethod
    def from_environment(cls) -> KeptQueries:
        name = os.environ.get(VARIABLE)
        return cls(Path(name) if name else None)

    def add(self, record: dict) -> None:
        """Keep this query. Whoever stops us in here finds the file as it was before."""
        if not self.path:
            return
        self.records[record["query"]] = record
        beside = self.path.with_name(f"{self.path.name}.new")
        beside.write_text(json.dumps(list(self.records.values())))
        beside.replace(self.path)


def of_suite(out: Path, engine: str) -> Path | None:
    """Where a warm run of this engine keeps its queries beside its result, if it may."""
    own_processes = engine in CONFIGURATIONS and CONFIGURATIONS[engine].engine == "clickhouse"
    return out.with_suffix(".kept").resolve() if own_processes else None
