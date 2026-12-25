"""Run queries through the engines' own command-line clients.

A client reports how long each statement took. `clickhouse-local` is measured
this way, and check_clients.py uses the clients of DuckDB and DataFusion to show
that our Python scripts do not slow those engines down.

Every query gets a process of its own with the same tables. The first statement
saves the answer, so that the caller can check it, and fills the caches. The
timed runs follow and write their result to /dev/null.
"""
from __future__ import annotations

from collections.abc import Callable
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from benchmarks import first_run

BUILD_DIR = Path(__file__).resolve().parents[1] / "build" / "clients"


def found(program: str) -> Path | None:
    """The engine's own client: the one in build/clients, or else the one on the PATH."""
    here = BUILD_DIR / program
    elsewhere = None if here.exists() else shutil.which(program)
    return here if here.exists() else Path(elsewhere) if elsewhere else None


def _literal(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


class Client:
    program: str
    seconds: str  # Matches the time that the client prints after each statement.
    times_on = "stdout"

    def __init__(self, tables: dict[str, str], threads: int, options: dict[str, str] | None = None,
                 path: Path | None = None) -> None:
        self.tables, self.threads, self.options = tables, threads, options or {}
        if not (client := path or found(self.program)):
            raise FileNotFoundError(f"no {self.program}; benchmarks/README.md says how to get it")
        self.path = client.resolve()

    def version(self) -> str:
        shown = subprocess.run(self.version_command(), capture_output=True, text=True, check=True, env=self.environment())
        return re.search(r"\d+(?:\.\d+)+", shown.stdout).group()

    def measure(self, sql: str, runs: int) -> tuple[pa.Table, list[float]]:
        """The answer, and the milliseconds of `runs` runs after the one that produced it."""
        answer, _, times = self.run(lambda save, query: [save, *[query] * runs], sql)
        return answer, times[1:]

    def measure_first(self, sql: str) -> tuple[pa.Table, dict]:
        """The answer, and the times of registering the tables and of the first run in a new process.

        A second run saves the answer, so that writing it is not in the time.
        """
        answer, setup, times = self.run(lambda save, query: [query, save], sql)
        return answer, first_run.times(sum(setup), times[0])

    def run(self, statements: Callable[[str, str], list[str]], sql: str) -> tuple[pa.Table, list[float], list[float]]:
        """The answer, and the milliseconds of each timed statement of the setup and after it."""
        with tempfile.TemporaryDirectory(prefix="benchmark-client-") as directory:
            state = Path(directory)
            setup, after = self.setup(), statements(self.save(sql, state / "answer"), self.query(sql))
            script = state / "queries.sql"
            script.write_text("\n".join([*setup, *after]) + "\n")
            streams = {"stdout": subprocess.DEVNULL, "stderr": subprocess.PIPE} if self.times_on == "stderr" else \
                {"stdout": subprocess.PIPE, "stderr": subprocess.STDOUT}
            with script.open() as statements:
                done = subprocess.run(self.command(script, state), stdin=statements, text=True, cwd=state,
                                      env=self.environment(), **streams)
            shown = done.stderr if self.times_on == "stderr" else done.stdout
            times = [float(found) * 1000.0 for found in re.findall(self.seconds, shown)]
            of_setup = sum(1 for statement in setup if self.is_timed(statement))
            if done.returncode or len(times) != of_setup + len(after):
                raise RuntimeError(f"{self.program} failed ({done.returncode}): {shown[-2000:]}")
            return self.load(state / "answer"), times[:of_setup], times[of_setup:]

    def environment(self) -> dict[str, str]:
        # Some clients print another format when they think that an agent runs them.
        return {k: v for k, v in os.environ.items() if k not in ("AI_AGENT", "CLAUDECODE")}

    def version_command(self) -> list[str | Path]:
        return [self.path, "--version"]

    def is_timed(self, statement: str) -> bool:
        return True

    def load(self, answer: Path) -> pa.Table:
        # DataFusion writes no file for a result without rows.
        return pq.read_table(answer) if answer.exists() else pa.table({})


class DuckDB(Client):
    program = "duckdb"
    seconds = r"Run Time \(s\): real ([\d.]+)"

    def setup(self) -> list[str]:
        return [f"SET threads = {self.threads};", "SET temp_directory = 'spill';",
                *(f"SET {name} = {value};" for name, value in self.options.items()),
                *(f"CREATE VIEW {name} AS SELECT * FROM read_parquet({_literal(path)});"
                  for name, path in self.tables.items()),
                ".mode trash", ".timer on"]

    def is_timed(self, statement: str) -> bool:
        return False  # The timer starts after the setup.

    def save(self, sql: str, answer: Path) -> str:
        return f"COPY ({sql}) TO {_literal(answer)} (FORMAT PARQUET);"

    def query(self, sql: str) -> str:
        return f"{sql};"

    def command(self, script: Path, state: Path) -> list[str | Path]:
        # Without -no-init the client would apply the settings of the user's ~/.duckdbrc.
        return [self.path, "-no-init", "-no-agent", "-bail"]


class DataFusion(Client):
    program = "datafusion-cli"
    seconds = r"Elapsed ([\d.]+) seconds"

    def setup(self) -> list[str]:
        return [f"SET datafusion.execution.target_partitions = {self.threads};",
                *(f"SET {name} = {value};" for name, value in self.options.items()),
                *(f"CREATE EXTERNAL TABLE {name} STORED AS PARQUET LOCATION {_literal(path)};"
                  for name, path in self.tables.items())]

    def save(self, sql: str, answer: Path) -> str:
        return f"COPY ({sql}) TO {_literal(answer)} STORED AS PARQUET;"

    def query(self, sql: str) -> str:
        return f"{sql};"

    def command(self, script: Path, state: Path) -> list[str | Path]:
        return [self.path, "--maxrows", "0", "-f", script]

    def environment(self) -> dict[str, str]:
        return {**super().environment(), "TOKIO_WORKER_THREADS": str(self.threads)}


class ClickHouse(Client):
    program = "clickhouse"
    seconds = r"(?m)^(\d+\.\d+)$"
    times_on = "stderr"

    def setup(self) -> list[str]:
        return [f"CREATE VIEW {name} AS SELECT * FROM file({_literal(path)}, 'Parquet');"
                for name, path in self.tables.items()]

    @property
    def settings(self) -> str:
        return "SETTINGS " + ", ".join(f"{k} = {v}" for k, v in {"max_threads": self.threads, **self.options}.items())

    def save(self, sql: str, answer: Path) -> str:
        return f"{sql} INTO OUTFILE {_literal(answer)} FORMAT Arrow {self.settings};"

    def query(self, sql: str) -> str:
        return f"{sql} FORMAT Arrow {self.settings};"

    def command(self, script: Path, state: Path) -> list[str | Path]:
        # Without --path the client keeps its tables in the home directory from one process to the next.
        return [self.path, "local", "--time", "--path", state / "state", "--queries-file", script]

    def version_command(self) -> list[str | Path]:
        return [self.path, "local", "--version"]

    def load(self, answer: Path) -> pa.Table:
        with pa.OSFile(str(answer)) as file:
            return pa.ipc.open_file(file).read_all()
