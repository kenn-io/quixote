"""How the suites configure the engines that Quixote is compared with.

Each engine runs with its default settings and with the best settings that its
documentation offers for repeated queries on Parquet files. Results carry the
names below. A comparison that we publish uses DuckDB with its metadata cache.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Configuration:
    engine: str  # Runs bench_<engine>.py.
    label: str
    flags: tuple[str, ...] = ()
    settings: str = "default settings"
    why: str = ""
    link: str = ""


CONFIGURATIONS = {
    "duckdb": Configuration("duckdb", "DuckDB"),
    "duckdb-metadata-cache": Configuration(
        "duckdb",
        "DuckDB (metadata cache)",
        ("--parquet-metadata-cache",),
        settings="parquet_metadata_cache = true",
        why="Keeps Parquet footers in memory between queries. Off by default.",
        link="https://duckdb.org/docs/2.0/configuration/overview.html",
    ),
}
