"""How we configure the engines that Quixote is compared with.

This is the only place for their settings, and one rule holds for every engine,
Quixote included. An engine runs with its default settings. We change a setting only
if that makes the engine faster over a whole suite, TPC-H or ClickBench, and we
publish both totals. No engine may reuse the result of a query, whole or in part.
Results carry the names below.

We also tried settings that an engine's authors might suggest. In one run of
each, none was faster by more than 2%, and some took longer:
preserve_insertion_order, pin_threads and cache_local_files for DuckDB;
reorder_filters and a larger statistics cache for DataFusion;
schema_inference_make_columns_nullable, max_parsing_threads and the
min_count_to_compile settings for ClickHouse. If you know a better setting for
one of these engines, please tell us.

What an engine keeps from one query to the next is listed with it, because we run
each query once before we time it. Quixote keeps footers if a program registers a path
(`quixote-sql`) or an opened scan (`quixote-sql-open`). Its release 0.5.1 kept nothing
for a path.
"""
from __future__ import annotations

from dataclasses import dataclass, field


def describe(options: dict[str, str]) -> str:
    """The options as a reader should see them."""
    return ", ".join(f"{name.rsplit('.', 1)[-1]} = {value}" for name, value in options.items()) or "default settings"


@dataclass(frozen=True)
class Configuration:
    engine: str  # Runs bench_<engine>.py.
    label: str
    options: dict[str, str] = field(default_factory=dict)  # As written after SET.
    keeps: str = "nothing"  # What stays in memory from one query to the next.
    link: str = ""

    @property
    def settings(self) -> str:
        return describe(self.options)


CONFIGURATIONS = {
    "duckdb": Configuration("duckdb", "DuckDB"),
    "duckdb-metadata-cache": Configuration(
        "duckdb",
        "DuckDB (metadata cache)",
        {"parquet_metadata_cache": "true"},
        keeps="footers",
        link="https://duckdb.org/docs/2.0/configuration/overview.html",
    ),
    "datafusion": Configuration("datafusion", "DataFusion", keeps="up to 50 MB of footers, and statistics"),
    # Two settings from its tuning guide, in 56.0.0 at 64 threads. A larger cache makes TPC-H
    # SF 100 faster (36.6 s, from 43.5 s), and not ClickBench. With filter pushdown as well,
    # both are faster: TPC-H takes 26.9 s, and ClickBench 10.8 s, from 12.5 s.
    "datafusion-metadata-cache": Configuration(
        "datafusion",
        "DataFusion (metadata cache)",
        {"datafusion.runtime.metadata_cache_limit": "'4G'"},
        keeps="footers and statistics",
        link="https://datafusion.apache.org/user-guide/configs.html#tuning-guide",
    ),
    "datafusion-pushdown": Configuration(
        "datafusion",
        "DataFusion (metadata cache, pushdown)",
        {"datafusion.execution.parquet.pushdown_filters": "true",
         "datafusion.runtime.metadata_cache_limit": "'4G'"},
        keeps="footers and statistics",
        link="https://datafusion.apache.org/user-guide/configs.html#tuning-guide",
    ),
    # ClickHouse can keep which row groups passed a filter. That is a part of a result, so it is off.
    #
    # It also remembers how large the hash tables of a join were, and orders the joins of
    # the next run accordingly. Over TPC-H SF 100 at 64 threads that makes ClickHouse 26.12.2
    # faster (30.1 s, from 31.5 s), and chDB 4.5.1 as well (53.1 s, from 56.0 s). So both keep it.
    "chdb": Configuration(
        "chdb",
        "chDB",
        {"use_query_condition_cache": "0"},
        keeps="footers, schemas, row counts and the sizes of earlier joins",
        link="https://clickhouse.com/docs/concepts/features/performance/caches/query-condition-cache",
    ),
    "clickhouse-local": Configuration(
        "clickhouse",
        "ClickHouse local",
        {"use_query_condition_cache": "0"},
        keeps="footers, schemas, row counts and the sizes of earlier joins",
        link="https://clickhouse.com/docs/concepts/features/tools-and-utilities/clickhouse-local",
    ),
    # To repeat the comparisons above with another version.
    "chdb-fresh-plans": Configuration(
        "chdb",
        "chDB (fresh plans)",
        {"use_query_condition_cache": "0", "use_hash_table_stats_for_join_reordering": "0"},
        keeps="footers, schemas and row counts",
        link="https://clickhouse.com/docs/reference/settings/session-settings",
    ),
    "clickhouse-local-fresh-plans": Configuration(
        "clickhouse",
        "ClickHouse local (fresh plans)",
        {"use_query_condition_cache": "0", "use_hash_table_stats_for_join_reordering": "0"},
        keeps="footers, schemas and row counts",
        link="https://clickhouse.com/docs/reference/settings/session-settings",
    ),
}


# The engines of bench_client.py, which can time our script beside their own client.
WITH_CLIENT = {"duckdb", "datafusion"}


def configurations_of(engine: str) -> list[str]:
    """The names that bench_<engine>.py accepts, its default first."""
    return [name for name, configuration in CONFIGURATIONS.items() if configuration.engine == engine]


def ran_as_configured(engine: str, report: dict) -> bool:
    """Whether a finished report used the settings that this file gives for the engine now."""
    return engine not in CONFIGURATIONS or (report.get("settings") or {}).get("options") == CONFIGURATIONS[engine].options
