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
each query once before we time it. Quixote keeps footers if a program registers an
opened scan (`quixote-sql-open`), and nothing if it registers a path (`quixote-sql`).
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
    package: str = ""  # What runs in place of the version that bench_<engine>.py pins: a development build, or a wheel of our own.

    @property
    def settings(self) -> str:
        return describe(self.options)

    @property
    def pinned(self) -> str:
        """What has one version in a set: an engine as its script pins it, or one other package of it."""
        return self.package or self.engine

    @property
    def version(self) -> str:
        """The version of the package, from a requirement (`duckdb==2.1.0`) or the name of a wheel (`duckdb-2.1.0-cp312-abi3-linux_x86_64.whl`)."""
        name, _, version = self.package.partition("==")
        return version or (name.rsplit("/", 1)[-1].split("-")[1] if name else "")

    def script(self, benchmark: str) -> list[str]:
        """The command that runs this engine's script, without its arguments."""
        return ["uv", "run", "--no-project", *(["--with", self.package] if self.package else []), f"benchmarks/{benchmark}/bench_{self.engine}.py"]


# prepare_parquet.py writes the v2 files with the same build.
DUCKDB_DEV = "duckdb==2.1.0.dev2612211253"

CONFIGURATIONS = {
    "duckdb": Configuration("duckdb", "DuckDB"),
    "duckdb-metadata-cache": Configuration(
        "duckdb",
        "DuckDB (metadata cache)",
        {"parquet_metadata_cache": "true"},
        keeps="footers",
        link="https://duckdb.org/docs/2.0/configuration/overview.html",
    ),
    # The next release, as far as it is. It has rows of its own, beside those of the newest release.
    "duckdb-dev": Configuration("duckdb", "DuckDB development build", package=DUCKDB_DEV),
    "duckdb-dev-metadata-cache": Configuration(
        "duckdb",
        "DuckDB development build (metadata cache)",
        {"parquet_metadata_cache": "true"},
        keeps="footers",
        link="https://duckdb.org/docs/2.0/configuration/overview.html",
        package=DUCKDB_DEV,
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
    # the next run accordingly. That is the default, and both keep it. Two rounds each, with it and without:
    #
    #   TPC-H SF 100, 64 threads   ClickHouse 26.12.9   30.0, 30.2 s   31.7, 31.6 s
    #                              chDB 4.6.0           32.0, 31.5 s   33.7, 33.5 s
    #   TPC-H SF 10, 12 threads    ClickHouse 26.12.9   10.4, 10.3 s   10.8, 10.8 s
    #                              chDB 4.6.0           10.3, 10.3 s   11.1, 11.1 s
    #
    # In some sessions Q09 alone takes 5.7 s and not 1.9 s with what ClickHouse remembers. With 26.12.7
    # one of these rounds took 33.6 s for that reason.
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


def has_client(engine: str) -> bool:
    """Whether our script can be compared with the engine's own client. There is none for a package that the script does not pin."""
    configuration = CONFIGURATIONS.get(engine)
    return configuration is not None and configuration.engine in WITH_CLIENT and not configuration.package


def configurations_of(engine: str) -> list[str]:
    """The names that bench_<engine>.py accepts, its default first."""
    return [name for name, configuration in CONFIGURATIONS.items() if configuration.engine == engine]


def ran_as_configured(engine: str, report: dict) -> bool:
    """Whether a finished report used the settings and the package that this file gives for the engine now."""
    if (configuration := CONFIGURATIONS.get(engine)) is None:
        return True
    # Without its package the script would run the version that it pins, and the report would have the wrong name.
    return ((report.get("settings") or {}).get("options") == configuration.options
            and configuration.version in ("", report.get("version")))
