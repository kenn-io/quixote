"""A billion taxi trips: the questions, and the settings they run with.

The table `trips` is every file of New York's yellow taxis from January 2014 to October 2026 as the
city published it, read together with `union_by_name`. `zones` has the 265 taxi zones. TPC-H and
ClickBench have clean files that one program wrote at one time. These files have what grows over
twelve years: GZIP and then ZSTD, one row group of 15 million rows or several small ones, columns
that change their type or come later, dates in 2001 and 2098, and row groups without a smallest and
largest value.

Each query stands for one thing that people do with such data. Those that sort or group most of
their input use fewer years, so that all of them together take minutes.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

# Written down here, so that a new default of the engine does not look like a faster or slower
# query. 8 GiB for a query are too few for "duplicates" and "sort-to-disk" on any machine.
SETTINGS = {
    "io_threads": 8,
    "memory_limit": "16 GiB",
    "kept_memory_limit": "4 GiB",
    "max_spill_bytes": "64 GiB",
}
QUERY_MEMORY_LIMIT = "8 GiB"

TRIPS = "CREATE VIEW trips AS SELECT * FROM read_parquet({trips}, union_by_name => true)"

CLEAN = (
    "fare_amount >= 0 AND total_amount >= 0 AND trip_distance > 0 AND trip_distance < 200"
    " AND tpep_dropoff_datetime > tpep_pickup_datetime"
)


def quoted(path: Path) -> str:
    """A path as a text in SQL."""
    return "'" + str(path).replace("'", "''") + "'"


def trips_view(directory: Path) -> str:
    return TRIPS.format(trips=quoted(directory / "trips" / "*.parquet"))


def _between(first: str, end: str) -> str:
    return (
        f"tpep_pickup_datetime >= TIMESTAMP '{first}-01 00:00:00'"
        f" AND tpep_pickup_datetime < TIMESTAMP '{end}-01 00:00:00'"
    )


ALL_YEARS = _between("2014-01", "2026-11")


@dataclass(frozen=True)
class Query:
    name: str
    about: str
    sql: str
    timed_runs: int = 3
    warm_runs: int = 1  # Before them, without a clock.
    # A query that writes a file has {out} in its text. `check` asks the trips for what must be in it.
    check: str = ""
    sorted_by: tuple[str, ...] = ()
    records_disk: bool = False

    @property
    def writes(self) -> bool:
        return bool(self.check)


def _file_check(where: str) -> str:
    return (
        "SELECT count(*) AS rows, sum(total_amount) AS total, min(tpep_pickup_datetime) AS first,"
        f" max(tpep_dropoff_datetime) AS last FROM trips WHERE {where}"
    )


CLEAN_2024 = f"{CLEAN} AND {_between('2024-01', '2025-01')}"
HALF_OF_2017 = _between("2017-01", "2017-07")

# In this order: the queries that write much to disk come last, because what they write takes the
# place of the trips in the page cache. They have no run without a clock, which would write as much
# again. Their first run is little slower, and the fastest one counts.
QUERIES = (
    Query(
        "footers",
        "The number of rows and the extremes, which most files have in their footers",
        "SELECT count(*) AS n, min(tpep_pickup_datetime) AS first, max(tpep_pickup_datetime) AS last,"
        " min(fare_amount) AS lowest, max(fare_amount) AS highest FROM trips",
    ),
    Query(
        "changed-columns",
        "Columns that change their type, their name or come later",
        "SELECT count(passenger_count) AS passengers, count(RatecodeID) AS rates,"
        " count(congestion_surcharge) AS congestion, count(airport_fee) AS airport,"
        " count(cbd_congestion_fee) AS center, sum(passenger_count) AS people FROM trips",
    ),
    Query(
        "one-month",
        "One month of twelve years. A few wrong dates keep half of the row groups from being skipped",
        "SELECT count(*) AS n, avg(fare_amount) AS fare, max(tip_amount) AS tip FROM trips"
        f" WHERE {CLEAN} AND {_between('2016-03', '2016-04')}",
    ),
    Query(
        "hour-weekday",
        "Few groups by keys that are computed",
        "SELECT extract(isodow FROM tpep_pickup_datetime) AS weekday, extract(hour FROM tpep_pickup_datetime) AS hour,"
        " count(*) AS n, avg(total_amount) AS total, sum(tip_amount) / sum(fare_amount) AS tips FROM trips"
        f" WHERE {CLEAN} AND {ALL_YEARS} GROUP BY 1, 2 ORDER BY 1, 2",
    ),
    Query(
        "boroughs",
        "Two joins with a tiny table, and groups by its texts",
        "SELECT a.Borough AS origin, b.Borough AS target, extract(year FROM tpep_pickup_datetime) AS year,"
        " count(*) AS n, sum(total_amount) AS total FROM trips JOIN zones a ON PULocationID = a.LocationID"
        f" JOIN zones b ON DOLocationID = b.LocationID WHERE {CLEAN} AND {ALL_YEARS}"
        " GROUP BY 1, 2, 3 ORDER BY 1, 2, 3",
    ),
    Query(
        "seven-days",
        "Sums by day, and a window over the last seven of them",
        "WITH days AS (SELECT CAST(tpep_pickup_datetime AS DATE) AS day, count(*) AS n, sum(total_amount) AS total"
        f" FROM trips WHERE {CLEAN} AND {ALL_YEARS} GROUP BY 1)"
        " SELECT * FROM (SELECT day, avg(n) OVER w AS trips, sum(total) OVER w AS week FROM days"
        " WINDOW w AS (ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)) d"
        " ORDER BY week DESC, day LIMIT 20",
    ),
    Query(
        "trip-length",
        "The difference of two times, as a condition and in averages",
        "SELECT extract(hour FROM tpep_pickup_datetime) AS hour, count(*) AS n,"
        " avg(epoch(tpep_dropoff_datetime - tpep_pickup_datetime)) AS mean,"
        " epoch(max(tpep_dropoff_datetime - tpep_pickup_datetime)) AS longest,"
        " sum(trip_distance) / (sum(epoch(tpep_dropoff_datetime - tpep_pickup_datetime)) / 3600) AS speed"
        f" FROM trips WHERE {CLEAN} AND {ALL_YEARS} AND tpep_dropoff_datetime - tpep_pickup_datetime < INTERVAL 5 HOUR"
        " GROUP BY 1 ORDER BY 1",
    ),
    Query(
        "distinct",
        "Three distinct counts for each zone",
        "SELECT PULocationID AS zone, count(DISTINCT DOLocationID) AS targets,"
        " count(DISTINCT CAST(tpep_pickup_datetime AS DATE)) AS days, count(DISTINCT total_amount) AS prices"
        f" FROM trips WHERE {ALL_YEARS} GROUP BY 1 ORDER BY targets DESC, prices DESC, zone LIMIT 20",
    ),
    Query(
        "zone-gaps",
        "A window for each zone: the time since the last pickup there. Two years",
        "SELECT zone, count(*) AS pauses, max(gap) AS longest FROM (SELECT PULocationID AS zone,"
        " date_diff('second', lag(tpep_pickup_datetime) OVER (PARTITION BY PULocationID ORDER BY tpep_pickup_datetime),"
        f" tpep_pickup_datetime) AS gap FROM trips WHERE {_between('2024-01', '2026-01')}) g"
        " WHERE gap > 3600 GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 20",
    ),
    Query(
        "quantiles",
        "Exact medians and quantiles. Two years",
        "SELECT extract(year FROM tpep_pickup_datetime) AS year, median(trip_distance) AS distance,"
        " quantile_cont(trip_distance, 0.95) AS far, median(tip_amount) AS tip, quantile_cont(fare_amount, 0.99) AS dear"
        f" FROM trips WHERE {CLEAN} AND {_between('2023-01', '2025-01')} GROUP BY 1 ORDER BY 1",
        timed_runs=2,
        warm_runs=0,
        records_disk=True,
    ),
    Query(
        "write",
        "One clean year into a new file, in the order in which it is read",
        f"COPY (SELECT * FROM trips WHERE {CLEAN_2024}) TO {{out}} (FORMAT PARQUET)",
        timed_runs=2,
        check=_file_check(CLEAN_2024),
    ),
    Query(
        "duplicates",
        "Groups by six columns, nearly one for each row: more than fits into the memory. Two years",
        "SELECT count(*) AS trips, sum(n) AS entries FROM (SELECT VendorID, tpep_pickup_datetime,"
        " tpep_dropoff_datetime, PULocationID, DOLocationID, total_amount, count(*) AS n FROM trips"
        f" WHERE {_between('2018-01', '2020-01')} GROUP BY 1, 2, 3, 4, 5, 6 HAVING count(*) > 1) d",
        timed_runs=2,
        warm_runs=0,
        records_disk=True,
    ),
    Query(
        "sort-to-disk",
        "Half a year sorted by zone and time and written: more than fits into the memory",
        f"COPY (SELECT * FROM trips WHERE {HALF_OF_2017} ORDER BY PULocationID, tpep_pickup_datetime,"
        " tpep_dropoff_datetime, total_amount) TO {out} (FORMAT PARQUET)",
        timed_runs=2,
        warm_runs=0,
        check=_file_check(HALF_OF_2017),
        sorted_by=("PULocationID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "total_amount"),
        records_disk=True,
    ),
)
