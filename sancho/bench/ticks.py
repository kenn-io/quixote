"""Made-up trades and quotes in the shape of a day of US stocks.

    python -m sancho.bench.ticks OUT --symbols 8000 --trades 100_000_000 --quotes 1_000_000_000 --days 1

Nothing here is market data. The shape follows what is generally known of such data: the busiest symbol
has some 2% of all trades and most have few, trading is heavy after the open and before the close, trades
come in bursts, prices stand on whole cents, and a trade happens at the bid or the ask of its moment.
Times are in microseconds, and no two trades or quotes of a symbol have the same one, so that every
question about them has one answer. Pass --unit ns for nanoseconds.
The files are sorted by symbol and time, as the exchanges deliver them. The same arguments give the same files.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import time
from concurrent.futures import ProcessPoolExecutor
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

SECOND = 10**9
ZONE = ZoneInfo("America/New_York")
EXCHANGES = np.array(list("ABCDHIJKLMNPQUVXYZ"))
STAMP = pa.timestamp("ns", "UTC")
SCHEMAS = {
    "trades": pa.schema([("sym", pa.string()), ("ts", STAMP), ("price", pa.float64()), ("size", pa.int32()), ("exchange", pa.string())]),
    "quotes": pa.schema([("sym", pa.string()), ("ts", STAMP), ("bid", pa.float64()), ("ask", pa.float64()), ("bid_size", pa.int32()), ("ask_size", pa.int32())]),
    "news": pa.schema([("sym", pa.string()), ("ts", STAMP), ("id", pa.int64())]),
}
ROW_GROUP = 1 << 20


def tickers(count: int, random: np.random.Generator) -> list[str]:
    names: set[str] = set()
    while len(names) < count:
        length = random.choice([1, 2, 3, 4], p=[.01, .04, .4, .55])
        names.add("".join(random.choice(list("ABCDEFGHIJKLMNOPQRSTUVWXYZ"), length)))
    return sorted(names)


def shares(count: int, random: np.random.Generator) -> np.ndarray:
    """The part of all activity that each symbol has, in random order."""
    weight = (np.arange(count) + 10.0) ** -1.05 * random.lognormal(0, .3, count)
    return random.permutation(weight / weight.sum())


def times(count: int, opening: int, random: np.random.Generator) -> np.ndarray:
    """Times of a trading day in nanoseconds: 6.5 hours, busy at both ends, and one in a hundred before or after it."""
    first = max(1, int(count * .6))  # The others follow one of these within milliseconds.
    x = random.random(first)
    kind = random.random(first)
    day = np.where(kind < .3, x**2.2 * .5, np.where(kind < .6, 1 - x**2.2 * .5, x))
    at = opening + (day * 6.5 * 3600 * SECOND).astype(np.int64)
    outside = random.random(first) < .01
    at[outside] = opening + (random.random(outside.sum()) * 16 * 3600 * SECOND).astype(np.int64) - int(5.5 * 3600) * SECOND
    burst = at[random.integers(0, first, count - first)] + random.exponential(3e6, count - first).astype(np.int64)
    ticks, place = np.sort(np.concatenate([at, burst])) // 1000, np.arange(count)
    return (np.maximum.accumulate(ticks - place) + place) * 1000


def symbol(day: dt.date, trades: int, quotes: int, seed: list[int]) -> tuple[dict, dict, dict]:
    random = np.random.default_rng(seed)
    opening = int(dt.datetime(day.year, day.month, day.day, 9, 30, tzinfo=ZONE).timestamp()) * SECOND
    base = np.random.default_rng(seed[:2])  # The same on every day.
    price, wild = float(np.clip(base.lognormal(3.6, 1.0), 2, 900)), base.uniform(.008, .04)
    at = times(max(quotes, 1), opening, random)
    middle = price * np.exp(np.cumsum(random.normal(0, wild / np.sqrt(len(at)), len(at))))
    width = np.maximum(1, np.round(price * base.uniform(.5, 6) / 100 / np.sqrt(1 + quotes / 1e4) + random.geometric(.6, len(at)) - 1))
    bid = np.maximum(1, np.floor(middle * 100 - width / 2))
    ask = bid + width
    lots = lambda n: random.geometric(.35, n).astype(np.int32) * 100
    quoted = {"ts": at, "bid": bid / 100, "ask": ask / 100, "bid_size": lots(len(at)), "ask_size": lots(len(at))}
    when = times(max(trades, 1), opening, random)
    seen = np.maximum(0, np.searchsorted(at, when, side="right") - 1)
    side = random.random(len(when))
    paid = np.where(side < .45, bid[seen], np.where(side < .9, ask[seen], (bid[seen] + ask[seen]) / 2)) / 100
    size = np.where(random.random(len(when)) < .55, random.integers(1, 100, len(when)), random.geometric(.3, len(when)) * 100)
    size = np.where(random.random(len(when)) < .001, size * 100, size).astype(np.int32)
    traded = {"ts": when, "price": np.round(paid, 4), "size": size, "exchange": EXCHANGES[random.integers(0, len(EXCHANGES), len(when))]}
    events = np.sort(random.integers(0, int(6.5 * 3600), random.poisson(3))) * SECOND + opening
    return traded, quoted, {"ts": events, "id": random.integers(0, 2**40, len(events))}


def part(task: tuple) -> dict[str, int]:
    """Writes the files of some symbols of one day."""
    out, day, number, names, counts, seed, unit = task
    writers = {kind: pq.ParquetWriter(f"{out}/{kind}/{day}-{number:03}.parquet", schema, compression="zstd", version="2.6", coerce_timestamps=unit,
                                      use_dictionary=[n for n in schema.names if n in ("sym", "exchange", "size", "bid_size", "ask_size", "price", "bid", "ask")])
               for kind, schema in SCHEMAS.items()}
    waiting = {kind: [] for kind in SCHEMAS}
    rows = dict.fromkeys(SCHEMAS, 0)

    def flush(kind: str, at_least: int) -> None:
        if waiting[kind] and sum(map(len, waiting[kind])) >= at_least:
            writers[kind].write_table(pa.concat_tables(waiting[kind]), row_group_size=ROW_GROUP)
            waiting[kind] = []

    for index, name, trades, quotes in zip(range(counts["first"], counts["first"] + len(names)), names, counts["trades"], counts["quotes"]):
        for (kind, schema), columns in zip(SCHEMAS.items(), symbol(day, int(trades), int(quotes), [seed, index, day.toordinal()])):
            size = len(columns["ts"])
            arrays = [pa.array([name] * size, pa.string()) if field.name == "sym" else pa.array(columns[field.name], field.type) if field.type != STAMP
                      else pa.array(columns["ts"], pa.int64()).cast(STAMP) for field in schema]
            waiting[kind].append(pa.table(arrays, schema=schema))
            rows[kind] += size
            flush(kind, ROW_GROUP)
    for kind, writer in writers.items():
        flush(kind, 1)
        writer.close()
    return rows


def trading_days(first: dt.date, count: int) -> list[dt.date]:
    days = []
    while len(days) < count:
        if first.weekday() < 5:
            days.append(first)
        first += dt.timedelta(1)
    return days


def generate(out: str, symbols: int, trades: int, quotes: int, days: int = 1, seed: int = 1, jobs: int = 8, parts: int = 16, unit: str = "us") -> dict:
    """Writes OUT/trades, OUT/quotes and OUT/news, and OUT/about.json with the numbers of rows."""
    random = np.random.default_rng(seed)
    names, share = tickers(symbols, random), shares(symbols, random)
    for kind in SCHEMAS:
        os.makedirs(f"{out}/{kind}", exist_ok=True)
    edges = np.searchsorted(np.cumsum(share), np.linspace(0, 1, parts + 1)[1:-1]) + 1
    slices = [(a, b) for a, b in zip([0, *edges], [*edges, symbols]) if b > a]
    tasks = [(out, day, number, names[a:b], {"first": a, "trades": share[a:b] * trades / days, "quotes": share[a:b] * quotes / days}, seed, unit)
             for day in trading_days(dt.date(2026, 10, 1), days) for number, (a, b) in enumerate(slices)]
    with ProcessPoolExecutor(jobs) as pool:
        made = list(pool.map(part, tasks))
    about = {"symbols": symbols, "days": days, "seed": seed, **{kind: sum(m[kind] for m in made) for kind in SCHEMAS}}
    with open(f"{out}/about.json", "w") as file:
        json.dump(about, file)
    return about


if __name__ == "__main__":
    number = lambda text: int(text.replace("_", ""))
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("out")
    for option, default in (("symbols", 1000), ("trades", 1_000_000), ("quotes", 10_000_000), ("days", 1), ("seed", 1), ("jobs", 8), ("parts", 16)):
        parser.add_argument(f"--{option}", type=number, default=default)
    parser.add_argument("--unit", choices=("us", "ns"), default="us")
    options = vars(parser.parse_args())
    start = time.time()
    print(json.dumps(generate(**options)), f"in {time.time() - start:.0f} s")
