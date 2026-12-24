"""Small random data for the examples: ties, gaps, missing values, two time zones, and days of 23 and 25 hours."""
from __future__ import annotations

import datetime as dt
import random
from zoneinfo import ZoneInfo

import pyarrow as pa

SECOND = 10**9
NEW_YORK, BERLIN = ZoneInfo("America/New_York"), ZoneInfo("Europe/Berlin")
STAMP = pa.timestamp("ns", "UTC")


def at(*parts: int, zone: ZoneInfo) -> int:
    return int(dt.datetime(*parts, tzinfo=zone).timestamp()) * SECOND


def table(rows: list[dict], **types) -> pa.Table:
    return pa.table({name: pa.array([row[name] for row in rows], kind) for name, kind in types.items()})


TRADES = dict(sym=pa.string(), ts=STAMP, price=pa.float64(), size=pa.int64(), venue=pa.string())
QUOTES = dict(sym=pa.string(), ts=STAMP, bid=pa.float64(), ask=pa.float64())


def market(seed: int = 7) -> dict[str, pa.Table]:
    pick = random.Random(seed)
    trades, quotes = [], []
    for sym in ("AAA", "BBB", "CCC"):
        for month, day in ((10, 30), (11, 2)):  # New York changes its clocks in between.
            start, price = at(2026, month, day, 9, 20, zone=NEW_YORK), 100 + pick.random() * 50
            for _ in range(110):
                price *= 1 + pick.gauss(0, .0008)
                ts = start + pick.randrange(3600) * SECOND + pick.choice([0, 0, SECOND // 2])
                trades.append(dict(sym=sym, ts=ts, price=round(price, 2), size=pick.randrange(1, 9) * 100, venue=pick.choice("XYZ")))
            for _ in range(260):
                middle = price * (1 + pick.gauss(0, .001))
                quotes.append(dict(sym=sym, ts=start + pick.randrange(3600) * SECOND, bid=round(middle - .02, 2),
                                   ask=round(middle + .02 * pick.randrange(1, 4), 2)))
    news = [dict(sym=pick.choice(["AAA", "BBB", "CCC", "DDD"]), ts=at(2026, 10, 30, 9, 15, zone=NEW_YORK) + pick.randrange(4000) * SECOND,
                 id=i, headline=f"news {i}") for i in range(25)]
    daily = []
    for k in range(22):
        price, day = 50 + 10 * k, dt.date(2026, 6, 1)
        for _ in range(90):
            while day.weekday() > 4:
                day += dt.timedelta(1)
            price *= 1 + pick.gauss(0, .02)
            if pick.random() > .03:
                daily.append(dict(sym=f"S{k:02}", date=day, close=round(price, 3), volume=pick.randrange(1000, 9000)))
            day += dt.timedelta(1)
    clicks = [dict(user=pick.randrange(5), ts=at(2026, 11, 2, 8, 0, zone=NEW_YORK) + int(pick.random() ** 2 * 40000) * SECOND,
                   page=pick.choice(["home", "search", "item", "cart"])) for _ in range(150)]
    readings = [dict(sensor=sensor, ts=at(2026, 10, 24, 6, 0, zone=BERLIN) + pick.randrange(60 * 3600) * SECOND,
                     value=None if pick.random() < .25 else round(20 + pick.gauss(0, 3), 2)) for sensor in ("t1", "t2") for _ in range(140)]
    for rows in (trades, quotes, daily, readings):
        pick.shuffle(rows)
    return {
        "trades": table(trades, **TRADES), "quotes": table(quotes, **QUOTES),
        "news": table(news, sym=pa.string(), ts=STAMP, id=pa.int64(), headline=pa.string()),
        "daily": table(daily, sym=pa.string(), date=pa.date32(), close=pa.float64(), volume=pa.int64()),
        "universe": table([dict(sym=f"S{k:02}") for k in (1, 3, 5, 8)], sym=pa.string()),
        "clicks": table(clicks, user=pa.int64(), ts=STAMP, page=pa.string()),
        "readings": table(readings, sensor=pa.string(), ts=STAMP, value=pa.float64()),
    }


def research(seed: int = 3) -> dict[str, pa.Table]:
    """Many days with a few minutes each, so that windows of 120 bars are full and the interpreter still ends."""
    pick, data = random.Random(seed), market(seed)
    trades, quotes = [], []
    for sym in ("AAA", "BBB", "CCC", "DDD", "EEE", "FFF"):
        price, day = 100.0, dt.date(2026, 10, 1)
        for _ in range(32):
            while day.weekday() > 4:
                day += dt.timedelta(1)
            start = at(day.year, day.month, day.day, 9, 29, zone=NEW_YORK)
            for minute in range(10):
                if pick.random() < .08:
                    continue
                for _ in range(pick.randrange(1, 3)):
                    price *= 1 + pick.gauss(0, .001)
                    trades.append(dict(sym=sym, ts=start + (minute * 60 + pick.randrange(60)) * SECOND, price=round(price, 2),
                                       size=int(pick.paretovariate(1.2) * 100), venue="X"))
                for _ in range(2):
                    quotes.append(dict(sym=sym, ts=start + (minute * 60 + pick.randrange(60)) * SECOND, bid=round(price - .02, 2), ask=round(price + .02, 2)))
            day += dt.timedelta(1)
    return {**data, "trades": table(trades, **TRADES), "quotes": table(quotes, **QUOTES)}


def shop(seed: int) -> dict[str, pa.Table]:
    pick = random.Random(seed)

    def some(value):
        return None if pick.random() < .15 else value

    text, number = pa.string(), pa.int64()
    staff = [dict(id=i, name=pick.choice("uvwxyz") * 2, dept=some(pick.choice("abcd")), city=some(pick.choice(["rome", "oslo", "lima", "bonn"])),
                  salary=some(pick.randrange(100))) for i in range(pick.choice([0, 6, 25]))]
    guests = [dict(name=pick.choice("uvwxyz") * 2, city=some(pick.choice(["rome", "oslo", "cairo"]))) for _ in range(pick.choice([0, 8]))]
    sales = [dict(sale=i, dept=some(pick.choice("abcz")), amount=pick.randrange(1, 50)) for i in range(pick.choice([0, 20]))]
    return {
        "staff": table(staff, id=number, name=text, dept=text, city=text, salary=number), "guests": table(guests, name=text, city=text),
        "depts": table([dict(dept=d, budget=pick.randrange(1, 9) * 100) for d in pick.sample("abcxy", 3)], dept=text, budget=number),
        "grades": table([dict(grade=g, low=low, high=low + 40) for g, low in enumerate([0, 30, 60])], grade=number, low=number, high=number),
        "sales": table(sales, sale=number, dept=text, amount=number),
    }
