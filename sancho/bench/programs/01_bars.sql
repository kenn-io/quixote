SELECT sym, time_bucket(INTERVAL 1 MINUTE, ts) AS start,
  sum(size) AS volume, sum(price * size) / sum(size) AS vwap,
  first(price ORDER BY ts) AS open, max(price) AS high, min(price) AS low,
  last(price ORDER BY ts) AS close, count(*) AS trades
FROM trades
WHERE (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30' AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00'
GROUP BY ALL
ORDER BY sym, start
