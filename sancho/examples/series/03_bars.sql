SELECT sym, time_bucket(INTERVAL 5 MINUTES, ts) AS start,
  arg_min(price, (ts, row)) AS open, max(price) AS high,
  min(price) AS low, arg_max(price, (ts, row)) AS close,
  sum(size) AS volume, sum(price * size) / sum(size) AS vwap,
  count(*) AS trades
FROM trades
WHERE (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30'
  AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00'
GROUP BY ALL
