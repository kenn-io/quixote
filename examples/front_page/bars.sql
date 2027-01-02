SELECT
  sym,
  time_bucket(INTERVAL 5 MINUTE, ts) AS start,
  first(price ORDER BY ts) AS open,
  max(price) AS high,
  min(price) AS low,
  last(price ORDER BY ts) AS close,
  sum(size) AS volume,
  round(sum(price * size)
    / sum(size), 2) AS vwap
FROM trades
GROUP BY sym, start
ORDER BY sym, start;
