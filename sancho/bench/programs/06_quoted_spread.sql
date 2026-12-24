WITH standing AS (
  SELECT sym, (ask - bid) / ((bid + ask) / 2) * 10000 AS spread, epoch_us(lead(ts) OVER (PARTITION BY sym ORDER BY ts)) - epoch_us(ts) AS held
  FROM quotes
  WHERE (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30' AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00')
SELECT sym, count(*) AS quotes, sum(spread * held) / sum(held) AS spread
FROM standing GROUP BY sym ORDER BY sym
