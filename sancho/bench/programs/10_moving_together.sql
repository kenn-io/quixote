WITH busy AS (SELECT sym FROM trades GROUP BY sym ORDER BY sum(size) DESC LIMIT 40),
minutes AS (
  SELECT sym, time_bucket(INTERVAL 1 MINUTE, ts) AS start, last(price ORDER BY ts) AS close
  FROM trades SEMI JOIN busy USING (sym)
  WHERE (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30' AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00'
  GROUP BY ALL),
moves AS (SELECT sym, start, close / lag(close) OVER (PARTITION BY sym ORDER BY start) - 1 AS move FROM minutes)
SELECT a.sym AS left, b.sym AS right, corr(a.move, b.move) AS correlation, count(a.move + b.move) AS minutes
FROM moves a JOIN moves b ON a.start = b.start AND a.sym < b.sym
GROUP BY ALL ORDER BY ALL
