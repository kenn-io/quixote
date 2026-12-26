WITH distances AS (
  SELECT sym, (price - sum(price * size) OVER w / sum(size) OVER w) / nullif(stddev(price) OVER w, 0) AS distance
  FROM trades
  WHERE (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30' AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00'
  WINDOW w AS (PARTITION BY sym ORDER BY ts RANGE BETWEEN INTERVAL 299999999 MICROSECONDS PRECEDING AND CURRENT ROW))
SELECT sym, count(*) AS trades, count(*) FILTER (distance > 2 OR distance < -2) AS stretched
FROM distances GROUP BY sym ORDER BY sym
