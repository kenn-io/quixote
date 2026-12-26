WITH minutes AS (
  SELECT sym, time_bucket(INTERVAL 1 MINUTE, ts) AS start, last(price ORDER BY ts) AS close
  FROM trades
  WHERE (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30' AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00'
  GROUP BY ALL),
signals AS (
  SELECT sym, start, close / lag(close, 30) OVER w - 1 AS gain, lead(close, 30) OVER w / close - 1 AS later
  FROM minutes WINDOW w AS (PARTITION BY sym ORDER BY start)),
ranked AS (
  SELECT floor((row_number() OVER (PARTITION BY start ORDER BY gain, sym) - 1) * 10 / count(*) OVER (PARTITION BY start))::BIGINT AS tenth, later
  FROM signals WHERE gain IS NOT NULL)
SELECT tenth, count(later) AS rows, avg(later) * 10000 AS later FROM ranked GROUP BY tenth ORDER BY tenth
