-- SQL has no decayed mean. This one adds up the weighted closes, which is exact for a day of minutes.
WITH minutes AS (
  SELECT sym, time_bucket(INTERVAL 1 MINUTE, ts) AS start, last(price ORDER BY ts) AS close
  FROM trades
  WHERE (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30' AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00'
  GROUP BY ALL),
numbered AS (SELECT *, row_number() OVER (PARTITION BY sym ORDER BY start) AS n FROM minutes),
averages AS (
  SELECT sym, start,
    sum(close * pow(13 / 11.0, n)) OVER w / sum(pow(13 / 11.0, n)) OVER w
      > sum(close * pow(27 / 25.0, n)) OVER w / sum(pow(27 / 25.0, n)) OVER w + 0.0001 AS above
  FROM numbered WINDOW w AS (PARTITION BY sym ORDER BY start)),
crossings AS (SELECT sym, above <> lag(above) OVER (PARTITION BY sym ORDER BY start) AS crossed FROM averages)
SELECT sym, count(*) FILTER (crossed) AS crossings, count(*) AS minutes FROM crossings GROUP BY sym ORDER BY sym
