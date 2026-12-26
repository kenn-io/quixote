WITH minutes AS (
  SELECT sym, time_bucket(INTERVAL 1 MINUTE, ts) AS minute,
    arg_max(price, (ts, row)) AS close, sum(size) AS volume
  FROM trades GROUP BY ALL),
grid AS (
  SELECT sym, unnest(generate_series(min(minute), max(minute),
                                     INTERVAL 1 MINUTE)) AS minute
  FROM minutes
  GROUP BY sym, (minute AT TIME ZONE 'America/New_York')::DATE)
SELECT g.sym, g.minute, m.close,
  CASE WHEN m.minute = g.minute THEN m.volume ELSE 0 END AS volume
FROM grid g ASOF JOIN minutes m
  ON g.sym = m.sym AND g.minute >= m.minute
