WITH minutes AS (
  SELECT sym, time_bucket(INTERVAL 1 MINUTE, ts) AS start,
    (time_bucket(INTERVAL 1 MINUTE, ts) AT TIME ZONE 'America/New_York')::TIME AS minute,
    arg_max(price, (ts, row)) AS close, sum(size) AS volume
  FROM trades
  WHERE (ts AT TIME ZONE 'America/New_York')::TIME >= '09:30'
    AND (ts AT TIME ZONE 'America/New_York')::TIME < '16:00'
  GROUP BY ALL),
spreads AS (
  SELECT sym, time_bucket(INTERVAL 1 MINUTE, ts) AS start,
    median((ask - bid) / (ask + bid) * 2) * 10000 AS spread
  FROM quotes GROUP BY ALL),
returns AS (
  SELECT *, close / lag(close, 30) OVER w - 1 AS ret,
    lead(close, 30) OVER w / close - 1 AS label,
    avg(volume) OVER m AS usual, count(*) OVER m AS days
  FROM minutes
  WINDOW w AS (PARTITION BY sym ORDER BY start),
         m AS (PARTITION BY sym, minute ORDER BY start
               ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING)),
features AS (
  SELECT r.*, s.spread,
    CASE WHEN count(ret) OVER w = 120
         THEN (ret - avg(ret) OVER w) / stddev(ret) OVER w END AS zscore,
    CASE WHEN days = 20 THEN volume / usual END AS busy
  FROM returns r LEFT JOIN spreads s USING (sym, start)
  WINDOW w AS (PARTITION BY sym ORDER BY start
               ROWS BETWEEN 119 PRECEDING AND CURRENT ROW)),
signals AS (
  SELECT *, rank() OVER (PARTITION BY start ORDER BY zscore)
              <= count(*) OVER (PARTITION BY start) / 5
            AND spread < 5 AND busy > 1.5 AS signal
  FROM features WHERE zscore IS NOT NULL)
SELECT date_trunc('month', (start AT TIME ZONE 'America/New_York')::DATE)::DATE AS month,
  count(*) AS signals, avg(label) AS mean_label,
  avg(label) / stddev(label) * sqrt(count(*)) AS t_stat,
  avg((label > 0)::INT) AS hit_rate
FROM signals WHERE signal AND label IS NOT NULL
GROUP BY month
