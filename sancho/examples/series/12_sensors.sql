WITH present AS (SELECT * FROM readings WHERE value IS NOT NULL),
ticks AS (
  SELECT sensor, unnest(generate_series(
      time_bucket(INTERVAL 15 MINUTES, min(ts)), max(ts),
      INTERVAL 15 MINUTES)) AS tick
  FROM present GROUP BY sensor),
lefts AS (
  SELECT t.*, r.ts AS left_ts, r.value AS left_value
  FROM ticks t ASOF LEFT JOIN present r
    ON t.sensor = r.sensor AND t.tick >= r.ts),
both_sides AS (
  SELECT l.*, r.ts AS right_ts, r.value AS right_value
  FROM lefts l ASOF LEFT JOIN present r
    ON l.sensor = r.sensor AND l.tick <= r.ts)
SELECT sensor, tick,
  CASE WHEN right_ts = left_ts THEN left_value
       WHEN right_ts - left_ts <= INTERVAL 1 HOUR
       THEN left_value + (right_value - left_value)
            * (epoch(tick - left_ts) / epoch(right_ts - left_ts))
  END AS value
FROM both_sides
