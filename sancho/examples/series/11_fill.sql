WITH carried AS (
  SELECT *,
    last_value(value IGNORE NULLS) OVER w AS last_value,
    last_value(CASE WHEN value IS NOT NULL THEN ts END IGNORE NULLS)
      OVER w AS last_ts
  FROM readings
  WINDOW w AS (PARTITION BY sensor ORDER BY ts
               RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)),
filled AS (
  SELECT sensor, ts, value AS raw,
    coalesce(value, CASE WHEN ts - last_ts <= INTERVAL 10 MINUTES
                         THEN last_value END) AS value
  FROM carried)
SELECT sensor, ts, value,
  raw IS NULL AND value IS NOT NULL AS was_missing
FROM filled
